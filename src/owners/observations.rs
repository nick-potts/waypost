use super::{Inner, Node, subscriptions::newest};
use anyhow::{Context, Result, ensure};
use iroh::EndpointId;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub(super) const MAX: usize = 4 << 20;

/// One owner's entry under a topic. A deletion keeps its version so that
/// every reader learns about it, and carries an empty value.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Change {
    pub owner: String,
    pub topic: String,
    pub key: String,
    pub version: u64,
    pub value: String,
    #[serde(default)]
    pub deleted: bool,
}

impl Change {
    pub(super) fn check_size(&self) -> Result<()> {
        ensure!(
            self.owner.len() + self.topic.len() + self.key.len() + self.value.len() <= MAX,
            "oversize"
        );
        let size = serde_json::to_vec(self)?.len();
        ensure!(size <= MAX, "oversize");

        // Only the sequence can grow on deletion. SQLite stores it as an i64.
        if !self.deleted && size + i64::MAX.ilog10() as usize > MAX {
            let deletion = Self {
                owner: self.owner.clone(),
                topic: self.topic.clone(),
                key: self.key.clone(),
                version: i64::MAX as u64,
                value: String::new(),
                deleted: true,
            };
            ensure!(
                serde_json::to_vec(&deletion)?.len() <= MAX,
                "oversize deletion"
            );
        }
        Ok(())
    }
}

/// Entries newer than a cursor. Pass `cursor` and `members` back to wait
/// for the next batch. Drop entries whose owner left `members`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Changes {
    pub cursor: u64,
    pub members: Vec<String>,
    pub changes: Vec<Change>,
}

impl Inner {
    /// Store a change that `id` sent about itself.
    pub(super) fn observe(&self, id: EndpointId, change: &Change) -> Result<()> {
        let mut store = self.store.lock().unwrap();
        if store.accept(id, change)? {
            self.updates.send_modify(|rev| *rev += 1);
        }
        Ok(())
    }

    fn pin(&self, owner: &str) -> Result<EndpointId> {
        if owner == self.name {
            return Ok(self.ep.id());
        }
        Ok(self.members.borrow().get(owner).context("not a member")?.0)
    }
}

impl Node {
    /// Write one entry. An identical value sends nothing.
    pub fn set(&self, topic: &str, key: &str, value: &str) -> Result<Change> {
        let changed = self.write(topic, |current| match current.get(key) {
            Some(c) if !c.deleted && c.value == value => vec![],
            _ => vec![(key.to_owned(), Some(value.to_owned()))],
        })?;
        match changed.into_iter().next() {
            Some(c) => Ok(c),
            None => Ok(self
                .get(self.name(), topic, key)?
                .context("entry vanished")?),
        }
    }
    /// Remove one entry. Returns nothing if it didn't exist.
    pub fn delete(&self, topic: &str, key: &str) -> Result<Option<Change>> {
        Ok(self
            .write(topic, |current| match current.get(key) {
                Some(c) if !c.deleted => vec![(key.to_owned(), None)],
                _ => vec![],
            })?
            .into_iter()
            .next())
    }
    /// Make this machine's entries under `topic` exactly `entries`. Only
    /// added, changed and removed keys travel.
    pub fn replace(&self, topic: &str, entries: &BTreeMap<String, String>) -> Result<Vec<Change>> {
        self.write(topic, |current| {
            let removed = current
                .iter()
                .filter(|(k, c)| !c.deleted && !entries.contains_key(*k))
                .map(|(k, _)| (k.clone(), None));
            let set = entries
                .iter()
                .filter(|(k, v)| current.get(*k).is_none_or(|c| c.deleted || c.value != **v))
                .map(|(k, v)| (k.clone(), Some(v.clone())));
            removed.chain(set).collect()
        })
    }
    fn write(
        &self,
        topic: &str,
        plan: impl FnOnce(&BTreeMap<String, Change>) -> Vec<(String, Option<String>)>,
    ) -> Result<Vec<Change>> {
        let mut store = self.0.store.lock().unwrap();
        let changed = store.publish(topic, plan)?;
        if changed.is_empty() {
            return Ok(changed);
        }
        self.0.updates.send_modify(|rev| *rev += 1);
        drop(store);
        self.0.local.send_replace(());
        Ok(changed)
    }
    /// The current value of one entry, if it exists.
    pub fn get(&self, owner: &str, topic: &str, key: &str) -> Result<Option<Change>> {
        let id = self.0.pin(owner)?;
        let store = self.0.store.lock().unwrap();
        Ok(store.get(owner, id, topic, key)?.filter(|c| !c.deleted))
    }
    /// Read one key from each current owner, including self, as (pin, newest
    /// caught-up subscription, observation). A None observation means unknown.
    /// A tombstone is an explicit withdrawal. Cached values can be stale.
    /// The subscription is a node-local ID of the newest owner stream that
    /// has delivered everything the owner had when it last went idle. It never
    /// proves the owner is reachable or entitled to anything, and this node
    /// has none.
    /// Pass None initially and after restarting. Pass the last node-local revision
    /// to wait. Any write, peer edit or change of newest subscription can wake
    /// this call. A jump means updates coalesced. Always replace the whole view.
    pub async fn watch_key(
        &self,
        topic: &str,
        key: &str,
        after: Option<u64>,
    ) -> Result<(
        u64,
        BTreeMap<String, (EndpointId, Option<u64>, Option<Change>)>,
    )> {
        let mut updates = self.0.updates.subscribe();
        updates.wait_for(|rev| Some(*rev) != after).await?;
        let peers = self.0.members.borrow();
        let store = self.0.store.lock().unwrap();
        let live = self.0.live.borrow();
        let mut view = BTreeMap::new();
        for (name, id) in peers
            .iter()
            .map(|(name, (id, _))| (name, *id))
            .chain(std::iter::once((&self.0.name, self.0.ep.id())))
        {
            let change = store.get(name, id, topic, key)?;
            view.insert(name.clone(), (id, newest(&live, name), change));
        }
        Ok((*updates.borrow(), view))
    }

    /// Every entry under `topic` from every member, including this machine.
    /// Pass a zero cursor and no members for a snapshot. Pass the previous
    /// result's cursor and members to wait for anything newer.
    pub async fn changes(
        &self,
        topic: &str,
        cursor: u64,
        previous: Option<&[String]>,
    ) -> Result<Changes> {
        let mut updates = self.0.updates.subscribe();
        loop {
            updates.borrow_and_update();
            {
                let mut pins: BTreeMap<String, EndpointId> = self
                    .0
                    .members
                    .borrow()
                    .iter()
                    .map(|(name, (id, _))| (name.clone(), *id))
                    .collect();
                pins.insert(self.name().into(), self.0.ep.id());
                // A newly admitted owner may have older entries cached here.
                let owners: Vec<(&str, EndpointId, bool)> = pins
                    .iter()
                    .map(|(name, id)| {
                        let fresh = previous.is_some_and(|p| !p.contains(name));
                        (name.as_str(), *id, fresh)
                    })
                    .collect();
                let store = self.0.store.lock().unwrap();
                let mut changes = store.arrivals(topic, cursor, &owners)?;
                // A snapshot has nothing to delete.
                if cursor == 0 && previous.is_none() {
                    changes.retain(|c| !c.deleted);
                }
                let members: Vec<String> = pins.keys().cloned().collect();
                if !changes.is_empty() || previous.is_none_or(|p| p != members) {
                    return Ok(Changes {
                        cursor: store.arrived().max(cursor),
                        members,
                        changes,
                    });
                }
            }
            updates.changed().await?;
        }
    }
    /// The first change from `owner` under `topic` after `after`.
    pub async fn next(&self, owner: &str, topic: &str, after: u64) -> Result<Change> {
        let mut rx = self.0.updates.subscribe();
        loop {
            rx.borrow_and_update();
            let id = self.0.pin(owner)?;
            let found = self
                .0
                .store
                .lock()
                .unwrap()
                .next_under(owner, id, topic, after)?;
            if let Some(c) = found {
                return Ok(c);
            }
            rx.changed().await?;
        }
    }
}
