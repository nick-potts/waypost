use super::{Change, Changes, Inner, Node, connections::newest};
use anyhow::{Context, Result, ensure};
use iroh::EndpointId;
use rusqlite::{Connection as Db, OptionalExtension, Row};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    os::unix::fs::OpenOptionsExt,
    path::Path,
};

pub(super) struct Store {
    db: Db,
    scope: Option<(String, String)>,
    _lock: File,
    // Local arrival order across all owners, so a watcher needs one cursor.
    arrived: u64,
}

impl Store {
    fn check_key(&self, change: &Change) -> Result<()> {
        ensure!(
            self.scope
                .as_ref()
                .is_none_or(|(topic, key)| change.topic == *topic && change.key == *key),
            "unexpected observation"
        );
        Ok(())
    }

    pub(super) fn open(dir: &Path, name: &str, id: EndpointId) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        let lock = File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(dir.join("owners.lock"))?;
        lock.try_lock()
            .with_context(|| format!("cannot lock owner directory {}", dir.display()))?;
        let db = Db::open(dir.join("owners.db"))?;
        db.execute_batch(
            "PRAGMA journal_mode=WAL;
             DROP TABLE IF EXISTS latest;
             CREATE TABLE IF NOT EXISTS entries(owner TEXT, topic TEXT, key TEXT, seq INTEGER,
               value TEXT, arrived INTEGER, PRIMARY KEY(owner,topic,key));
             CREATE INDEX IF NOT EXISTS by_owner ON entries(owner,seq);
             CREATE INDEX IF NOT EXISTS by_topic ON entries(topic,arrived);",
        )?;
        let arrived = db.query_row("SELECT coalesce(max(arrived),0) FROM entries", [], |r| {
            r.get::<_, i64>(0)
        })? as u64;
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS journal_owner(
               singleton INTEGER PRIMARY KEY CHECK(singleton=1), name TEXT NOT NULL, endpoint TEXT NOT NULL);",
        )?;
        let endpoint = id.to_string();
        db.execute(
            "INSERT INTO journal_owner VALUES(1,?,?) ON CONFLICT(singleton) DO NOTHING",
            (name, &endpoint),
        )?;
        let matches: bool = db.query_row(
            "SELECT name=? AND endpoint=? FROM journal_owner WHERE singleton=1",
            (name, endpoint),
            |r| r.get(0),
        )?;
        ensure!(
            matches,
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "owner directory {} belongs to another name or key",
                    dir.display()
                )
            )
        );
        Ok(Self {
            db,
            _lock: lock,
            scope: None,
            arrived,
        })
    }

    pub(super) fn attach(&mut self, id: EndpointId, scope: Option<(String, String)>) -> Result<()> {
        if let Some((topic, key)) = &scope {
            let mismatch: bool = self.db.query_row(
                "SELECT EXISTS(SELECT 1 FROM entries WHERE owner=? AND (topic!=? OR key!=?))",
                (id.to_string(), topic, key),
                |r| r.get(0),
            )?;
            ensure!(!mismatch, "unrelated observations in owner directory");
        }
        self.scope = scope;
        self.db
            .execute("DELETE FROM entries WHERE owner != ?", [id.to_string()])?;
        Ok(())
    }

    pub(super) fn discard(&mut self, owners: impl Iterator<Item = String>) -> Result<()> {
        let tx = self.db.transaction()?;
        for owner in owners {
            tx.execute("DELETE FROM entries WHERE owner=?", [owner])?;
        }
        Ok(tx.commit()?)
    }

    // The transport sends one owner's entries in version order, so the
    // recipient needs one cursor per owner.
    pub(super) fn after(&self, id: EndpointId, owner: &str, after: u64) -> Result<Option<Change>> {
        let mut q = self.db.prepare_cached(
            "SELECT topic,key,seq,value FROM entries WHERE owner=?1 AND seq>?2 ORDER BY seq LIMIT 1",
        )?;
        Ok(
            q.query_row((id.to_string(), i64::try_from(after)?), |r| row(r, owner))
                .optional()?,
        )
    }
    pub(super) fn cursor(&self, owner: &str) -> Result<u64> {
        Ok(self.db.query_row(
            "SELECT coalesce(max(seq),0) FROM entries WHERE owner=?",
            [owner],
            |r| Ok(r.get::<_, i64>(0)? as u64),
        )?)
    }
}

impl Inner {
    // A host can reassign an endpoint to another name. Never relabel a cached
    // value or resume a different owner's sequence. Preserve standalone keys.
    pub(super) fn owner_key(&self, name: &str, id: EndpointId) -> String {
        if self.server.is_some() || id == self.ep.id() {
            id.to_string()
        } else {
            format!("{id}:{name}")
        }
    }

    pub(super) fn apply_remote(
        &self,
        link: &iroh::endpoint::Connection,
        change: &Change,
    ) -> Result<()> {
        let id = link.remote_id();
        let roster = self.members.borrow();
        ensure!(
            self.tracks(link) && roster.get(&change.owner).is_some_and(|m| m.0 == id),
            "removed"
        );
        let mut store = self.store.lock().unwrap();
        store.check_key(change)?;
        let arrived = store.arrived + 1;
        if save(
            &store.db,
            &self.owner_key(&change.owner, id),
            change,
            arrived,
        )? {
            store.arrived = arrived;
            self.updates.send_modify(|rev| *rev += 1);
        }
        Ok(())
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
        let id = self.0.ep.id();
        let mut store = self.0.store.lock().unwrap();
        let current = owned(&store.db, id, self.name(), topic)?;
        let edits = plan(&current);
        if edits.is_empty() {
            return Ok(vec![]);
        }
        let owner = id.to_string();
        let first = store.cursor(&owner)? + 1;
        let mut out = Vec::with_capacity(edits.len());
        let tx = store.db.unchecked_transaction()?;
        let mut arrived = store.arrived;
        for (version, (key, value)) in (first..).zip(edits) {
            let c = Change {
                owner: self.name().into(),
                topic: topic.into(),
                key,
                version,
                deleted: value.is_none(),
                value: value.unwrap_or_default(),
            };
            store.check_key(&c)?;
            c.check_size()?;
            arrived += 1;
            save(&tx, &owner, &c, arrived)?;
            out.push(c);
        }
        tx.commit()?;
        store.arrived = arrived;
        self.0.updates.send_modify(|rev| *rev += 1);
        drop(store);
        self.0.local.send_replace(());
        Ok(out)
    }
    fn key_of(&self, owner: &str) -> Result<String> {
        if owner == self.name() {
            return Ok(self.0.ep.id().to_string());
        }
        let id = self
            .0
            .members
            .borrow()
            .get(owner)
            .context("not a member")?
            .0;
        Ok(self.0.owner_key(owner, id))
    }
    /// The current value of one entry, if it exists.
    pub fn get(&self, owner: &str, topic: &str, key: &str) -> Result<Option<Change>> {
        let id = self.key_of(owner)?;
        let store = self.0.store.lock().unwrap();
        let mut q = store.db.prepare_cached(
            "SELECT topic,key,seq,value FROM entries WHERE owner=?1 AND topic=?2 AND key=?3",
        )?;
        Ok(q.query_row((id, topic, key), |r| row(r, owner))
            .optional()?
            .filter(|c| !c.deleted))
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
        let mut q = store.db.prepare_cached(
            "SELECT topic,key,seq,value FROM entries WHERE owner=?1 AND topic=?2 AND key=?3",
        )?;
        let mut view = BTreeMap::new();
        for (name, id) in peers
            .iter()
            .map(|(name, (id, _))| (name, *id))
            .chain(std::iter::once((&self.0.name, self.0.ep.id())))
        {
            let change = q
                .query_row((self.0.owner_key(name, id), topic, key), |r| row(r, name))
                .optional()?;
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
                let mut owners: BTreeMap<String, String> = self
                    .0
                    .members
                    .borrow()
                    .iter()
                    .map(|(name, (id, _))| (self.0.owner_key(name, *id), name.clone()))
                    .collect();
                owners.insert(self.0.ep.id().to_string(), self.name().into());
                let members: Vec<String> = {
                    let mut names: Vec<String> = owners.values().cloned().collect();
                    names.sort();
                    names
                };
                // A newly admitted owner may have older entries cached here.
                let fresh: BTreeSet<&str> = owners
                    .values()
                    .filter(|n| previous.is_some_and(|p| !p.contains(n)))
                    .map(String::as_str)
                    .collect();
                let store = self.0.store.lock().unwrap();
                let mut q = store.db.prepare_cached(
                    "SELECT owner,topic,key,seq,value,arrived FROM entries
                     WHERE topic=?1 AND (arrived>?2 OR ?3)
                     ORDER BY arrived",
                )?;
                let mut changes = Vec::new();
                let mut rows = q.query((topic, i64::try_from(cursor)?, !fresh.is_empty()))?;
                while let Some(r) = rows.next()? {
                    let Some(name) = owners.get(&r.get::<_, String>(0)?) else {
                        continue;
                    };
                    let arrived = r.get::<_, i64>(5)? as u64;
                    if arrived <= cursor && !fresh.contains(name.as_str()) {
                        continue;
                    }
                    let c = Change {
                        owner: name.clone(),
                        topic: r.get(1)?,
                        key: r.get(2)?,
                        version: r.get::<_, i64>(3)? as u64,
                        deleted: r.get::<_, Option<String>>(4)?.is_none(),
                        value: r.get::<_, Option<String>>(4)?.unwrap_or_default(),
                    };
                    // A snapshot has nothing to delete.
                    if cursor == 0 && previous.is_none() && c.deleted {
                        continue;
                    }
                    changes.push(c);
                }
                let next = store.arrived.max(cursor);
                if !changes.is_empty() || previous.is_none_or(|p| p != members) {
                    return Ok(Changes {
                        cursor: next,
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
            let id = self.key_of(owner)?;
            {
                let store = self.0.store.lock().unwrap();
                let mut q = store.db.prepare_cached(
                    "SELECT topic,key,seq,value FROM entries
                     WHERE owner=?1 AND topic=?2 AND seq>?3 ORDER BY seq LIMIT 1",
                )?;
                if let Some(c) = q
                    .query_row((id, topic, i64::try_from(after)?), |r| row(r, owner))
                    .optional()?
                {
                    return Ok(c);
                }
            }
            rx.changed().await?;
        }
    }
}

fn row(r: &Row, owner: &str) -> rusqlite::Result<Change> {
    let value: Option<String> = r.get(3)?;
    Ok(Change {
        owner: owner.to_owned(),
        topic: r.get(0)?,
        key: r.get(1)?,
        version: r.get::<_, i64>(2)? as u64,
        deleted: value.is_none(),
        value: value.unwrap_or_default(),
    })
}

fn owned(db: &Db, id: EndpointId, owner: &str, topic: &str) -> Result<BTreeMap<String, Change>> {
    let mut q =
        db.prepare_cached("SELECT topic,key,seq,value FROM entries WHERE owner=?1 AND topic=?2")?;
    let rows = q.query_map((id.to_string(), topic), |r| row(r, owner))?;
    let mut out = BTreeMap::new();
    for c in rows {
        let c = c?;
        out.insert(c.key.clone(), c);
    }
    Ok(out)
}
// Returns whether the change was newer than what we held.
fn save(db: &Db, owner: &str, c: &Change, arrived: u64) -> Result<bool> {
    let value = (!c.deleted).then_some(c.value.as_str());
    Ok(db
        .prepare_cached(
            "INSERT INTO entries VALUES(?,?,?,?,?,?) ON CONFLICT(owner,topic,key) DO UPDATE
             SET seq=excluded.seq,value=excluded.value,arrived=excluded.arrived
             WHERE entries.seq<excluded.seq",
        )?
        .execute((
            owner,
            &c.topic,
            &c.key,
            i64::try_from(c.version)?,
            value,
            i64::try_from(arrived)?,
        ))?
        > 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::owners::Peers;
    use iroh::{Endpoint, SecretKey, endpoint::presets};

    #[tokio::test]
    async fn a_failed_purge_leaves_the_pin_for_a_retry() -> Result<()> {
        let ep = Endpoint::builder(presets::Minimal)
            .clear_ip_transports()
            .bind_addr("127.0.0.1:0")?
            .bind()
            .await?;
        let dir = std::env::temp_dir().join(format!("purge-{}", ep.id()));
        let node = Node::attach_key(&dir, "a", ep, "t", "k")?;
        let pin = (SecretKey::generate().public(), "127.0.0.1:1".parse()?);
        let peers = Peers::from([("b".into(), pin)]);
        node.set_peers(peers.clone())?;
        let cached = Change {
            owner: "b".into(),
            topic: "t".into(),
            key: "k".into(),
            version: 1,
            value: "old".into(),
            deleted: false,
        };
        let db = |read_only: bool| {
            let store = node.0.store.lock().unwrap();
            store.db.pragma_update(None, "query_only", read_only)
        };
        save(
            &node.0.store.lock().unwrap().db,
            &node.0.owner_key("b", pin.0),
            &cached,
            1,
        )?;
        db(true)?;
        assert!(node.set_peers(Peers::new()).is_err());
        db(false)?;
        node.set_peers(Peers::new())?;
        node.set_peers(peers)?;
        let (_, view) = node.watch_key("t", "k", None).await?;
        assert_eq!(view["b"], (pin.0, None, None));
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }
}
