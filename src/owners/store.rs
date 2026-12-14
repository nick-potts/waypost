use super::{Batch, Change, Changes, Inner, MAX, Node, Resume};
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
    _lock: File,
    // Local arrival order across all owners, so a watcher needs one cursor.
    arrived: u64,
}

impl Store {
    pub(super) fn open(dir: &Path) -> Result<Self> {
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
        Ok(Self {
            db,
            _lock: lock,
            arrived,
        })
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
    pub(super) fn cursor(&self, id: EndpointId) -> Result<u64> {
        Ok(self.db.query_row(
            "SELECT coalesce(max(seq),0) FROM entries WHERE owner=?",
            [id.to_string()],
            |r| Ok(r.get::<_, i64>(0)? as u64),
        )?)
    }
}

impl Inner {
    pub(super) fn apply_remote(&self, id: EndpointId, change: &Change) -> Result<()> {
        ensure!(
            self.members
                .borrow()
                .peers
                .get(&change.owner)
                .is_some_and(|m| m.0 == id),
            "removed"
        );
        let mut store = self.store.lock().unwrap();
        let arrived = store.arrived + 1;
        if save(&store.db, id, change, arrived)? {
            store.arrived = arrived;
        }
        drop(store);
        self.updates.send_replace(());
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
        let first = store.cursor(id)? + 1;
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
            ensure!(serde_json::to_vec(&c)?.len() <= MAX, "oversize");
            arrived += 1;
            save(&tx, id, &c, arrived)?;
            out.push(c);
        }
        tx.commit()?;
        store.arrived = arrived;
        drop(store);
        self.0.updates.send_replace(());
        self.0.local.send_replace(());
        Ok(out)
    }
    fn key_of(&self, owner: &str) -> Result<EndpointId> {
        if owner == self.name() {
            return Ok(self.0.ep.id());
        }
        Ok(self
            .0
            .members
            .borrow()
            .peers
            .get(owner)
            .context("not a member")?
            .0)
    }
    /// The current value of one entry, if it exists.
    pub fn get(&self, owner: &str, topic: &str, key: &str) -> Result<Option<Change>> {
        let id = self.key_of(owner)?;
        let store = self.0.store.lock().unwrap();
        let mut q = store.db.prepare_cached(
            "SELECT topic,key,seq,value FROM entries WHERE owner=?1 AND topic=?2 AND key=?3",
        )?;
        Ok(q.query_row((id.to_string(), topic, key), |r| row(r, owner))
            .optional()?
            .filter(|c| !c.deleted))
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
        Ok(self
            .scan(topic, cursor, Resume::Members(previous))
            .await?
            .entries)
    }

    pub(crate) async fn scan(&self, topic: &str, after: u64, resume: Resume<'_>) -> Result<Batch> {
        let mut updates = self.0.updates.subscribe();
        loop {
            updates.borrow_and_update();
            {
                let roster = self.0.members.borrow();
                let generation = roster.generation;
                let mut owners: BTreeMap<String, String> = roster
                    .peers
                    .iter()
                    .map(|(name, (id, _))| (id.to_string(), name.clone()))
                    .collect();
                owners.insert(self.0.ep.id().to_string(), self.name().into());
                let members: Vec<String> = {
                    let mut names: Vec<String> = owners.values().cloned().collect();
                    names.sort();
                    names
                };
                let store = self.0.store.lock().unwrap();
                drop(roster);
                let (cursor, previous) = match resume {
                    Resume::Members(previous) => (after, previous),
                    Resume::Generation(Some(previous_generation))
                        if previous_generation == generation && after <= store.arrived =>
                    {
                        (after, Some(members.as_slice()))
                    }
                    Resume::Generation(_) => (0, None),
                };
                let newly_admitted: BTreeSet<&str> = match previous {
                    Some(old) if old != members => owners
                        .values()
                        .filter(|n| !old.contains(n))
                        .map(String::as_str)
                        .collect(),
                    _ => BTreeSet::new(),
                };
                let mut q = store.db.prepare_cached(
                    "SELECT owner,topic,key,seq,value,arrived FROM entries
                     WHERE topic=?1 AND (arrived>?2 OR ?3)
                     ORDER BY arrived",
                )?;
                let mut changes = Vec::new();
                let mut rows =
                    q.query((topic, i64::try_from(cursor)?, !newly_admitted.is_empty()))?;
                while let Some(r) = rows.next()? {
                    let Some(name) = owners.get(&r.get::<_, String>(0)?) else {
                        continue;
                    };
                    let arrived = r.get::<_, i64>(5)? as u64;
                    if arrived <= cursor && !newly_admitted.contains(name.as_str()) {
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
                    return Ok(Batch {
                        generation,
                        snapshot: previous.is_none(),
                        entries: Changes {
                            cursor: next,
                            members,
                            changes,
                        },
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
                    .query_row((id.to_string(), topic, i64::try_from(after)?), |r| {
                        row(r, owner)
                    })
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
fn save(db: &Db, id: EndpointId, c: &Change, arrived: u64) -> Result<bool> {
    let value = (!c.deleted).then_some(c.value.as_str());
    Ok(db
        .prepare_cached(
            "INSERT INTO entries VALUES(?,?,?,?,?,?) ON CONFLICT(owner,topic,key) DO UPDATE
             SET seq=excluded.seq,value=excluded.value,arrived=excluded.arrived
             WHERE entries.seq<excluded.seq",
        )?
        .execute((
            id.to_string(),
            &c.topic,
            &c.key,
            i64::try_from(c.version)?,
            value,
            i64::try_from(arrived)?,
        ))?
        > 0)
}
