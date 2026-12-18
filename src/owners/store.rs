use super::observations::Change;
use anyhow::{Context, Result, ensure};
use iroh::EndpointId;
use rusqlite::{Connection as Db, OptionalExtension, Row};
use std::{collections::BTreeMap, fs::File, os::unix::fs::OpenOptionsExt, path::Path};

/// What identifies another owner's rows.
pub(super) enum Keyed {
    /// A signed directory binds each key to its name.
    ByKey,
    // A host can reassign an endpoint to another name. Never relabel a cached
    // value or resume a different owner's sequence.
    ByPin,
}

/// The latest entry per owner, topic and key, in one SQLite file that a
/// single node holds locked.
pub(super) struct Store {
    db: Db,
    id: EndpointId,
    name: String,
    keyed: Keyed,
    scope: Option<(String, String)>,
    _lock: File,
    // Local arrival order across all owners, so a watcher needs one cursor.
    arrived: u64,
}

const ENTRY: &str = "topic,key,seq,value";

fn entry(r: &Row, owner: &str) -> rusqlite::Result<Change> {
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

impl Store {
    pub(super) fn open(dir: &Path, name: &str, id: EndpointId, keyed: Keyed) -> Result<Self> {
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
            id,
            name: name.into(),
            keyed,
            _lock: lock,
            scope: None,
            arrived,
        })
    }

    /// Forget every other owner and, with a scope, refuse any other observation.
    pub(super) fn attach(&mut self, scope: Option<(String, String)>) -> Result<()> {
        let me = self.owner(&self.name, self.id);
        if let Some((topic, key)) = &scope {
            let mismatch: bool = self.db.query_row(
                "SELECT EXISTS(SELECT 1 FROM entries WHERE owner=? AND (topic!=? OR key!=?))",
                (&me, topic, key),
                |r| r.get(0),
            )?;
            ensure!(!mismatch, "unrelated observations in owner directory");
        }
        self.scope = scope;
        self.db
            .execute("DELETE FROM entries WHERE owner != ?", [me])?;
        Ok(())
    }

    fn owner(&self, name: &str, id: EndpointId) -> String {
        match self.keyed {
            Keyed::ByPin if id != self.id => format!("{id}:{name}"),
            _ => id.to_string(),
        }
    }

    fn in_scope(scope: &Option<(String, String)>, change: &Change) -> Result<()> {
        ensure!(
            scope
                .as_ref()
                .is_none_or(|(topic, key)| change.topic == *topic && change.key == *key),
            "unexpected observation"
        );
        Ok(())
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

    pub(super) fn discard<'a>(
        &mut self,
        owners: impl Iterator<Item = (&'a str, EndpointId)>,
    ) -> Result<()> {
        let owners: Vec<String> = owners.map(|(name, id)| self.owner(name, id)).collect();
        let tx = self.db.transaction()?;
        for owner in owners {
            tx.execute("DELETE FROM entries WHERE owner=?", [owner])?;
        }
        Ok(tx.commit()?)
    }

    /// Edit this node's own entries under `topic`. `plan` sees the current
    /// entries and returns each key's new value, or None to delete it.
    pub(super) fn publish(
        &mut self,
        topic: &str,
        plan: impl FnOnce(&BTreeMap<String, Change>) -> Vec<(String, Option<String>)>,
    ) -> Result<Vec<Change>> {
        let owner = self.owner(&self.name, self.id);
        let mut current = BTreeMap::new();
        {
            let mut q = self.db.prepare_cached(&format!(
                "SELECT {ENTRY} FROM entries WHERE owner=?1 AND topic=?2"
            ))?;
            for c in q.query_map((&owner, topic), |r| entry(r, &self.name))? {
                let c = c?;
                current.insert(c.key.clone(), c);
            }
        }
        let edits = plan(&current);
        if edits.is_empty() {
            return Ok(vec![]);
        }
        let first = self.cursor(&self.name, self.id)? + 1;
        let mut out = Vec::with_capacity(edits.len());
        let mut arrived = self.arrived;
        let tx = self.db.transaction()?;
        for (version, (key, value)) in (first..).zip(edits) {
            let c = Change {
                owner: self.name.clone(),
                topic: topic.into(),
                key,
                version,
                deleted: value.is_none(),
                value: value.unwrap_or_default(),
            };
            Self::in_scope(&self.scope, &c)?;
            c.check_size()?;
            arrived += 1;
            Self::save(&tx, &owner, &c, arrived)?;
            out.push(c);
        }
        tx.commit()?;
        self.arrived = arrived;
        Ok(out)
    }

    /// Store another owner's change. Returns whether it was newer than what we held.
    pub(super) fn accept(&mut self, id: EndpointId, change: &Change) -> Result<bool> {
        Self::in_scope(&self.scope, change)?;
        let arrived = self.arrived + 1;
        let saved = Self::save(&self.db, &self.owner(&change.owner, id), change, arrived)?;
        if saved {
            self.arrived = arrived;
        }
        Ok(saved)
    }

    pub(super) fn arrived(&self) -> u64 {
        self.arrived
    }

    // An owner sends its entries in version order, so its highest stored
    // version is where a new subscription resumes.
    pub(super) fn cursor(&self, name: &str, id: EndpointId) -> Result<u64> {
        Ok(self.db.query_row(
            "SELECT coalesce(max(seq),0) FROM entries WHERE owner=?",
            [self.owner(name, id)],
            |r| Ok(r.get::<_, i64>(0)? as u64),
        )?)
    }

    /// The owner's first entry after version `after`, under any topic.
    pub(super) fn next(&self, name: &str, id: EndpointId, after: u64) -> Result<Option<Change>> {
        let mut q = self.db.prepare_cached(&format!(
            "SELECT {ENTRY} FROM entries WHERE owner=?1 AND seq>?2 ORDER BY seq LIMIT 1"
        ))?;
        Ok(
            q.query_row((self.owner(name, id), i64::try_from(after)?), |r| {
                entry(r, name)
            })
            .optional()?,
        )
    }

    pub(super) fn next_under(
        &self,
        name: &str,
        id: EndpointId,
        topic: &str,
        after: u64,
    ) -> Result<Option<Change>> {
        let mut q = self.db.prepare_cached(&format!(
            "SELECT {ENTRY} FROM entries
             WHERE owner=?1 AND topic=?2 AND seq>?3 ORDER BY seq LIMIT 1"
        ))?;
        Ok(
            q.query_row((self.owner(name, id), topic, i64::try_from(after)?), |r| {
                entry(r, name)
            })
            .optional()?,
        )
    }

    /// One entry, including a deletion.
    pub(super) fn get(
        &self,
        name: &str,
        id: EndpointId,
        topic: &str,
        key: &str,
    ) -> Result<Option<Change>> {
        let mut q = self.db.prepare_cached(&format!(
            "SELECT {ENTRY} FROM entries WHERE owner=?1 AND topic=?2 AND key=?3"
        ))?;
        Ok(
            q.query_row((self.owner(name, id), topic, key), |r| entry(r, name))
                .optional()?,
        )
    }

    /// Entries under `topic` in arrival order. An owner flagged fresh
    /// contributes everything it has; the others only what arrived after `cursor`.
    pub(super) fn arrivals(
        &self,
        topic: &str,
        cursor: u64,
        owners: &[(&str, EndpointId, bool)],
    ) -> Result<Vec<Change>> {
        let by_key: BTreeMap<String, (&str, bool)> = owners
            .iter()
            .map(|&(name, id, fresh)| (self.owner(name, id), (name, fresh)))
            .collect();
        let any_fresh = owners.iter().any(|&(_, _, fresh)| fresh);
        let mut q = self.db.prepare_cached(&format!(
            "SELECT {ENTRY},owner,arrived FROM entries
             WHERE topic=?1 AND (arrived>?2 OR ?3)
             ORDER BY arrived"
        ))?;
        let mut rows = q.query((topic, i64::try_from(cursor)?, any_fresh))?;
        let mut out = Vec::new();
        while let Some(r) = rows.next()? {
            let Some(&(name, fresh)) = by_key.get(&r.get::<_, String>(4)?) else {
                continue;
            };
            if fresh || r.get::<_, i64>(5)? as u64 > cursor {
                out.push(entry(r, name)?);
            }
        }
        Ok(out)
    }

    #[cfg(test)]
    pub(super) fn refuse_writes(&self, refuse: bool) -> Result<()> {
        Ok(self.db.pragma_update(None, "query_only", refuse)?)
    }
}
