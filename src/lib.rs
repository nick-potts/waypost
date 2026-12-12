use anyhow::{Result, bail, ensure};
use iroh::{EndpointId, SecretKey, Signature};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashSet},
    fs,
    net::SocketAddr,
    path::Path,
    sync::{Arc, Mutex},
};
use tokio::sync::{broadcast, watch};
mod transport;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Change {
    pub owner: String,
    pub name: String,
    pub version: u64,
    pub value: String,
    pub required: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Record {
    change: Change,
    receipt: bool,
    signature: Signature,
    #[serde(skip)]
    via: Option<EndpointId>,
}
type Slot = (String, String, bool);
impl Record {
    fn slot(&self) -> Slot {
        (
            self.change.owner.clone(),
            self.change.name.clone(),
            self.receipt,
        )
    }
}
fn message(change: &Change, receipt: bool) -> Vec<u8> {
    serde_json::to_vec(&("waypost/1", receipt, change)).unwrap()
}
fn digest(change: &Change) -> String {
    blake3::hash(&message(change, false)).to_string()
}

#[derive(Deserialize)]
struct Member {
    key: EndpointId,
    addr: SocketAddr,
    topics: Vec<String>,
}
#[derive(Deserialize)]
struct Network {
    name: String,
    members: BTreeMap<String, Member>,
    #[serde(default)]
    dial: Option<Vec<String>>,
    #[serde(default)]
    writers: BTreeMap<String, String>,
}
impl Network {
    fn neighbours(&self) -> Vec<String> {
        if let Some(peers) = &self.dial {
            return peers.clone();
        }
        let mut peers = std::collections::BTreeSet::new();
        for topic in &self.members[&self.name].topics {
            let ids: Vec<_> = self
                .members
                .keys()
                .filter(|id| self.permits(id, topic))
                .collect();
            let index = ids.iter().position(|id| **id == self.name).unwrap();
            if ids.len() <= 6 {
                // Orient the complete graph as a ring so each restarted node can dial out.
                let n = ids.len();
                for step in 1..=n / 2 {
                    if 2 * step != n || index < n / 2 {
                        peers.insert(ids[(index + step) % n].clone());
                    }
                }
            } else {
                for step in [1, ids.len().isqrt()] {
                    peers.insert(ids[(index + step) % ids.len()].clone());
                }
            }
        }
        peers.into_iter().collect()
    }

    fn permits(&self, who: &str, name: &str) -> bool {
        self.members
            .get(who)
            .is_some_and(|m| m.topics.iter().any(|t| t == name))
    }
    fn check(&self, c: &Change, receipt: bool) -> Result<()> {
        ensure!(
            c.version > 0 && self.permits(&c.owner, &c.name) && self.permits(&self.name, &c.name),
            "outside membership"
        );
        match self.writers.get(&c.name) {
            None => ensure!(!receipt && c.required.is_empty(), "no designated writer"),
            Some(writer) if receipt => ensure!(
                c.required.is_empty() && c.value.len() == 64 && self.permits(writer, &c.name),
                "invalid receipt"
            ),
            Some(writer) => ensure!(
                writer == &c.owner
                    && !c.required.is_empty()
                    && c.required.iter().all(|r| self.permits(r, &c.name))
                    && c.required.iter().collect::<HashSet<_>>().len() == c.required.len(),
                "invalid writer or required readers"
            ),
        }
        Ok(())
    }
}
struct State {
    db: Connection,
    rows: BTreeMap<Slot, Arc<Record>>,
}
struct Inner {
    net: Network,
    key: SecretKey,
    state: Mutex<State>,
    changes: watch::Sender<()>,
    links: watch::Sender<BTreeMap<String, usize>>,
    updates: broadcast::Sender<Arc<Record>>,
}
#[derive(Clone)]
pub struct Node(Arc<Inner>);
const MAX: usize = 4 * 1024 * 1024;

impl Node {
    pub async fn open(dir: &Path) -> Result<Self> {
        let net: Network = serde_json::from_slice(&fs::read(dir.join("network.json"))?)?;
        let key = SecretKey::from_bytes(
            &fs::read(dir.join("key"))?
                .try_into()
                .map_err(|_| anyhow::anyhow!("expected 32-byte key"))?,
        );
        ensure!(
            net.members
                .get(&net.name)
                .is_some_and(|m| m.key == key.public()),
            "identity mismatch"
        );
        ensure!(
            net.members
                .values()
                .map(|m| m.key)
                .collect::<HashSet<_>>()
                .len()
                == net.members.len(),
            "duplicate key"
        );
        ensure!(
            net.dial
                .iter()
                .flatten()
                .all(|m| net.members.contains_key(m) && m != &net.name),
            "invalid neighbour"
        );
        let db = Connection::open(dir.join("state.db"))?;
        db.execute_batch("PRAGMA locking_mode=EXCLUSIVE; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
 CREATE TABLE IF NOT EXISTS current(owner TEXT,name TEXT,receipt INTEGER,record BLOB,PRIMARY KEY(owner,name,receipt)) WITHOUT ROWID; BEGIN EXCLUSIVE; COMMIT;")?;
        let mut rows = BTreeMap::new();
        {
            let mut query = db.prepare("SELECT record FROM current")?;
            for row in query.query_map([], |r| r.get::<_, Vec<u8>>(0))? {
                let record: Record = serde_json::from_slice(&row?)?;
                if net.permits(&net.name, &record.change.name)
                    && net.permits(&record.change.owner, &record.change.name)
                {
                    record.verify(&net)?;
                    rows.insert(record.slot(), Arc::new(record));
                }
            }
        }
        let node = Node(Arc::new(Inner {
            net,
            key,
            state: Mutex::new(State { db, rows }),
            changes: watch::channel(()).0,
            links: watch::channel(BTreeMap::new()).0,
            updates: broadcast::channel(256).0,
        }));
        node.start().await?;
        Ok(node)
    }
    pub fn name(&self) -> &str {
        &self.0.net.name
    }
    /// Return the current direct neighbours, waiting if the given list is unchanged.
    pub async fn peers(&self, previous: Option<Vec<String>>) -> Vec<String> {
        let mut rx = self.0.links.subscribe();
        loop {
            let peers = rx.borrow_and_update().keys().cloned().collect::<Vec<_>>();
            if previous.as_ref() != Some(&peers) {
                return peers;
            }
            rx.changed().await.expect("self holds the sender");
        }
    }
    pub fn snapshot(&self, owner: &str, name: &str) -> Result<Option<Change>> {
        ensure!(
            self.0.net.permits(self.name(), name) && self.0.net.permits(owner, name),
            "outside membership"
        );
        Ok(self
            .0
            .state
            .lock()
            .unwrap()
            .rows
            .get(&(owner.into(), name.into(), false))
            .map(|r| r.change.clone()))
    }
    pub async fn next(&self, owner: &str, name: &str, after: u64) -> Result<Change> {
        let mut watch = self.0.changes.subscribe();
        loop {
            if let Some(c) = self.snapshot(owner, name)?
                && c.version > after
            {
                return Ok(c);
            }
            watch.changed().await?;
        }
    }
    pub fn publish(&self, name: &str, value: &str) -> Result<Change> {
        self.write(name, None, value, &[])
    }
    pub fn begin(
        &self,
        name: &str,
        previous: u64,
        value: &str,
        required: &[&str],
    ) -> Result<Change> {
        ensure!(!required.is_empty(), "empty expectation");
        self.write(name, Some(previous), value, required)
    }
    fn write(
        &self,
        name: &str,
        previous: Option<u64>,
        value: &str,
        required: &[&str],
    ) -> Result<Change> {
        let mut state = self.0.state.lock().unwrap();
        let old = state.rows.get(&(self.name().into(), name.into(), false));
        let version = old.map_or(0, |r| r.change.version);
        if let Some(v) = previous {
            ensure!(version == v, "stale version");
            if let Some(r) = old {
                ensure!(state.complete(&r.change), "previous change pending");
            }
        }
        let change = Change {
            owner: self.name().into(),
            name: name.into(),
            version: version
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("version exhausted"))?,
            value: value.into(),
            required: required.iter().map(|s| s.to_string()).collect(),
        };
        self.sign(&mut state, change.clone(), false)?;
        Ok(change)
    }
    fn sign(&self, state: &mut State, change: Change, receipt: bool) -> Result<()> {
        self.0.net.check(&change, receipt)?;
        let signature = self.0.key.sign(&message(&change, receipt));
        self.commit(
            state,
            Record {
                change,
                receipt,
                signature,
                via: None,
            },
        )
    }
    pub fn applied(&self, c: &Change) -> Result<()> {
        let mut state = self.0.state.lock().unwrap();
        state.current(c)?;
        ensure!(
            c.required.iter().any(|s| s == self.name()),
            "not a required reader"
        );
        self.sign(
            &mut state,
            Change {
                owner: self.name().into(),
                name: c.name.clone(),
                version: c.version,
                value: digest(c),
                required: vec![],
            },
            true,
        )
    }
    pub async fn wait(&self, c: &Change) -> Result<()> {
        ensure!(
            c.owner == self.name() && !c.required.is_empty(),
            "expected local change"
        );
        let mut watch = self.0.changes.subscribe();
        loop {
            {
                let state = self.0.state.lock().unwrap();
                state.current(c)?;
                if state.complete(c) {
                    return Ok(());
                }
            }
            watch.changed().await?;
        }
    }
    fn commit(&self, state: &mut State, r: Record) -> Result<()> {
        let slot = r.slot();
        if let Some(old) = state.rows.get(&slot)
            && old.change.version >= r.change.version
        {
            return Ok(());
        }
        let bytes = serde_json::to_vec(&r)?;
        ensure!(bytes.len() <= MAX, "record too large");
        state.db.execute(
            "INSERT OR REPLACE INTO current VALUES(?,?,?,?)",
            (&slot.0, &slot.1, slot.2, bytes),
        )?;
        let r = Arc::new(r);
        state.rows.insert(slot, r.clone());
        self.0.changes.send_replace(());
        let _ = self.0.updates.send(r);
        Ok(())
    }
}
impl Record {
    fn verify(&self, net: &Network) -> Result<()> {
        net.check(&self.change, self.receipt)?;
        net.members[&self.change.owner]
            .key
            .verify(&message(&self.change, self.receipt), &self.signature)
            .map_err(|_| anyhow::anyhow!("bad signature"))
    }
}
impl State {
    fn current(&self, c: &Change) -> Result<()> {
        if self
            .rows
            .get(&(c.owner.clone(), c.name.clone(), false))
            .is_none_or(|r| r.change != *c)
        {
            bail!("change is not current")
        }
        Ok(())
    }
    fn complete(&self, c: &Change) -> bool {
        let hash = digest(c);
        c.required.iter().all(|id| {
            self.rows
                .get(&(id.clone(), c.name.clone(), true))
                .is_some_and(|r| r.change.version == c.version && r.change.value == hash)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn forwarding_does_not_authorize_changes() {
        let operator = SecretKey::generate();
        let relay = SecretKey::generate();
        let network: Network = serde_json::from_value(json!({
            "name":"relay", "writers":{"web":"cli"},
            "members":{
                "cli":{"addr":"127.0.0.1:1","topics":["web"],"key":operator.public()},
                "relay":{"addr":"127.0.0.1:2","topics":["web"],"key":relay.public()}
            }
        }))
        .unwrap();
        let change = Change {
            owner: "cli".into(),
            name: "web".into(),
            version: 1,
            value: "green".into(),
            required: vec!["relay".into()],
        };
        let mut r = Record {
            signature: operator.sign(&message(&change, false)),
            change,
            receipt: false,
            via: Some(relay.public()),
        };
        r.verify(&network).unwrap();
        r.change.value = "blue".into();
        assert!(r.verify(&network).is_err());
        r.signature = relay.sign(&message(&r.change, false));
        assert!(r.verify(&network).is_err());
        r.change.owner = "relay".into();
        r.signature = relay.sign(&message(&r.change, false));
        assert!(r.verify(&network).is_err());
    }
}
