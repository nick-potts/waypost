mod connections;
mod replication;
mod store;

use crate::{
    ALPN,
    direct::{self, Server},
};
use anyhow::{Context, Result, ensure};
use iroh::{Endpoint, EndpointId, SecretKey, endpoint::Connection, protocol::Router};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    path::Path,
    sync::{Arc, Mutex, Weak, atomic::AtomicU64},
};
use store::Store;
use tokio::sync::watch;

type Peers = BTreeMap<String, (EndpointId, SocketAddr)>;
const MAX: usize = 4 << 20;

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
    fn check_size(&self) -> Result<()> {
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

struct Inner {
    name: String,
    server: Option<Arc<Server>>,
    ep: Endpoint,
    store: Mutex<Store>,
    members: watch::Sender<Peers>,
    connections: Mutex<BTreeMap<usize, Connection>>,
    followers: Mutex<BTreeMap<String, tokio::task::AbortHandle>>,
    next_subscription: AtomicU64,
    live: watch::Sender<connections::Subscriptions>,
    updates: watch::Sender<u64>,
    local: watch::Sender<()>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        for task in self.followers.get_mut().unwrap().values() {
            task.abort();
        }
        for conn in self.connections.get_mut().unwrap().values() {
            conn.close(0u8.into(), b"owner stopped");
        }
    }
}

#[derive(Clone)]
pub struct Node(Arc<Inner>);

impl Node {
    pub async fn open(dir: &Path) -> Result<Self> {
        let (name, key, addr, server) = Server::load(dir)?;
        Self::start(dir, &name, key, addr, Some(server)).await
    }
    pub async fn bind(dir: &Path, name: &str, key: SecretKey, addr: SocketAddr) -> Result<Self> {
        Self::start(dir, name, key, addr, None).await
    }
    async fn start(
        dir: &Path,
        name: &str,
        key: SecretKey,
        addr: SocketAddr,
        server: Option<Arc<Server>>,
    ) -> Result<Self> {
        let store = Store::open(dir, name, key.public())?;
        let relay = server.as_ref().and_then(|s| s.relay());
        let ep = direct::endpoint(key, addr, relay).await?;
        let node = Self::new(store, name, ep.clone(), server)?;
        let router = Router::builder(ep).accept(ALPN, node.protocol()).spawn();
        let mut stop = node.0.members.subscribe();
        tokio::spawn(async move {
            while stop.changed().await.is_ok() {}
            let _ = router.shutdown().await;
        });
        Ok(node)
    }

    /// Use the application's endpoint. Register `node.protocol()` on
    /// `waypost::ALPN` and let the application shut down its own router.
    pub fn attach(dir: &Path, name: &str, ep: Endpoint) -> Result<Self> {
        Self::attach_scoped(dir, name, ep, None)
    }

    /// Limit every owner, including this node, to a single observation.
    /// This bounds both the key count and retained values per peer.
    pub fn attach_key(
        dir: &Path,
        name: &str,
        ep: Endpoint,
        topic: &str,
        key: &str,
    ) -> Result<Self> {
        Self::attach_scoped(dir, name, ep, Some((topic.into(), key.into())))
    }

    fn attach_scoped(
        dir: &Path,
        name: &str,
        ep: Endpoint,
        scope: Option<(String, String)>,
    ) -> Result<Self> {
        let mut store = Store::open(dir, name, ep.id())?;
        // We cannot know which pins the host withdrew while we were stopped.
        store.attach(ep.id(), scope)?;
        Self::new(store, name, ep, None)
    }

    fn new(store: Store, name: &str, ep: Endpoint, server: Option<Arc<Server>>) -> Result<Self> {
        let node = Self(Arc::new(Inner {
            name: name.into(),
            server: server.clone(),
            ep: ep.clone(),
            store: Mutex::new(store),
            members: watch::channel(Peers::new()).0,
            connections: Mutex::default(),
            followers: Mutex::default(),
            next_subscription: AtomicU64::new(0),
            live: watch::channel(BTreeMap::new()).0,
            updates: watch::channel(0).0,
            local: watch::channel(()).0,
        }));
        if let Some(s) = server.as_ref() {
            node.set_peers(s.members())?;
            let weak = Arc::downgrade(&node.0);
            let s = s.clone();
            tokio::spawn(async move {
                s.introduce(ep, move |peers| {
                    let Some(inner) = weak.upgrade() else { return };
                    let _ = Node(inner).set_peers(peers);
                })
                .await
            });
        }
        Ok(node)
    }
    pub fn name(&self) -> &str {
        &self.0.name
    }
    /// Follow each peer's entries. Only added, moved or removed peers
    /// change any link, so one admission doesn't redial the network.
    pub fn set_peers(&self, mut peers: Peers) -> Result<()> {
        peers.remove(self.name());
        let mut ids = BTreeSet::from([self.0.ep.id()]);
        ensure!(
            peers.values().all(|(id, _)| ids.insert(*id)),
            "duplicate endpoint"
        );
        let mut followers = self.0.followers.lock().unwrap();
        let mut added = Peers::new();
        let mut purge = Ok(());
        let changed = self.0.members.send_if_modified(|current| {
            if *current == peers {
                return false;
            }
            added = peers
                .iter()
                .filter(|(name, entry)| current.get(*name) != Some(entry))
                .map(|(name, entry)| (name.clone(), *entry))
                .collect();
            let retained: BTreeSet<_> = current
                .iter()
                .filter(|(name, (id, _))| peers.get(*name).is_some_and(|new| new.0 == *id))
                .map(|(_, (id, _))| *id)
                .collect();
            // Purge first. A failed purge must leave the old pins in place, or
            // a retry would see no change and re-adding a pin would revive them.
            if current.len() != retained.len() {
                let owners = current
                    .iter()
                    .filter(|(_, (id, _))| !retained.contains(id))
                    .map(|(name, (id, _))| self.0.owner_key(name, *id));
                purge = self.0.store.lock().unwrap().discard(owners);
                if purge.is_err() {
                    return false;
                }
            }
            followers.retain(|name, task| {
                let keep = current.get(name) == peers.get(name);
                if !keep {
                    task.abort();
                }
                keep
            });
            self.0.connections.lock().unwrap().retain(|_, conn| {
                let keep = retained.contains(&conn.remote_id());
                if !keep {
                    conn.close(0u8.into(), b"removed");
                }
                keep
            });
            self.0.live.send_if_modified(|live| {
                let before = live.len();
                live.retain(|name, _| {
                    current
                        .get(name)
                        .is_some_and(|(id, _)| retained.contains(id))
                });
                before != live.len()
            });
            *current = peers;
            self.0.updates.send_modify(|rev| *rev += 1);
            true
        });
        if !changed {
            return purge;
        }
        for (name, (id, addr)) in added {
            let task = replication::follow_peer(self, name.clone(), id, addr);
            followers.insert(name, task);
        }
        Ok(())
    }
    /// The operator's assignment for every admitted machine, including self.
    /// Pass zero to read immediately, or the last revision to wait for a change.
    pub async fn assignments(&self, after: u64) -> Result<(u64, BTreeMap<String, String>)> {
        self.0
            .server
            .as_ref()
            .context("application manages members")?
            .assignments(after)
            .await
    }
    pub async fn directory(&self, previous: Option<Vec<String>>) -> Vec<String> {
        let mut rx = self.0.members.subscribe();
        loop {
            let names = rx.borrow_and_update().keys().cloned().collect();
            if previous.as_ref() != Some(&names) {
                return names;
            }
            rx.changed().await.unwrap();
        }
    }
}

fn current(weak: &Weak<Inner>) -> Result<Arc<Inner>> {
    weak.upgrade().context("closed")
}
