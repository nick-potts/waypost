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
    sync::{Arc, Mutex, Weak},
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
    /// Check the encoded owner frame before accepting an import. Set the
    /// version to u64::MAX to allow for all future sequence numbers.
    pub fn check_size(&self) -> Result<()> {
        ensure!(serde_json::to_vec(self)?.len() <= MAX, "oversize");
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

/// Latest locally received values for a single owner and topic. Updates
/// arrive independently, so this may include part of a remote publication.
pub struct View {
    pub version: u64,
    pub entries: BTreeMap<String, String>,
}

struct Inner {
    name: String,
    server: Option<Arc<Server>>,
    ep: Endpoint,
    store: Mutex<Store>,
    members: watch::Sender<Peers>,
    live: watch::Sender<BTreeMap<String, Connection>>,
    updates: watch::Sender<()>,
    local: watch::Sender<()>,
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
        let relay = server.as_ref().and_then(|s| s.relay());
        let ep = direct::endpoint(key, addr, relay).await?;
        let node = Self::new(Store::open(dir)?, name, ep.clone(), server)?;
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
        Self::new(Store::open(dir)?, name, ep, None)
    }

    /// Keep the application's state and Waypost's version counters in a
    /// single SQLite database. Reserve entries, by_owner and by_topic for
    /// Waypost. Run only one Node on this file at a time.
    pub fn attach_database(db: rusqlite::Connection, name: &str, ep: Endpoint) -> Result<Self> {
        Self::new(Store::database(db)?, name, ep, None)
    }

    fn new(store: Store, name: &str, ep: Endpoint, server: Option<Arc<Server>>) -> Result<Self> {
        let node = Self(Arc::new(Inner {
            name: name.into(),
            server: server.clone(),
            ep: ep.clone(),
            store: Mutex::new(store),
            members: watch::channel(Peers::new()).0,
            live: watch::channel(BTreeMap::new()).0,
            updates: watch::channel(()).0,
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
        let mut added = Peers::new();
        let changed = self.0.members.send_if_modified(|current| {
            if *current == peers {
                return false;
            }
            added = peers
                .iter()
                .filter(|(name, entry)| current.get(*name) != Some(entry))
                .map(|(name, entry)| (name.clone(), *entry))
                .collect();
            *current = peers.clone();
            true
        });
        if !changed {
            return Ok(());
        }
        self.0.live.send_if_modified(|live| {
            let before = live.len();
            live.retain(|name, conn| peers.get(name).is_some_and(|m| m.0 == conn.remote_id()));
            before != live.len()
        });
        self.0.updates.send_replace(());
        replication::follow(self, added);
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
