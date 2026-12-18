mod connections;
mod observations;
mod replication;
mod store;
mod subscriptions;

use crate::{
    ALPN,
    direct::{self, Machine, Server},
};
use anyhow::{Context, Result, ensure};
use iroh::{Endpoint, EndpointId, SecretKey, endpoint::Connection, protocol::Router};
pub use observations::{Change, Changes};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    path::Path,
    sync::{Arc, Mutex, Weak, atomic::AtomicU64},
};
use store::{Keyed, Store};
use tokio::sync::watch;

type Peers = BTreeMap<String, (EndpointId, SocketAddr)>;

struct Inner {
    name: String,
    /// Present when members come from a signed directory, absent when the
    /// host supplies them through `set_peers`.
    directory: Option<Arc<Server>>,
    ep: Endpoint,
    store: Mutex<Store>,
    members: watch::Sender<Peers>,
    connections: Mutex<BTreeMap<usize, Connection>>,
    followers: Mutex<BTreeMap<String, tokio::task::AbortHandle>>,
    next_subscription: AtomicU64,
    live: watch::Sender<subscriptions::Subscriptions>,
    // Bumped while holding the lock on whatever changed, so `watch_key`
    // reads a revision that matches the members, entries and links it sees.
    updates: watch::Sender<u64>,
    local: watch::Sender<()>,
}

impl Inner {
    fn signed(&self) -> Result<&Server> {
        self.directory
            .as_deref()
            .context("application manages members")
    }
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
    /// Serve the machine whose key and signed directory are in `dir`.
    pub async fn open(dir: &Path) -> Result<Self> {
        let Machine {
            name,
            key,
            addr,
            server,
        } = Server::load(dir)?;
        let store = Store::open(dir, &name, key.public(), Keyed::ByKey)?;
        let ep = direct::endpoint(key, addr, server.relay()).await?;
        let node = Self::new(store, &name, ep.clone(), Some(server.clone()));
        node.set_peers(server.members())?;
        let weak = Arc::downgrade(&node.0);
        tokio::spawn(server.introduce(ep.clone(), move |peers| {
            if let Some(inner) = weak.upgrade()
                && let Err(err) = Node(inner).set_peers(peers)
            {
                trace(format_args!("directory edit not applied"), &err);
            }
        }));
        node.route(ep);
        Ok(node)
    }
    /// Run on an endpoint of our own. The host supplies members through `set_peers`.
    pub async fn bind(dir: &Path, name: &str, key: SecretKey, addr: SocketAddr) -> Result<Self> {
        let store = Store::open(dir, name, key.public(), Keyed::ByPin)?;
        let ep = direct::endpoint(key, addr, None).await?;
        let node = Self::new(store, name, ep.clone(), None);
        node.route(ep);
        Ok(node)
    }
    fn route(&self, ep: Endpoint) {
        let router = Router::builder(ep).accept(ALPN, self.protocol()).spawn();
        let mut last_handle_dropped = self.0.members.subscribe();
        tokio::spawn(async move {
            while last_handle_dropped.changed().await.is_ok() {}
            let _ = router.shutdown().await;
        });
    }

    /// Use the application's endpoint. Register `node.protocol()` on
    /// `waypost::ALPN` and let the application shut down its own router.
    pub fn attach(dir: &Path, name: &str, ep: Endpoint) -> Result<Self> {
        Self::embed(dir, name, ep, None)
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
        Self::embed(dir, name, ep, Some((topic.into(), key.into())))
    }

    fn embed(
        dir: &Path,
        name: &str,
        ep: Endpoint,
        scope: Option<(String, String)>,
    ) -> Result<Self> {
        let mut store = Store::open(dir, name, ep.id(), Keyed::ByPin)?;
        // We cannot know which pins the host withdrew while we were stopped.
        store.attach(scope)?;
        Ok(Self::new(store, name, ep, None))
    }

    fn new(store: Store, name: &str, ep: Endpoint, directory: Option<Arc<Server>>) -> Self {
        Self(Arc::new(Inner {
            name: name.into(),
            directory,
            ep,
            store: Mutex::new(store),
            members: watch::channel(Peers::new()).0,
            connections: Mutex::default(),
            followers: Mutex::default(),
            next_subscription: AtomicU64::new(0),
            live: watch::channel(BTreeMap::new()).0,
            updates: watch::channel(0).0,
            local: watch::channel(()).0,
        }))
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
                    .map(|(name, (id, _))| (name.as_str(), *id));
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
                subscriptions::keep_peers(live, |name| {
                    current
                        .get(name)
                        .is_some_and(|(id, _)| retained.contains(id))
                })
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
        self.0.signed()?.assignments(after).await
    }
    /// Every other member, once the list differs from `previous`.
    pub async fn directory(&self, previous: Option<Vec<String>>) -> Vec<String> {
        names(&self.0.members, previous).await
    }
}

async fn names<T>(
    map: &watch::Sender<BTreeMap<String, T>>,
    previous: Option<Vec<String>>,
) -> Vec<String> {
    let mut rx = map.subscribe();
    loop {
        let names = rx.borrow_and_update().keys().cloned().collect();
        if previous.as_ref() != Some(&names) {
            return names;
        }
        rx.changed().await.unwrap();
    }
}

fn current(weak: &Weak<Inner>) -> Result<Arc<Inner>> {
    weak.upgrade().context("closed")
}

/// Links, streams and roster updates fail quietly by design: the other end
/// sees the stream close. Set WAYPOST_DEBUG to print why on this end.
fn trace(what: std::fmt::Arguments, err: &anyhow::Error) {
    if std::env::var_os("WAYPOST_DEBUG").is_some() {
        eprintln!("{what}: {err:#}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iroh::endpoint::presets;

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
        let store = || node.0.store.lock().unwrap();
        assert!(store().accept(pin.0, &cached)?);
        store().refuse_writes(true)?;
        assert!(node.set_peers(Peers::new()).is_err());
        store().refuse_writes(false)?;
        node.set_peers(Peers::new())?;
        node.set_peers(peers)?;
        let (_, view) = node.watch_key("t", "k", None).await?;
        assert_eq!(view["b"], (pin.0, None, None));
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }
}
