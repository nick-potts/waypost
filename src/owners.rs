use crate::{
    ALPN,
    direct::{self, Server},
};
use anyhow::{Context, Result, ensure};
use iroh::{
    Endpoint, EndpointId, SecretKey,
    endpoint::{ConnectOptions, Connection, RecvStream, SendStream},
    protocol::{AcceptError, ProtocolHandler, Router},
};
use rusqlite::{Connection as Db, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    path::Path,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::sync::{oneshot, watch};

type Peers = BTreeMap<String, (EndpointId, SocketAddr)>;
const MAX: usize = 4 << 20;
const MAX_BACKOFF: Duration = Duration::from_secs(5);
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Change {
    pub owner: String,
    pub name: String,
    pub version: u64,
    pub value: String,
}
struct Inner {
    name: String,
    server: Option<Arc<Server>>,
    ep: Endpoint,
    db: Mutex<Db>,
    members: watch::Sender<Peers>,
    followers: Mutex<BTreeMap<String, oneshot::Sender<()>>>,
    live: watch::Sender<BTreeMap<String, Connection>>,
    updates: watch::Sender<()>,
    local: watch::Sender<()>,
}
#[derive(Clone)]
pub struct Node(Arc<Inner>);

#[derive(Debug)]
struct Handler(Weak<Inner>);

impl ProtocolHandler for Handler {
    async fn accept(&self, conn: Connection) -> Result<(), AcceptError> {
        let peer = conn.remote_id();
        // Only a standalone member accepts invitations and visits.
        if !self.0.upgrade().is_some_and(|inner| {
            inner.server.is_some() || inner.members.borrow().values().any(|(id, _)| *id == peer)
        }) {
            conn.close(0u8.into(), b"not a member");
            return Ok(());
        }
        while let Ok((tx, mut rx)) = conn.accept_bi().await {
            let weak = self.0.clone();
            let link = conn.clone();
            tokio::spawn(async move {
                let mut op = [0];
                if rx.read_exact(&mut op).await.is_err() {
                    return;
                }
                if op == [3] {
                    let _ = sync(&weak, peer, link, tx, rx).await;
                } else if let Some(server) = weak.upgrade().and_then(|n| n.server.clone()) {
                    let _ = server.handle(op, peer, tx, rx).await;
                }
            });
        }
        Ok(())
    }
}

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
        let node = Self::new(dir, name, ep.clone(), server)?;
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
        Self::new(dir, name, ep, None)
    }

    pub fn protocol(&self) -> impl ProtocolHandler + use<> {
        Handler(Arc::downgrade(&self.0))
    }

    fn new(dir: &Path, name: &str, ep: Endpoint, server: Option<Arc<Server>>) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        let db = Db::open(dir.join("owners.db"))?;
        db.execute_batch("PRAGMA journal_mode=WAL;CREATE TABLE IF NOT EXISTS latest(owner TEXT, topic TEXT, seq INTEGER, value TEXT, PRIMARY KEY(owner,topic)); CREATE INDEX IF NOT EXISTS cursor ON latest(owner,seq)")?;
        let node = Self(Arc::new(Inner {
            name: name.into(),
            server: server.clone(),
            ep: ep.clone(),
            db: Mutex::new(db),
            members: watch::channel(Peers::new()).0,
            followers: Mutex::default(),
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
                    if let Some(inner) = weak.upgrade() {
                        let _ = Node(inner).set_peers(peers);
                    }
                })
                .await
            });
        }
        Ok(node)
    }
    pub fn name(&self) -> &str {
        &self.0.name
    }
    pub fn set_peers(&self, mut peers: Peers) -> Result<()> {
        peers.remove(self.name());
        let mut ids = BTreeSet::from([self.0.ep.id()]);
        ensure!(
            peers.values().all(|(id, _)| ids.insert(*id)),
            "duplicate endpoint"
        );
        let mut followers = self.0.followers.lock().unwrap();
        let mut added = Vec::new();
        let changed = self.0.members.send_if_modified(|current| {
            if *current == peers {
                return false;
            }
            followers.retain(|name, _| current.get(name) == peers.get(name));
            self.0.live.send_if_modified(|live| {
                let before = live.len();
                live.retain(|name, conn| {
                    if current.get(name) == peers.get(name) {
                        return true;
                    }
                    conn.close(0u8.into(), b"membership changed");
                    false
                });
                live.len() != before
            });
            for (name, &entry) in &peers {
                if current.get(name) != Some(&entry) {
                    added.push((name.clone(), entry));
                }
            }
            *current = peers;
            true
        });
        if changed {
            self.0.updates.send_replace(());
        }
        for (name, (id, addr)) in added {
            let (stop, stopped) = oneshot::channel();
            followers.insert(name.clone(), stop);
            let backup = id < self.0.ep.id();
            let mut live = self.0.live.subscribe();
            let weak = Arc::downgrade(&self.0);
            let ep = self.0.ep.clone();
            tokio::spawn(async move {
                let follow = async {
                    if backup {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    let first = Duration::from_millis(if backup { 600 } else { 300 });
                    let mut delay = first;
                    loop {
                        while live.borrow_and_update().contains_key(&name) {
                            // The peer reached us, so it is up again.
                            delay = first;
                            if live.changed().await.is_err() {
                                return;
                            }
                        }
                        let result = match dial(&weak, &ep, id, addr).await {
                            Ok(conn) => {
                                delay = first;
                                follow_owner(&weak, id, conn).await
                            }
                            // An offline machine costs one dial per backoff period.
                            Err(err) => {
                                delay = (delay * 2).min(MAX_BACKOFF);
                                Err(err)
                            }
                        };
                        if let Err(err) = result
                            && std::env::var_os("WAYPOST_DEBUG").is_some()
                        {
                            eprintln!("lost observation stream from {name} ({addr}): {err:#}");
                        }
                        // Wake early if the peer dials in while we wait.
                        tokio::select! {
                            _ = tokio::time::sleep(delay) => {}
                            _ = live.wait_for(|p| p.contains_key(&name)) => {}
                        }
                    }
                };
                tokio::select! { _ = stopped => {}, _ = follow => {} }
            });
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
    pub async fn peers(&self, previous: Option<Vec<String>>) -> Vec<String> {
        let mut rx = self.0.live.subscribe();
        loop {
            let names = rx.borrow_and_update().keys().cloned().collect();
            if previous.as_ref() != Some(&names) {
                return names;
            }
            rx.changed().await.unwrap();
        }
    }
    /// Iroh's current selected path estimate. No extra probes or sample history.
    pub fn rtts(&self) -> BTreeMap<String, Duration> {
        self.0
            .live
            .borrow()
            .iter()
            .filter_map(|(name, conn)| {
                let rtt = conn.paths().iter().find(|p| p.is_selected())?.rtt();
                Some((name.clone(), rtt))
            })
            .collect()
    }
    pub fn publish(&self, name: &str, value: &str) -> Result<Change> {
        let db = self.0.db.lock().unwrap();
        let key = self.0.ep.id();
        // Republishing the same value sends nothing to the other machines.
        if let Some(c) = read(&db, key, self.name(), Some(name), 0)?
            && c.value == value
        {
            return Ok(c);
        }
        let c = Change {
            owner: self.name().into(),
            name: name.into(),
            version: cursor(&db, key)? + 1,
            value: value.into(),
        };
        ensure!(serde_json::to_vec(&c)?.len() <= MAX, "oversize");
        save(&db, key, &c)?;
        self.0.updates.send_replace(());
        self.0.local.send_replace(());
        Ok(c)
    }
    pub fn snapshot(&self, owner: &str, name: &str) -> Result<Option<Change>> {
        let key = if owner == self.name() {
            self.0.ep.id()
        } else {
            self.0
                .members
                .borrow()
                .get(owner)
                .context("not a member")?
                .0
        };
        read(&self.0.db.lock().unwrap(), key, owner, Some(name), 0)
    }
    /// One local read for all changed owners. Subscribe before checking
    /// snapshots so writes during a read wake the next iteration.
    /// Pass None to read immediately, even when there are no other members.
    pub async fn changes<'a>(
        &self,
        topic: &str,
        known: impl Into<Option<&'a BTreeMap<String, u64>>>,
    ) -> Result<(Vec<String>, Vec<Change>)> {
        let known = known.into();
        let mut updates = self.0.updates.subscribe();
        loop {
            {
                let peers = self.0.members.borrow();
                let db = self.0.db.lock().unwrap();
                let mut rows = Vec::new();
                for (owner, (id, _)) in peers.iter() {
                    let after = known.and_then(|m| m.get(owner)).copied().unwrap_or(0);
                    if let Some(change) = read(&db, *id, owner, Some(topic), after)? {
                        rows.push(change)
                    }
                }
                if !rows.is_empty() || known.is_none_or(|m| !m.keys().eq(peers.keys())) {
                    return Ok((peers.keys().cloned().collect(), rows));
                }
            }
            updates.changed().await?;
        }
    }

    pub async fn next(&self, owner: &str, name: &str, after: u64) -> Result<Change> {
        let mut rx = self.0.updates.subscribe();
        loop {
            if let Some(c) = self.snapshot(owner, name)?
                && c.version > after
            {
                return Ok(c);
            }
            rx.changed().await?;
        }
    }
}
// A subscriber asks for one topic. The transport takes the next changed
// topic in sequence order so the recipient needs just one cursor per owner.
fn read(
    db: &Db,
    id: EndpointId,
    owner: &str,
    topic: Option<&str>,
    after: u64,
) -> Result<Option<Change>> {
    let mut query = db.prepare_cached(
        "SELECT topic,seq,value FROM latest
         WHERE owner=?1 AND seq>?2 AND (?3 IS NULL OR topic=?3)
         ORDER BY seq LIMIT 1",
    )?;
    Ok(query
        .query_row((id.to_string(), i64::try_from(after)?, topic), |r| {
            Ok(Change {
                owner: owner.to_owned(),
                name: r.get(0)?,
                version: r.get::<_, i64>(1)? as u64,
                value: r.get(2)?,
            })
        })
        .optional()?)
}
fn cursor(db: &Db, id: EndpointId) -> Result<u64> {
    Ok(db
        .prepare_cached("SELECT coalesce(max(seq),0) FROM latest WHERE owner=?")?
        .query_row([id.to_string()], |r| Ok(r.get::<_, i64>(0)? as u64))?)
}
fn save(db: &Db, id: EndpointId, c: &Change) -> Result<()> {
    db.prepare_cached(
        "INSERT INTO latest VALUES(?,?,?,?) ON CONFLICT(owner,topic) DO UPDATE SET seq=excluded.seq,value=excluded.value WHERE latest.seq<excluded.seq",
    )?.execute(
        (id.to_string(), &c.name, i64::try_from(c.version)?, &c.value),
    )?;
    Ok(())
}
fn current(weak: &Weak<Inner>) -> Result<Arc<Inner>> {
    weak.upgrade().context("closed")
}
async fn sync(
    weak: &Weak<Inner>,
    id: EndpointId,
    link: Connection,
    mut tx: SendStream,
    mut rx: RecvStream,
) -> Result<()> {
    let mut roster = current(weak)?.members.subscribe();
    let name = roster
        .borrow()
        .iter()
        .find(|(_, (key, _))| *key == id)
        .context("not admitted")?
        .0
        .clone();
    let server = current(weak)?.server.clone();
    let directory = server.as_ref().map(|s| s.follow(&link));
    let after = cursor(&current(weak)?.db.lock().unwrap(), id)?;
    tx.write_all(&after.to_be_bytes()).await?;
    let mut buf = [0; 8];
    rx.read_exact(&mut buf).await?;
    let result = tokio::select! {
        _ = roster.wait_for(|m| m.get(&name).is_none_or(|e| e.0 != id)) => Ok(()),
        _ = async { directory.unwrap().await }, if directory.is_some() => Ok(()),
        r = send(weak, tx, u64::from_be_bytes(buf)) => r,
        r = receive(weak, rx, &name, id, &link, after) => r,
    };
    if let Some(n) = weak.upgrade() {
        n.live.send_if_modified(|p| {
            p.get(&name)
                .is_some_and(|c| c.stable_id() == link.stable_id())
                && p.remove(&name).is_some()
        });
    }
    result
}
async fn send(weak: &Weak<Inner>, mut tx: SendStream, mut after: u64) -> Result<()> {
    let mut updates = current(weak)?.local.subscribe();
    loop {
        let row = {
            let n = current(weak)?;
            read(&n.db.lock().unwrap(), n.ep.id(), &n.name, None, after)?
        };
        if let Some(c) = row {
            let bytes = serde_json::to_vec(&c)?;
            tx.write_all(&(bytes.len() as u32).to_be_bytes()).await?;
            tx.write_all(&bytes).await?;
            after = c.version;
        } else {
            tx.write_all(&[0; 4]).await?;
            tokio::select! {r=updates.changed()=>r?,_=tx.stopped()=>return Ok(())}
        }
    }
}
async fn dial(
    weak: &Weak<Inner>,
    ep: &Endpoint,
    id: EndpointId,
    addr: SocketAddr,
) -> Result<Connection> {
    // Negotiate the owner link timeout without changing an attached
    // endpoint's idle policy for application protocols.
    let opts = ConnectOptions::new().with_transport_config(direct::transport()?);
    let relay = current(weak)?.server.as_ref().and_then(|s| s.relay());
    let conn = tokio::time::timeout(Duration::from_secs(2), async {
        let dial = ep
            .connect_with_opts(direct::target(id, addr, relay), ALPN, opts)
            .await?;
        Ok::<_, anyhow::Error>(dial.await?)
    })
    .await
    .context("owner dial timed out")??;
    Ok(conn)
}
async fn follow_owner(weak: &Weak<Inner>, id: EndpointId, conn: Connection) -> Result<()> {
    // The peer can finish its subscription while this dial is in flight.
    if current(weak)?
        .live
        .borrow()
        .values()
        .any(|c| c.remote_id() == id)
    {
        return Ok(());
    }
    let server = current(weak)?.server.clone();
    if let Some(server) = &server {
        server.offer(&conn).await?;
    }
    let (mut tx, rx) = conn.open_bi().await?;
    tx.write_all(&[3]).await?;
    let handler = Handler(weak.clone());
    let owner = sync(weak, id, conn.clone(), tx, rx);
    tokio::pin!(owner);
    // Let sync clear the live peer even if the accept loop sees the close first.
    tokio::select! {
        r = &mut owner => r,
        _ = handler.accept(conn), if server.is_some() => owner.await,
    }
}
async fn receive(
    weak: &Weak<Inner>,
    mut rx: RecvStream,
    name: &str,
    id: EndpointId,
    link: &Connection,
    mut after: u64,
) -> Result<()> {
    loop {
        let mut size = [0; 4];
        rx.read_exact(&mut size).await?;
        let size = u32::from_be_bytes(size) as usize;
        if size == 0 {
            let n = current(weak)?;
            let roster = n.members.borrow();
            ensure!(roster.get(name).is_some_and(|m| m.0 == id), "removed");
            n.live.send_if_modified(|p| {
                p.insert(name.into(), link.clone())
                    .is_none_or(|old| old.stable_id() != link.stable_id())
            });
            continue;
        }
        ensure!(size <= MAX, "oversize");
        let mut bytes = vec![0; size];
        rx.read_exact(&mut bytes).await?;
        let c: Change = serde_json::from_slice(&bytes)?;
        ensure!(
            c.owner == name && c.version > after,
            "unexpected owner or replay"
        );
        let n = current(weak)?;
        ensure!(
            n.members.borrow().get(name).is_some_and(|m| m.0 == id),
            "removed"
        );
        save(&n.db.lock().unwrap(), id, &c)?;
        after = c.version;
        n.updates.send_replace(());
    }
}
