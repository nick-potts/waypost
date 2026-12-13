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
use rusqlite::{Connection as Db, OptionalExtension, Row};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    path::Path,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::sync::watch;

type Peers = BTreeMap<String, (EndpointId, SocketAddr)>;
const MAX: usize = 4 << 20;
const MAX_BACKOFF: Duration = Duration::from_secs(30);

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

/// Entries newer than a cursor. Pass `cursor` and `members` back to wait
/// for the next batch. Drop entries whose owner left `members`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Changes {
    pub cursor: u64,
    pub members: Vec<String>,
    pub changes: Vec<Change>,
}

struct Store {
    db: Db,
    // Local arrival order across all owners, so a watcher needs one cursor.
    arrived: u64,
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
        serve(self.0.clone(), conn).await;
        Ok(())
    }
}

// Either end of an owner link can open streams on it, such as a directory
// push from the machine that accepted our dial.
async fn serve(weak: Weak<Inner>, conn: Connection) {
    let peer = conn.remote_id();
    while let Ok((tx, mut rx)) = conn.accept_bi().await {
        let weak = weak.clone();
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
        let node = Self(Arc::new(Inner {
            name: name.into(),
            server: server.clone(),
            ep: ep.clone(),
            store: Mutex::new(Store { db, arrived }),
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
        for (name, (id, addr)) in added {
            self.follow(name, id, addr);
        }
        Ok(())
    }
    fn follow(&self, name: String, id: EndpointId, addr: SocketAddr) {
        let backup = id < self.0.ep.id();
        let mut live = self.0.live.subscribe();
        let mut roster = self.0.members.subscribe();
        let weak = Arc::downgrade(&self.0);
        let ep = self.0.ep.clone();
        let entry = (id, addr);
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
            tokio::select! {
                _ = roster.wait_for(|m| m.get(&name) != Some(&entry)) => {}
                _ = follow => {}
            }
        });
    }
    /// Open an authenticated application stream on a live machine link.
    pub async fn dial_peer(&self, name: &str, app: tokio::net::UnixStream) -> Result<()> {
        let server = self
            .0
            .server
            .as_ref()
            .context("application manages members")?;
        let conn = self
            .0
            .live
            .borrow()
            .get(name)
            .cloned()
            .context("peer is offline")?;
        let (mut tx, rx) = conn.open_bi().await?;
        tx.write_all(&[5]).await?;
        server
            .peer(conn.remote_id(), tx, rx, Some((name, app)))
            .await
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
        let first = cursor(&store.db, id)? + 1;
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
        let mut updates = self.0.updates.subscribe();
        loop {
            updates.borrow_and_update();
            {
                let mut owners: BTreeMap<String, String> = self
                    .0
                    .members
                    .borrow()
                    .iter()
                    .map(|(name, (id, _))| (id.to_string(), name.clone()))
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
// The transport sends one owner's entries in version order, so the
// recipient needs one cursor per owner.
fn after(db: &Db, id: EndpointId, owner: &str, after: u64) -> Result<Option<Change>> {
    let mut q = db.prepare_cached(
        "SELECT topic,key,seq,value FROM entries WHERE owner=?1 AND seq>?2 ORDER BY seq LIMIT 1",
    )?;
    Ok(
        q.query_row((id.to_string(), i64::try_from(after)?), |r| row(r, owner))
            .optional()?,
    )
}
fn cursor(db: &Db, id: EndpointId) -> Result<u64> {
    Ok(db.query_row(
        "SELECT coalesce(max(seq),0) FROM entries WHERE owner=?",
        [id.to_string()],
        |r| Ok(r.get::<_, i64>(0)? as u64),
    )?)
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
    // Subscribe before either end signals readiness. An edit during setup
    // must reach this link even before it appears in the live peer list.
    let directory = Server::follow_directory(current(weak)?.server.clone(), &link);
    let after = cursor(&current(weak)?.store.lock().unwrap().db, id)?;
    tx.write_all(&after.to_be_bytes()).await?;
    let mut buf = [0; 8];
    rx.read_exact(&mut buf).await?;
    let result = tokio::select! {
        _ = roster.wait_for(|m| m.get(&name).is_none_or(|e| e.0 != id)) => {
            link.close(0u8.into(), b"removed");
            Ok(())
        }
        r = directory => r,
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
async fn send(weak: &Weak<Inner>, mut tx: SendStream, mut seq: u64) -> Result<()> {
    let mut updates = current(weak)?.local.subscribe();
    loop {
        updates.borrow_and_update();
        let row = {
            let n = current(weak)?;
            after(&n.store.lock().unwrap().db, n.ep.id(), &n.name, seq)?
        };
        if let Some(c) = row {
            let bytes = serde_json::to_vec(&c)?;
            tx.write_all(&(bytes.len() as u32).to_be_bytes()).await?;
            tx.write_all(&bytes).await?;
            seq = c.version;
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
    tokio::spawn(serve(weak.clone(), conn.clone()));
    let (mut tx, rx) = conn.open_bi().await?;
    tx.write_all(&[3]).await?;
    sync(weak, id, conn, tx, rx).await
}
async fn receive(
    weak: &Weak<Inner>,
    mut rx: RecvStream,
    name: &str,
    id: EndpointId,
    link: &Connection,
    mut seq: u64,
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
            c.owner == name && c.version > seq,
            "unexpected owner or replay"
        );
        let n = current(weak)?;
        ensure!(
            n.members.borrow().get(name).is_some_and(|m| m.0 == id),
            "removed"
        );
        {
            let mut store = n.store.lock().unwrap();
            let arrived = store.arrived + 1;
            if save(&store.db, id, &c, arrived)? {
                store.arrived = arrived;
            }
        }
        seq = c.version;
        n.updates.send_replace(());
    }
}
