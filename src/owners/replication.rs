use super::{
    Inner, Node,
    connections::{self, TrackedLink},
    current,
    observations::{Change, MAX},
    subscriptions::{OwnerLink, Subscriptions, list_peer, unlist_peer},
    trace,
};
use crate::wire::Op;
use anyhow::{Context, Result, ensure};
use iroh::{
    EndpointId,
    endpoint::{Connection, RecvStream, SendStream},
    protocol::{AcceptError, ProtocolHandler},
};
use std::{
    net::SocketAddr,
    sync::{Arc, Weak, atomic::Ordering},
    time::Duration,
};

const MAX_BACKOFF: Duration = Duration::from_secs(30);

#[derive(PartialEq)]
enum Dial {
    Offline,
    Recover(u64),
    Wait,
}

// Iroh can report no path at all for a connection it accepted while the
// dialler was changing path. Streams still flow, but there is no RTT to
// read, so the accepting side dials back once per such link.
fn missing_incoming_paths(conn: &Connection, id: EndpointId) -> bool {
    conn.remote_id() == id
        && conn.side().is_server()
        && conn.close_reason().is_none()
        && conn.paths().is_empty()
}

fn dial_state(live: &Subscriptions, name: &str, id: EndpointId) -> Dial {
    let Some(links) = live.get(name) else {
        return Dial::Offline;
    };
    let Some((&subscription, _)) = links.first_key_value() else {
        return Dial::Offline;
    };
    if links
        .values()
        .all(|link| missing_incoming_paths(&link.conn, id))
    {
        Dial::Recover(subscription)
    } else {
        Dial::Wait
    }
}

fn claim_dial(live: &Subscriptions, name: &str, id: EndpointId) -> Dial {
    match dial_state(live, name, id) {
        Dial::Recover(key)
            if live[name][&key]
                .recovery_attempted
                .swap(true, Ordering::Relaxed) =>
        {
            Dial::Wait
        }
        dial => dial,
    }
}

pub(super) fn follow_peer(
    node: &Node,
    name: String,
    id: EndpointId,
    addr: SocketAddr,
) -> tokio::task::AbortHandle {
    // Both ends dial, so a restarted peer is reached at once. The lower ID
    // goes first and the other holds back briefly, which avoids most
    // duplicate links. Measured in lab/README.md, "Who should reconnect?".
    let backup = id < node.0.ep.id();
    let mut live = node.0.live.subscribe();
    let weak = Arc::downgrade(&node.0);
    let entry = (id, addr);
    tokio::spawn(async move {
        if backup {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let first = Duration::from_millis(if backup { 600 } else { 300 });
        let mut delay = first;
        loop {
            let dial = loop {
                let state = claim_dial(&live.borrow_and_update(), &name, id);
                if state != Dial::Wait {
                    break state;
                }
                delay = first;
                if live.changed().await.is_err() {
                    return;
                }
            };
            let Ok(attempt) = current(&weak).map(|n| n.dial(id, addr)) else {
                return;
            };
            let result = match attempt.await {
                Ok(conn) => {
                    delay = first;
                    subscribe(&weak, &name, entry, conn, dial).await
                }
                Err(err) => {
                    delay = (delay * 2).min(MAX_BACKOFF);
                    Err(err)
                }
            };
            if let Err(err) = result {
                trace(
                    format_args!("lost observation stream from {name} ({addr})"),
                    &err,
                );
            }
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = live.wait_for(|p| p.contains_key(&name)) => {}
            }
        }
    })
    .abort_handle()
}

#[derive(Debug)]
struct Handler(Weak<Inner>);

impl ProtocolHandler for Handler {
    async fn accept(&self, conn: Connection) -> Result<(), AcceptError> {
        match connections::admit_accepted(&self.0, &conn) {
            Ok(guard) => serve(self.0.clone(), conn, guard).await,
            Err(err) => {
                trace(format_args!("link from {} refused", conn.remote_id()), &err);
                conn.close(0u8.into(), b"not a member");
            }
        }
        Ok(())
    }
}

impl Node {
    pub fn protocol(&self) -> impl ProtocolHandler + use<> {
        Handler(Arc::downgrade(&self.0))
    }
}

/// Answer the streams the peer opens. Either end of an owner link can open
/// them, such as a directory push from the machine that accepted our dial.
/// The link stays tracked for as long as `guard` is held here.
async fn serve(weak: Weak<Inner>, conn: Connection, guard: Option<TrackedLink>) {
    let peer = conn.remote_id();
    let pinned = guard.is_some();
    let Ok(directory) = current(&weak).map(|n| n.directory.clone()) else {
        return;
    };
    while let Ok((tx, mut rx)) = conn.accept_bi().await {
        let (weak, link, directory) = (weak.clone(), conn.clone(), directory.clone());
        tokio::spawn(async move {
            let served = async {
                match (Op::read(&mut rx).await?, directory) {
                    (Op::Subscribe, _) if pinned => sync(&weak, link, tx, rx).await,
                    (op, Some(directory)) => directory.handle(op, peer, tx, rx).await,
                    (_, None) => Ok(()),
                }
            };
            if let Err(err) = served.await {
                trace(format_args!("stream from {peer} ended"), &err);
            }
        });
    }
}

/// One stream carries both directions: each end says how far it has read
/// the other, then sends what is newer and receives the same.
async fn sync(
    weak: &Weak<Inner>,
    link: Connection,
    mut tx: SendStream,
    mut rx: RecvStream,
) -> Result<()> {
    let id = link.remote_id();
    let (subscription, name, after, directory) = {
        let n = current(weak)?;
        let subscription = n.next_subscription.fetch_add(1, Ordering::Relaxed);
        let name = n
            .members
            .borrow()
            .iter()
            .find(|(_, (key, _))| *key == id)
            .context("not admitted")?
            .0
            .clone();
        // Follow before either end signals readiness. An edit during setup
        // must reach this link even before it appears in the live peer list.
        // Only a subscribing peer is followed: it is a node that answers our
        // streams, where a machine key visiting through a `Session` is not.
        let directory = n.directory.clone().map(|d| d.follow(link.clone()));
        let after = n.store.lock().unwrap().cursor(&name, id)?;
        (subscription, name, after, directory)
    };
    tx.write_all(&after.to_be_bytes()).await?;
    let mut buf = [0; 8];
    rx.read_exact(&mut buf).await?;
    let directory = async {
        match directory {
            Some(following) => following.await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        r = directory => r,
        r = send(weak, tx, u64::from_be_bytes(buf)) => r,
        r = receive(weak, rx, &name, subscription, &link, after) => r,
    }
}

struct LiveEntry<'a> {
    weak: &'a Weak<Inner>,
    name: &'a str,
    id: u64,
}

impl Drop for LiveEntry<'_> {
    fn drop(&mut self) {
        if let Some(n) = self.weak.upgrade() {
            n.edit_live(self.name, |live| unlist_peer(live, self.name, self.id));
        }
    }
}

async fn send(weak: &Weak<Inner>, mut tx: SendStream, mut seq: u64) -> Result<()> {
    let mut updates = current(weak)?.local.subscribe();
    {
        let n = current(weak)?;
        ensure!(
            seq <= n.store.lock().unwrap().cursor(&n.name, n.ep.id())?,
            "owner journal behind peer"
        );
    }
    loop {
        updates.borrow_and_update();
        let row = {
            let n = current(weak)?;
            n.store.lock().unwrap().next(&n.name, n.ep.id(), seq)?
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

async fn subscribe(
    weak: &Weak<Inner>,
    name: &str,
    entry: (EndpointId, SocketAddr),
    conn: Connection,
    dial: Dial,
) -> Result<()> {
    let id = entry.0;
    {
        let n = current(weak)?;
        if dial_state(&n.live.borrow(), name, id) != dial {
            return Ok(());
        }
    }
    let guard = connections::admit_dialled(weak, &conn, name, entry)?;
    let incoming = serve(weak.clone(), conn.clone(), Some(guard));
    tokio::select! {
        _ = incoming => Ok(()),
        result = async {
            let (tx, rx) = Op::Subscribe.open(&conn).await?;
            sync(weak, conn.clone(), tx, rx).await
        } => result,
    }
}

async fn receive(
    weak: &Weak<Inner>,
    mut rx: RecvStream,
    name: &str,
    subscription: u64,
    link: &Connection,
    mut seq: u64,
) -> Result<()> {
    let _entry = LiveEntry {
        weak,
        name,
        id: subscription,
    };
    loop {
        let mut size = [0; 4];
        rx.read_exact(&mut size).await?;
        let size = u32::from_be_bytes(size) as usize;
        if size == 0 {
            let n = current(weak)?;
            n.pinned(link, name, || {
                n.edit_live(name, |live| {
                    let link = OwnerLink {
                        conn: link.clone(),
                        recovery_attempted: false.into(),
                    };
                    list_peer(live, name, subscription, link)
                })
            })?;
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
        apply(&*current(weak)?, link, &c)?;
        seq = c.version;
    }
}

/// Store one frame from `link`, unless it no longer speaks for that owner.
fn apply(n: &Inner, link: &Connection, change: &Change) -> Result<()> {
    n.pinned(link, &change.owner, || n.observe(link.remote_id(), change))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ALPN, owners::Peers};
    use iroh::{Endpoint, EndpointAddr, SecretKey, endpoint::presets};

    // A frame can already be in hand when its pin is withdrawn. Only this
    // check stands between it and the store, and no stream can time that.
    #[tokio::test]
    async fn a_withdrawn_link_stays_rejected_when_the_same_pin_returns() -> Result<()> {
        let endpoint = || {
            Endpoint::builder(presets::Minimal)
                .clear_ip_transports()
                .bind_addr("127.0.0.1:0")
                .unwrap()
                .alpns(vec![ALPN.into()])
                .bind()
        };
        let (a, b) = (endpoint().await?, endpoint().await?);
        let dir = std::env::temp_dir().join(format!("pinned-{}", a.id()));
        let node = Node::attach(&dir, "a", a.clone())?;
        let peers = Peers::from([("b".into(), (b.id(), "127.0.0.1:1".parse()?))]);
        node.set_peers(peers.clone())?;
        let target = EndpointAddr::new(a.id()).with_ip_addr(a.bound_sockets()[0]);
        let (_dialled, accepted) = tokio::try_join!(
            async { Ok::<_, anyhow::Error>(b.connect(target, ALPN).await?) },
            async { Ok(a.accept().await.context("closed")?.await?) },
        )?;
        let weak = Arc::downgrade(&node.0);
        let _guard = connections::admit_accepted(&weak, &accepted)?.context("untracked")?;
        let frame = |owner: &str, version| Change {
            owner: owner.into(),
            topic: "t".into(),
            key: "k".into(),
            version,
            value: "v".into(),
            deleted: false,
        };
        let apply = |change: &Change| apply(&node.0, &accepted, change);
        apply(&frame("b", 1))?;
        assert_eq!(node.get("b", "t", "k")?, Some(frame("b", 1)));
        let stranger = SecretKey::generate().public().to_string();
        assert!(apply(&frame(&stranger, 1)).is_err());
        node.set_peers(Peers::new())?;
        assert!(apply(&frame("b", 2)).is_err());
        node.set_peers(peers)?;
        assert!(apply(&frame("b", 2)).is_err());
        assert_eq!(node.get("b", "t", "k")?, None);
        drop(node);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }
}
