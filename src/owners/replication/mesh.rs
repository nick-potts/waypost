use crate::direct::Server;
use crate::owners::{Change, Inner, MAX, Node, connections, current};
use anyhow::{Context, Result, ensure};
use iroh::{
    EndpointId,
    endpoint::{Connection, RecvStream, SendStream},
};
use std::{
    net::SocketAddr,
    sync::{Arc, Weak, atomic::Ordering},
    time::Duration,
};

pub(in crate::owners) const SUBSCRIBE: u8 = 3;
const MAX_BACKOFF: Duration = Duration::from_secs(30);

#[derive(PartialEq)]
enum Dial {
    Offline,
    Recover(u64),
    Wait,
}

fn missing_incoming_paths(conn: &Connection, id: EndpointId) -> bool {
    conn.remote_id() == id
        && conn.side().is_server()
        && conn.close_reason().is_none()
        && conn.paths().is_empty()
}

fn dial_state(live: &connections::Subscriptions, name: &str, id: EndpointId) -> Dial {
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

fn claim_dial(live: &connections::Subscriptions, name: &str, id: EndpointId) -> Dial {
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

pub(in crate::owners) fn follow_peer(
    node: &Node,
    name: String,
    id: EndpointId,
    addr: SocketAddr,
) -> tokio::task::AbortHandle {
    let backup = id < node.0.ep.id();
    let mut live = node.0.live.subscribe();
    let weak = Arc::downgrade(&node.0);
    let ep = node.0.ep.clone();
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
            let result = match connections::dial(&weak, &ep, id, addr).await {
                Ok(conn) => {
                    delay = first;
                    subscribe(&weak, &name, entry, conn, dial).await
                }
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
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = live.wait_for(|p| p.contains_key(&name)) => {}
            }
        }
    })
    .abort_handle()
}

pub(in crate::owners) async fn sync(
    weak: &Weak<Inner>,
    id: EndpointId,
    link: Connection,
    mut tx: SendStream,
    mut rx: RecvStream,
) -> Result<()> {
    let subscription = current(weak)?
        .next_subscription
        .fetch_add(1, Ordering::Relaxed);
    let name = current(weak)?
        .members
        .borrow()
        .iter()
        .find(|(_, (key, _))| *key == id)
        .context("not admitted")?
        .0
        .clone();
    // Subscribe before either end signals readiness. An edit during setup
    // must reach this link even before it appears in the live peer list.
    let directory = Server::follow_directory(current(weak)?.server.clone(), &link);
    let after = {
        let n = current(weak)?;
        n.store.lock().unwrap().cursor(&n.owner_key(&name, id))?
    };
    tx.write_all(&after.to_be_bytes()).await?;
    let mut buf = [0; 8];
    rx.read_exact(&mut buf).await?;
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
            n.edit_live(self.name, |live| {
                connections::unlist_peer(live, self.name, self.id)
            });
        }
    }
}

async fn send(weak: &Weak<Inner>, mut tx: SendStream, mut seq: u64) -> Result<()> {
    let mut updates = current(weak)?.local.subscribe();
    {
        let n = current(weak)?;
        ensure!(
            seq <= n.store.lock().unwrap().cursor(&n.ep.id().to_string())?,
            "owner journal behind peer"
        );
    }
    loop {
        updates.borrow_and_update();
        let row = {
            let n = current(weak)?;
            n.store.lock().unwrap().after(n.ep.id(), &n.name, seq)?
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
    let guard = connections::admit_link(weak, &conn, Some((name, entry)))?.context("removed")?;
    let incoming = connections::serve(weak.clone(), conn.clone(), Some(guard));
    tokio::select! {
        _ = incoming => Ok(()),
        result = async {
            let (mut tx, rx) = conn.open_bi().await?;
            tx.write_all(&[SUBSCRIBE]).await?;
            sync(weak, id, conn, tx, rx).await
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
    let id = link.remote_id();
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
            let roster = n.members.borrow();
            ensure!(
                n.tracks(link) && roster.get(name).is_some_and(|m| m.0 == id),
                "removed"
            );
            n.edit_live(name, |live| {
                connections::list_peer(
                    live,
                    name,
                    subscription,
                    connections::OwnerLink {
                        conn: link.clone(),
                        recovery_attempted: false.into(),
                    },
                )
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
        current(weak)?.apply_remote(link, &c)?;
        seq = c.version;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ALPN;
    use iroh::{Endpoint, EndpointAddr, endpoint::presets, protocol::Router};

    async fn stream(conn: &Connection) -> Result<(SendStream, RecvStream)> {
        let (mut tx, mut rx) = conn.open_bi().await?;
        tx.write_all(&[SUBSCRIBE]).await?;
        tx.write_all(&[0; 12]).await?;
        rx.read_exact(&mut [0; 12]).await?;
        Ok((tx, rx))
    }

    #[tokio::test]
    async fn withdrawal_closes_both_directions_before_cursor_reply() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(10), async {
            let endpoint = || {
                Endpoint::builder(presets::Minimal)
                    .clear_ip_transports()
                    .bind_addr("127.0.0.1:0")
                    .unwrap()
                    .alpns(vec![ALPN.into()])
            };
            let a = endpoint().bind().await?;
            let b = endpoint().bind().await?;
            let dir = std::env::temp_dir().join(format!("withdraw-{}", a.id()));
            let node = Node::attach(&dir, "a", a.clone())?;
            let router = Router::builder(a.clone())
                .accept(ALPN, node.protocol())
                .spawn();
            node.set_peers(crate::owners::Peers::from([(
                "b".into(),
                (b.id(), b.bound_sockets()[0]),
            )]))?;
            let outgoing = b.accept().await.unwrap().await?;
            let (_reply, mut request) = outgoing.accept_bi().await?;
            let mut hello = [0; 9];
            request.read_exact(&mut hello).await?;
            assert_eq!(hello[0], SUBSCRIBE);
            let target = EndpointAddr::new(a.id()).with_ip_addr(a.bound_sockets()[0]);
            let incoming = b.connect(target, ALPN).await?;
            let (mut tx, mut rx) = incoming.open_bi().await?;
            tx.write_all(&[SUBSCRIBE]).await?;
            rx.read_exact(&mut [0; 8]).await?;
            assert!(node.peers(None).await.is_empty());
            node.set_peers(Default::default())?;
            tokio::time::timeout(Duration::from_secs(2), async {
                tokio::join!(incoming.closed(), outgoing.closed());
            })
            .await
            .context("withdrawal left a silent owner link open")?;
            router.shutdown().await?;
            std::fs::remove_dir_all(dir)?;
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn late_batch_then_fin_keeps_the_other_subscription() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(10), async {
            let a = Endpoint::builder(presets::Minimal)
                .clear_ip_transports()
                .bind_addr("127.0.0.1:0".parse::<SocketAddr>()?)?
                .bind()
                .await?;
            let b = Endpoint::builder(presets::Minimal)
                .clear_ip_transports()
                .bind_addr("127.0.0.1:0")?
                .bind()
                .await?;
            let dir = std::env::temp_dir().join(format!("overlap-{}", a.id()));
            let node = Node::attach_key(&dir, "a", a.clone(), "probe", "k")?;
            let router = Router::builder(a.clone())
                .accept(ALPN, node.protocol())
                .spawn();
            let peers =
                crate::owners::Peers::from([("b".into(), (b.id(), "127.0.0.1:1".parse()?))]);
            node.set_peers(peers.clone())?;
            let target = EndpointAddr::new(a.id()).with_ip_addr(a.bound_sockets()[0]);
            let old = b.connect(target.clone(), ALPN).await?;
            let (mut tx, mut rx) = stream(&old).await?;
            assert_eq!(node.peers(Some(vec![])).await, ["b"]);
            let new = b.connect(target.clone(), ALPN).await?;
            let (mut next, mut read) = stream(&new).await?;
            let row = br#"{"owner":"b","topic":"probe","key":"k","version":1,"value":"v"}"#;
            next.write_all(&(row.len() as u32).to_be_bytes()).await?;
            next.write_all(row).await?;
            node.next("b", "probe", 0).await?;
            tx.write_all(&[0; 4]).await?;
            let mut delayed: Change = serde_json::from_slice(row)?;
            delayed.version += 1;
            delayed.value = "final".into();
            let frame = serde_json::to_vec(&delayed)?;
            let size = (frame.len() as u32).to_be_bytes();
            tx.write_all(&size).await?;
            tx.write_all(&frame[..frame.len() - 1]).await?;
            tx.finish()?;
            rx.read_to_end(0).await?;
            assert_eq!(node.peers(None).await, ["b"]);
            assert!(node.rtts().contains_key("b"));
            let withdrawn_link = node.0.live.borrow()["b"]
                .values()
                .next()
                .unwrap()
                .conn
                .clone();
            let mut unrelated = delayed.clone();
            unrelated.key = "extra".into();
            assert!(node.0.apply_remote(&withdrawn_link, &unrelated).is_err());
            assert!(node.set("other", "k", "extra").is_err());
            old.close(0u8.into(), b"done");
            node.set_peers(crate::owners::Peers::new())?;
            assert!(node.rtts().is_empty());
            node.set_peers(peers)?;
            assert!(node.0.apply_remote(&withdrawn_link, &delayed).is_err());
            node.set("probe", "k", "after")?;
            assert!(read.read_exact(&mut [0; 4]).await.is_err());
            new.closed().await;
            let fresh = b.connect(target, ALPN).await?;
            let (mut fresh_tx, mut fresh_rx) = fresh.open_bi().await?;
            fresh_tx.write_all(&[SUBSCRIBE]).await?;
            fresh_tx.write_all(&[0; 12]).await?;
            let mut cursor = [0; 8];
            fresh_rx.read_exact(&mut cursor).await?;
            // This is a new admission, even though both pins are identical.
            assert_eq!(u64::from_be_bytes(cursor), 0);
            fresh_tx.write_all(&size).await?;
            fresh_tx.write_all(&frame).await?;
            assert_eq!(node.next("b", "probe", 1).await?, delayed);
            let mut len = [0; 4];
            fresh_rx.read_exact(&mut len).await?;
            let mut bytes = vec![0; u32::from_be_bytes(len) as usize];
            fresh_rx.read_exact(&mut bytes).await?;
            assert_eq!(serde_json::from_slice::<Change>(&bytes)?.value, "after");
            assert_eq!(node.peers(Some(vec![])).await, ["b"]);
            fresh.close(0u8.into(), b"done");
            router.shutdown().await?;
            std::fs::remove_dir_all(dir)?;
            Ok(())
        })
        .await?
    }
}
