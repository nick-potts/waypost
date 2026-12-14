use crate::direct::Server;
use crate::owners::{Change, Inner, MAX, Node, Peers, connections, current};
use anyhow::{Context, Result, ensure};
use iroh::{
    EndpointId,
    endpoint::{Connection, RecvStream, SendStream},
};
use std::{
    net::SocketAddr,
    sync::{Arc, Weak},
    time::Duration,
};

pub(in crate::owners) const SUBSCRIBE: u8 = 3;
const MAX_BACKOFF: Duration = Duration::from_secs(30);

pub(in crate::owners) fn follow(node: &Node, added: Peers) {
    for (name, (id, addr)) in added {
        follow_peer(node, name, id, addr);
    }
}

fn follow_peer(node: &Node, name: String, id: EndpointId, addr: SocketAddr) {
    let backup = id < node.0.ep.id();
    let mut live = node.0.live.subscribe();
    let mut roster = node.0.members.subscribe();
    let weak = Arc::downgrade(&node.0);
    let ep = node.0.ep.clone();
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
                let result = match connections::dial(&weak, &ep, id, addr).await {
                    Ok(conn) => {
                        delay = first;
                        subscribe(&weak, id, conn).await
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
            _ = roster.wait_for(|m| m.peers.get(&name) != Some(&entry)) => {}
            _ = follow => {}
        }
    });
}

pub(in crate::owners) async fn sync(
    weak: &Weak<Inner>,
    id: EndpointId,
    link: Connection,
    mut tx: SendStream,
    mut rx: RecvStream,
) -> Result<()> {
    let mut roster = current(weak)?.members.subscribe();
    let name = roster
        .borrow()
        .peers
        .iter()
        .find(|(_, (key, _))| *key == id)
        .context("not admitted")?
        .0
        .clone();
    // Subscribe before either end signals readiness. An edit during setup
    // must reach this link even before it appears in the live peer list.
    let directory = Server::follow_directory(current(weak)?.server.clone(), &link);
    let after = current(weak)?.store.lock().unwrap().cursor(id)?;
    tx.write_all(&after.to_be_bytes()).await?;
    let mut buf = [0; 8];
    rx.read_exact(&mut buf).await?;
    let result = tokio::select! {
        _ = roster.wait_for(|m| m.peers.get(&name).is_none_or(|e| e.0 != id)) => {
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

async fn subscribe(weak: &Weak<Inner>, id: EndpointId, conn: Connection) -> Result<()> {
    // The peer can finish its subscription while this dial is in flight.
    if current(weak)?
        .live
        .borrow()
        .values()
        .any(|c| c.remote_id() == id)
    {
        return Ok(());
    }
    tokio::spawn(connections::serve(weak.clone(), conn.clone()));
    let (mut tx, rx) = conn.open_bi().await?;
    tx.write_all(&[SUBSCRIBE]).await?;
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
            ensure!(roster.peers.get(name).is_some_and(|m| m.0 == id), "removed");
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
        current(weak)?.apply_remote(id, &c)?;
        seq = c.version;
    }
}
