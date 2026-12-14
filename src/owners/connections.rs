use super::{Inner, Node, current, replication};
use crate::{ALPN, direct};
use anyhow::{Context, Result};
use iroh::{
    Endpoint, EndpointId,
    endpoint::{ConnectOptions, Connection},
    protocol::{AcceptError, ProtocolHandler},
};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{Arc, Weak},
    time::Duration,
};

#[derive(Debug)]
struct Handler(Weak<Inner>);

impl ProtocolHandler for Handler {
    async fn accept(&self, conn: Connection) -> Result<(), AcceptError> {
        let peer = conn.remote_id();
        // Only a standalone member accepts invitations and visits.
        if !self.0.upgrade().is_some_and(|inner| {
            inner.server.is_some()
                || inner
                    .members
                    .borrow()
                    .peers
                    .values()
                    .any(|(id, _)| *id == peer)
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
pub(super) async fn serve(weak: Weak<Inner>, conn: Connection) {
    let peer = conn.remote_id();
    while let Ok((tx, mut rx)) = conn.accept_bi().await {
        let weak = weak.clone();
        let link = conn.clone();
        tokio::spawn(async move {
            let mut op = [0];
            if rx.read_exact(&mut op).await.is_err() {
                return;
            }
            if op == [replication::SUBSCRIBE] {
                let _ = replication::sync(&weak, peer, link, tx, rx).await;
            } else if let Some(server) = weak.upgrade().and_then(|n| n.server.clone()) {
                let _ = server.handle(op, peer, tx, rx).await;
            }
        });
    }
}

impl Node {
    pub fn protocol(&self) -> impl ProtocolHandler + use<> {
        Handler(Arc::downgrade(&self.0))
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
}

pub(super) async fn dial(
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
