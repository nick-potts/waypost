use super::{Inner, Node, current, subscriptions::latest};
use crate::{ALPN, direct};
use anyhow::{Context, Result, ensure};
use iroh::{
    EndpointId,
    endpoint::{ConnectOptions, Connection},
};
use std::{net::SocketAddr, sync::Weak, time::Duration};

const DIAL: Duration = Duration::from_secs(2);

pub(super) struct TrackedLink {
    owner: Weak<Inner>,
    link: Connection,
}

impl Drop for TrackedLink {
    fn drop(&mut self) {
        self.link.close(0u8.into(), b"closed");
        if let Some(inner) = self.owner.upgrade() {
            inner
                .connections
                .lock()
                .unwrap()
                .remove(&self.link.stable_id());
        }
    }
}

fn track(weak: &Weak<Inner>, inner: &Inner, conn: &Connection) -> TrackedLink {
    inner
        .connections
        .lock()
        .unwrap()
        .insert(conn.stable_id(), conn.clone());
    TrackedLink {
        owner: weak.clone(),
        link: conn.clone(),
    }
}

/// Track a link we dialled, unless the peer's pin changed meanwhile.
pub(super) fn admit_dialled(
    weak: &Weak<Inner>,
    conn: &Connection,
    name: &str,
    entry: (EndpointId, SocketAddr),
) -> Result<TrackedLink> {
    let inner = current(weak)?;
    let roster = inner.members.borrow();
    ensure!(roster.get(name) == Some(&entry), "removed");
    Ok(track(weak, &inner, conn))
}

/// Track a link from a pinned peer. Under a signed directory any other key
/// is a visitor: it stays untracked and the directory decides what it may open.
pub(super) fn admit_accepted(weak: &Weak<Inner>, conn: &Connection) -> Result<Option<TrackedLink>> {
    let inner = current(weak)?;
    let roster = inner.members.borrow();
    if roster.values().any(|(id, _)| *id == conn.remote_id()) {
        return Ok(Some(track(weak, &inner, conn)));
    }
    ensure!(inner.directory.is_some(), "not a member");
    Ok(None)
}

impl Inner {
    /// Run `act` only if `link` is still the tracked connection of the peer
    /// pinned as `name`. The roster stays borrowed, so a withdrawal cannot
    /// fall between the check and the act.
    pub(super) fn pinned<R>(
        &self,
        link: &Connection,
        name: &str,
        act: impl FnOnce() -> R,
    ) -> Result<R> {
        let roster = self.members.borrow();
        let tracked = self
            .connections
            .lock()
            .unwrap()
            .contains_key(&link.stable_id());
        ensure!(
            tracked && roster.get(name).is_some_and(|m| m.0 == link.remote_id()),
            "removed"
        );
        Ok(act())
    }

    pub(super) fn dial(
        &self,
        id: EndpointId,
        addr: SocketAddr,
    ) -> impl Future<Output = Result<Connection>> + use<> {
        let ep = self.ep.clone();
        let relay = self.directory.as_ref().and_then(|d| d.relay());
        async move {
            // Negotiate the owner link timeout without changing an attached
            // endpoint's idle policy for application protocols.
            let opts = ConnectOptions::new().with_transport_config(direct::transport()?);
            tokio::time::timeout(DIAL, async {
                let dial = ep
                    .connect_with_opts(direct::target(id, addr, relay), ALPN, opts)
                    .await?;
                Ok::<_, anyhow::Error>(dial.await?)
            })
            .await
            .context("owner dial timed out")?
        }
    }
}

impl Node {
    /// Open an authenticated application stream on a live machine link.
    /// `app` then reads one JSON line: the peer's signed identity, or an
    /// `error` saying why there is no stream.
    pub async fn dial_peer(&self, name: &str, mut app: tokio::net::UnixStream) -> Result<()> {
        let link = self.0.signed().and_then(|directory| {
            let live = self.0.live.borrow();
            let link = live.get(name).and_then(latest).context("peer is offline")?;
            Ok((directory, link.conn.clone()))
        });
        match link {
            Ok((directory, conn)) => directory.dial_peer(&conn, name, app).await,
            Err(err) => {
                direct::refuse_peer(&mut app, &err).await;
                Err(err)
            }
        }
    }
}
