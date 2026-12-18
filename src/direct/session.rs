//! A visitor's side: learn the directory from one entry, then dial machines.
use super::{
    directory::{DIRECTORY, Invite, Role, secret},
    transport::{DIRECTORY_REPLY, bootstrap_relay, endpoint, target},
};
use crate::{ALPN, wire::Op};
use anyhow::{Context, Result, ensure};
use iroh::{Endpoint, EndpointId, endpoint::Connection};
use std::{collections::BTreeMap, net::SocketAddr, path::Path};
use tokio::{
    io::{self, AsyncRead, AsyncWrite},
    sync::Mutex,
    time::timeout,
};

async fn exchange(conn: &Connection, admin: EndpointId, offer: Option<&Invite>) -> Result<Invite> {
    let (mut tx, mut rx) = Op::Directory.open(conn).await?;
    if let Some(book) = offer {
        tx.write_all(&serde_json::to_vec(book)?).await?;
    }
    tx.finish()?;
    let reply = timeout(DIRECTORY_REPLY, rx.read_to_end(DIRECTORY)).await??;
    ensure!(
        !reply.is_empty(),
        "entry returned no directory. Check membership and connectivity"
    );
    let other = Invite::parse(&reply)?;
    ensure!(other.directory.admin == admin, "wrong network");
    Ok(other)
}

/// Bootstrap a previously admitted key through one trusted contact.
pub async fn join(
    dir: &Path,
    admin: EndpointId,
    entry: EndpointId,
    addr: SocketAddr,
) -> Result<()> {
    ensure!(!Invite::exists(dir), "already joined");
    let relay = bootstrap_relay()?;
    let ep = endpoint(secret(dir)?, "0.0.0.0:0".parse()?, relay.clone()).await?;
    let conn = timeout(
        DIRECTORY_REPLY,
        ep.connect(target(entry, addr, relay), ALPN),
    )
    .await??;
    let book = exchange(&conn, admin, None).await?;
    book.directory.access(ep.id())?;
    ep.close().await;
    book.save(dir)
}

pub struct Session {
    ep: Endpoint,
    book: Invite,
    links: BTreeMap<String, Mutex<Option<Connection>>>,
}

impl Session {
    pub async fn visit(dir: &Path, entry: &str) -> Result<Self> {
        let sk = secret(dir)?;
        let book = Invite::load(dir)?;
        book.directory.access(sk.public())?;
        let ep = endpoint(sk, "0.0.0.0:0".parse()?, book.directory.relay.clone()).await?;
        let mut s = Self {
            ep,
            book,
            links: BTreeMap::new(),
        };
        let conn = s.connect(entry).await?;
        let other = exchange(&conn, s.book.directory.admin, Some(&s.book)).await?;
        if other.directory.revision > s.book.directory.revision {
            other.directory.access(s.ep.id())?;
            other.save(dir)?;
            s.book = other;
        }
        for name in s.names() {
            let reuse = name == entry && s.book.directory.members[&name].key == conn.remote_id();
            s.links
                .insert(name, Mutex::new(reuse.then(|| conn.clone())));
        }
        Ok(s)
    }
    pub fn names(&self) -> Vec<String> {
        self.assignments().into_keys().collect()
    }
    /// Operator-signed application data for each machine, including offline members.
    pub fn assignments(&self) -> BTreeMap<String, String> {
        self.book.directory.assignments()
    }
    async fn connect(&self, name: &str) -> Result<Connection> {
        let m = self
            .book
            .directory
            .members
            .get(name)
            .context("unknown destination")?;
        ensure!(m.role == Role::Machine, "not a machine");
        let addr = target(m.key, m.addr, self.book.directory.relay.clone());
        Ok(self.ep.connect(addr, ALPN).await?)
    }
    pub async fn dial(
        &self,
        name: &str,
    ) -> Result<impl AsyncRead + AsyncWrite + Unpin + Send + 'static> {
        let mut slot = self
            .links
            .get(name)
            .context("unknown destination")?
            .lock()
            .await;
        if slot.as_ref().is_none_or(|c| c.close_reason().is_some()) {
            *slot = Some(self.connect(name).await?);
        }
        // Opened under the lock: at the peer's stream limit the dials queue
        // here, and each one checks the link again when its turn comes.
        let (tx, rx) = Op::Application.open(slot.as_ref().unwrap()).await?;
        Ok(io::join(rx, tx))
    }
}
