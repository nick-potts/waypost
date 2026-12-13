//! A signed directory introduces peers. Each application stream terminates at its owner.
use crate::ALPN;
use anyhow::{Context, Result, ensure};
use iroh::{
    Endpoint, EndpointAddr, EndpointId, RelayMode, RelayUrl, SecretKey, Signature,
    endpoint::{Connection, presets},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashSet},
    fs,
    io::Write,
    net::SocketAddr,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{self, AsyncRead, AsyncWrite},
    net::UnixStream,
    sync::{Mutex, watch},
    time::timeout,
};

// A signed directory for a few thousand machines.
const DIRECTORY: usize = 8 << 20;

#[derive(Serialize, Deserialize, Clone, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Role {
    Machine,
    Reader,
}
#[derive(Serialize, Deserialize, Clone)]
struct Member {
    key: EndpointId,
    addr: SocketAddr,
    role: Role,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    assignment: String,
}
#[derive(Serialize, Deserialize, Clone)]
struct Directory {
    admin: EndpointId,
    revision: u64,
    members: BTreeMap<String, Member>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    relay: Option<RelayUrl>,
}
#[derive(Serialize, Deserialize, Clone)]
struct Invite {
    directory: Directory,
    signature: Signature,
}
impl Directory {
    fn assignments(&self) -> BTreeMap<String, String> {
        self.members
            .iter()
            .filter(|(_, m)| m.role == Role::Machine)
            .map(|(name, m)| (name.clone(), m.assignment.clone()))
            .collect()
    }
    fn machine(&self, id: EndpointId) -> Result<(&String, &Member)> {
        self.members
            .iter()
            .find(|(_, m)| m.key == id && m.role == Role::Machine)
            .context("not a serving member")
    }
    fn message(&self) -> Vec<u8> {
        serde_json::to_vec(&(ALPN, self)).unwrap()
    }
    fn role(&self, id: EndpointId) -> Result<&str> {
        if id == self.admin {
            return Ok("operator.sock");
        }
        ensure!(self.members.values().any(|m| m.key == id), "not a member");
        Ok("read.sock")
    }
}
impl Invite {
    fn parse(bytes: &[u8]) -> Result<Self> {
        let i: Self = serde_json::from_slice(bytes)?;
        i.directory
            .admin
            .verify(&i.directory.message(), &i.signature)?;
        Ok(i)
    }
    fn load(dir: &Path) -> Result<Self> {
        Self::parse(&fs::read(dir.join("invite"))?)
    }
    fn save(&self, dir: &Path) -> Result<()> {
        let path = dir.join("invite.tmp");
        fs::write(&path, serde_json::to_vec(self)?)?;
        fs::rename(path, dir.join("invite"))?;
        Ok(())
    }
}
fn secret(dir: &Path) -> Result<SecretKey> {
    Ok(SecretKey::from_bytes(
        &fs::read(dir.join("key"))?
            .try_into()
            .map_err(|_| anyhow::anyhow!("invalid key"))?,
    ))
}
pub fn key(dir: &Path) -> Result<EndpointId> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)?;
    if !dir.join("key").exists() {
        let mut f = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(dir.join("key"))?;
        f.write_all(&SecretKey::generate().to_bytes())?;
    }
    Ok(secret(dir)?.public())
}
pub fn invite(dir: &Path, args: &[String]) -> Result<String> {
    edit(dir, None, args, "")
}

/// Change one entry without asking the application to reconstruct the directory.
pub fn amend(dir: &Path, name: &str, addition: Option<&[String]>) -> Result<String> {
    let Some(fields) = addition else {
        return edit(dir, Some(name), &[], "");
    };
    ensure!(
        (3..=4).contains(&fields.len()),
        "expected key address role [assignment]"
    );
    let args = [
        name.into(),
        fields[0].clone(),
        fields[1].clone(),
        fields[2].clone(),
    ];
    edit(
        dir,
        Some(name),
        &args,
        fields.get(3).map_or("", String::as_str),
    )
}

fn edit(dir: &Path, change: Option<&str>, args: &[String], assignment: &str) -> Result<String> {
    ensure!(
        args.len().is_multiple_of(4),
        "expected NAME KEY IP:PORT ROLE groups"
    );
    let sk = secret(dir)?;
    let mut directory = if dir.join("invite").exists() {
        Invite::load(dir)?.directory
    } else {
        Directory {
            admin: sk.public(),
            revision: 0,
            relay: bootstrap_relay()?,
            members: BTreeMap::new(),
        }
    };
    ensure!(directory.admin == sk.public(), "wrong authority");
    let members = &mut directory.members;
    if let Some(name) = change {
        if let Some(old) = members.remove(name)
            && !args.is_empty()
        {
            ensure!(
                old.key == args[1].parse::<EndpointId>()?,
                "name belongs to a different key"
            );
        }
    } else {
        members.clear();
    }
    for a in args.chunks_exact(4) {
        ensure!(
            !a[0].is_empty() && a[0] != "?" && !a[0].contains(['\n', '\r']),
            "invalid name"
        );
        let member = Member {
            key: a[1].parse()?,
            addr: a[2].parse()?,
            role: serde_json::from_value(a[3].clone().into())?,
            assignment: assignment.into(),
        };
        ensure!(
            members.insert(a[0].clone(), member).is_none(),
            "duplicate name"
        );
    }
    let mut keys = HashSet::from([sk.public()]);
    ensure!(
        members.values().all(|m| keys.insert(m.key)),
        "duplicate key"
    );
    sign(dir, sk, directory)
}

/// Update public settings together, preserving keys, roles and addresses.
pub fn assign(dir: &Path, updates: BTreeMap<String, String>) -> Result<()> {
    let sk = secret(dir)?;
    let mut directory = Invite::load(dir)?.directory;
    ensure!(directory.admin == sk.public(), "wrong authority");
    let mut changed = false;
    for (name, value) in updates {
        let member = directory
            .members
            .get_mut(&name)
            .filter(|m| m.role == Role::Machine)
            .context("unknown machine")?;
        changed |= member.assignment != value;
        member.assignment = value;
    }
    if changed {
        sign(dir, sk, directory)?;
    }
    Ok(())
}

fn sign(dir: &Path, sk: SecretKey, mut directory: Directory) -> Result<String> {
    directory.revision += 1;
    let i = Invite {
        signature: sk.sign(&directory.message()),
        directory,
    };
    i.save(dir)?;
    Ok(serde_json::to_string(&i)?)
}
pub(crate) fn transport() -> Result<iroh::endpoint::QuicTransportConfig> {
    Ok(iroh::endpoint::QuicTransportConfig::builder()
        // Every machine holds a link to every other, so keepalives grow with
        // the network. A silent machine still drops out within 15 seconds.
        .max_idle_timeout(Some(Duration::from_secs(15).try_into()?))
        .keep_alive_interval(Duration::from_secs(5))
        .build())
}

// Only the first invitation or a join without an invitation needs a hint.
fn bootstrap_relay() -> Result<Option<RelayUrl>> {
    Ok(std::env::var("WAYPOST_RELAY")
        .ok()
        .map(|s| s.parse())
        .transpose()?)
}

pub(crate) fn target(id: EndpointId, addr: SocketAddr, relay: Option<RelayUrl>) -> EndpointAddr {
    let dst = EndpointAddr::new(id).with_ip_addr(addr);
    match relay {
        Some(url) => dst.with_relay_url(url),
        None => dst,
    }
}

/// Bind a Waypost endpoint for a host that will own the router. Pass it to
/// [`crate::Node::attach`] and await router shutdown before exiting.
pub async fn endpoint(
    sk: SecretKey,
    bind: SocketAddr,
    relay: Option<RelayUrl>,
) -> Result<Endpoint> {
    let mut builder = Endpoint::builder(presets::Minimal);
    if let Some(url) = relay {
        builder = builder.relay_mode(RelayMode::custom([url]));
    }
    Ok(builder
        .secret_key(sk)
        .clear_ip_transports()
        .bind_addr(bind)?
        .alpns(vec![ALPN.into()])
        .transport_config(transport()?)
        .bind()
        .await?)
}

async fn exchange(conn: &Connection, admin: EndpointId, offer: Option<&Invite>) -> Result<Invite> {
    let (mut tx, mut rx) = conn.open_bi().await?;
    tx.write_all(&[0]).await?;
    if let Some(book) = offer {
        tx.write_all(&serde_json::to_vec(book)?).await?;
    }
    tx.finish()?;
    let reply = timeout(Duration::from_secs(5), rx.read_to_end(DIRECTORY)).await??;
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
    ensure!(!dir.join("invite").exists(), "already joined");
    let relay = bootstrap_relay()?;
    let ep = endpoint(secret(dir)?, "0.0.0.0:0".parse()?, relay.clone()).await?;
    let conn = timeout(
        Duration::from_secs(5),
        ep.connect(target(entry, addr, relay), ALPN),
    )
    .await??;
    let book = exchange(&conn, admin, None).await?;
    book.directory.role(ep.id())?;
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
        book.directory.role(sk.public())?;
        let ep = endpoint(sk, "0.0.0.0:0".parse()?, book.directory.relay.clone()).await?;
        let mut s = Self {
            ep,
            book,
            links: BTreeMap::new(),
        };
        let conn = s.connect(entry).await?;
        let other = exchange(&conn, s.book.directory.admin, Some(&s.book)).await?;
        if other.directory.revision > s.book.directory.revision {
            other.directory.role(s.ep.id())?;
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
        let (mut tx, rx) = slot.as_ref().unwrap().open_bi().await?;
        drop(slot);
        tx.write_all(&[1]).await?;
        Ok(io::join(rx, tx))
    }
}
pub(crate) struct Server {
    dir: PathBuf,
    book: watch::Sender<Invite>,
    update: std::sync::Mutex<()>,
    id: EndpointId,
}
impl Server {
    pub(crate) fn load(dir: &Path) -> Result<(String, SecretKey, SocketAddr, Arc<Self>)> {
        let sk = secret(dir)?;
        let book = Invite::load(dir)?;
        let id = sk.public();
        let (name, me) = book.directory.machine(id)?;
        Ok((
            name.clone(),
            sk,
            me.addr,
            Arc::new(Self {
                dir: dir.into(),
                book: watch::channel(book).0,
                update: std::sync::Mutex::new(()),
                id,
            }),
        ))
    }
    pub(crate) fn relay(&self) -> Option<RelayUrl> {
        self.book.borrow().directory.relay.clone()
    }
    pub(crate) fn members(&self) -> BTreeMap<String, (EndpointId, SocketAddr)> {
        let b = self.book.borrow();
        if b.directory.machine(self.id).is_err() {
            return BTreeMap::new();
        }
        b.directory
            .members
            .iter()
            .filter(|(_, m)| m.role == Role::Machine)
            .map(|(n, m)| (n.clone(), (m.key, m.addr)))
            .collect()
    }

    pub(crate) async fn assignments(&self, after: u64) -> Result<(u64, BTreeMap<String, String>)> {
        let mut book = self.book.subscribe();
        let latest = book.wait_for(|b| b.directory.revision > after).await?;
        latest.directory.machine(self.id)?;
        Ok((latest.directory.revision, latest.directory.assignments()))
    }

    fn learn(&self, offered: Invite) -> Result<()> {
        let _guard = self.update.lock().unwrap();
        ensure!(
            self.book.borrow().directory.admin == offered.directory.admin,
            "wrong network"
        );
        if offered.directory.revision > self.book.borrow().directory.revision {
            offered.save(&self.dir)?;
            self.book.send_replace(offered);
        }
        Ok(())
    }
    // The dialler compares revisions once. Either side can send later edits.
    pub(crate) fn follow_directory(
        server: Option<Arc<Self>>,
        conn: &Connection,
    ) -> impl Future<Output = Result<()>> {
        let changes = server.as_ref().map(|s| s.book.subscribe());
        async move {
            let (Some(s), Some(mut changes)) = (server, changes) else {
                return std::future::pending().await;
            };
            if conn.side().is_client() {
                changes.mark_changed();
            }
            loop {
                changes.changed().await?;
                s.refresh(conn).await?;
            }
        }
    }

    /// Compare revisions on an existing link. Only the side that is behind
    /// receives the signed directory.
    async fn refresh(&self, conn: &Connection) -> Result<()> {
        let book = self.book.borrow().clone();
        let (mut tx, mut rx) = conn.open_bi().await?;
        tx.write_all(&[4]).await?;
        tx.write_all(&book.directory.revision.to_be_bytes()).await?;
        let mut theirs = [0; 8];
        timeout(Duration::from_secs(5), rx.read_exact(&mut theirs)).await??;
        let theirs = u64::from_be_bytes(theirs);
        if theirs > book.directory.revision {
            let bytes = timeout(Duration::from_secs(5), rx.read_to_end(DIRECTORY)).await??;
            self.learn(Invite::parse(&bytes)?)?;
        } else if theirs < book.directory.revision {
            tx.write_all(&serde_json::to_vec(&book)?).await?;
        }
        tx.finish()?;
        let _ = tx.stopped().await;
        Ok(())
    }

    /// Report the machine list now and after each directory edit.
    pub(crate) async fn introduce(
        self: Arc<Self>,
        ep: Endpoint,
        refresh: impl Fn(BTreeMap<String, (EndpointId, SocketAddr)>),
    ) {
        let mut changes = self.book.subscribe();
        loop {
            refresh(self.members());
            tokio::select! {_=ep.closed()=>break,r=changes.changed()=>if r.is_err(){break}}
        }
    }

    // Authenticate both ends against one directory snapshot. On an edit,
    // reconnect so the app never keeps using a superseded grant.
    pub(crate) async fn peer(
        &self,
        peer: EndpointId,
        tx: iroh::endpoint::SendStream,
        rx: iroh::endpoint::RecvStream,
        outgoing: Option<(&str, UnixStream)>,
    ) -> Result<()> {
        let mut changes = self.book.subscribe();
        let header = {
            let book = changes.borrow_and_update();
            let d = &book.directory;
            d.machine(self.id)?;
            let (name, member) = d.machine(peer)?;
            if let Some((target, _)) = &outgoing {
                ensure!(target == name, "peer changed");
            }
            serde_json::json!({"name": name, "assignment": member.assignment, "revision": d.revision})
        };
        let mut app = match outgoing {
            Some((_, stream)) => stream,
            None => UnixStream::connect(self.dir.join("peer.sock")).await?,
        };
        let mut remote = io::join(rx, tx);
        tokio::select! {
            biased;
            _ = changes.changed() => {}
            result = async {
                use tokio::io::AsyncWriteExt;
                app.write_all(format!("{header}\n").as_bytes()).await?;
                io::copy_bidirectional(&mut app, &mut remote).await
            } => { result?; }
        }
        Ok(())
    }

    pub(crate) async fn handle(
        &self,
        op: [u8; 1],
        peer: EndpointId,
        mut tx: iroh::endpoint::SendStream,
        mut rx: iroh::endpoint::RecvStream,
    ) -> Result<()> {
        if op == [5] {
            return self.peer(peer, tx, rx, None).await;
        }
        if op == [4] {
            let mut theirs = [0; 8];
            rx.read_exact(&mut theirs).await?;
            let theirs = u64::from_be_bytes(theirs);
            let book = {
                let book = self.book.borrow();
                book.directory.role(peer)?;
                book.directory.machine(self.id)?;
                book.clone()
            };
            tx.write_all(&book.directory.revision.to_be_bytes()).await?;
            if book.directory.revision > theirs {
                tx.write_all(&serde_json::to_vec(&book)?).await?;
            }
            tx.finish()?;
            if theirs > book.directory.revision {
                self.learn(Invite::parse(&rx.read_to_end(DIRECTORY).await?)?)?;
            }
            return Ok(());
        }
        if op == [0] {
            let bytes = rx.read_to_end(DIRECTORY).await?;
            if !bytes.is_empty() {
                self.learn(Invite::parse(&bytes)?)?;
            }
            let bytes = {
                let book = self.book.borrow();
                book.directory.role(peer)?;
                book.directory.machine(self.id)?;
                serde_json::to_vec(&*book)?
            };
            tx.write_all(&bytes).await?;
            tx.finish()?;
            return Ok(());
        }
        ensure!(op == [1], "unknown operation");
        let path = {
            let book = self.book.borrow();
            book.directory.machine(self.id)?;
            self.dir.join(book.directory.role(peer)?)
        };
        let mut app = UnixStream::connect(path).await?;
        io::copy_bidirectional(&mut io::join(rx, tx), &mut app).await?;
        Ok(())
    }
}

pub fn reader(dir: &Path, name: &str) -> Result<Option<EndpointId>> {
    Ok(Invite::load(dir)?
        .directory
        .members
        .get(name)
        .filter(|m| m.role == Role::Reader)
        .map(|m| m.key))
}
