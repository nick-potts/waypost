//! A machine's side: hold the newest signed directory, pass it on, and
//! hand each stream to the application socket its sender may reach.
use super::{
    directory::{Access, DIRECTORY, Invite, secret},
    transport::DIRECTORY_REPLY,
};
use crate::wire::Op;
use anyhow::{Result, bail, ensure};
use iroh::{
    Endpoint, EndpointId, RelayUrl, SecretKey,
    endpoint::{Connection, RecvStream, SendStream},
};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::{
    io::{self, AsyncWriteExt},
    net::UnixStream,
    sync::watch,
    time::timeout,
};

pub(crate) struct Machine {
    pub(crate) name: String,
    pub(crate) key: SecretKey,
    pub(crate) addr: SocketAddr,
    pub(crate) server: Arc<Server>,
}

pub(crate) struct Server {
    dir: PathBuf,
    book: watch::Sender<Invite>,
    update: std::sync::Mutex<()>,
    id: EndpointId,
}

impl Server {
    pub(crate) fn load(dir: &Path) -> Result<Machine> {
        let key = secret(dir)?;
        let book = Invite::load(dir)?;
        let id = key.public();
        let (name, me) = book.directory.machine(id)?;
        Ok(Machine {
            name: name.clone(),
            addr: me.addr,
            key,
            server: Arc::new(Self {
                dir: dir.into(),
                book: watch::channel(book).0,
                update: std::sync::Mutex::new(()),
                id,
            }),
        })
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
            .machines()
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

    // One snapshot shows both that this machine still serves and what the
    // peer may reach, so an edit cannot fall between the two checks.
    fn grant<T>(&self, peer: EndpointId, read: impl FnOnce(&Invite, Access) -> T) -> Result<T> {
        let book = self.book.borrow();
        let access = book.directory.access(peer)?;
        book.directory.machine(self.id)?;
        Ok(read(&book, access))
    }

    /// Keep both ends of a machine link on the newest directory. The
    /// dialler compares revisions once. Either side can send later edits.
    /// Edits count from this call, not from the first poll. The peer must
    /// answer streams we open, so a visiting `Session` cannot be followed.
    pub(crate) fn follow(self: Arc<Self>, conn: Connection) -> impl Future<Output = Result<()>> {
        let mut changes = self.book.subscribe();
        async move {
            if conn.side().is_client() {
                changes.mark_changed();
            }
            loop {
                changes.changed().await?;
                let book = self.book.borrow().clone();
                let (mut tx, mut rx) = Op::Revision.open(&conn).await?;
                self.compare(&book, &mut tx, &mut rx).await?;
                let _ = tx.stopped().await;
            }
        }
    }

    /// Each side sends its revision. Only the side that is behind receives
    /// the signed directory.
    async fn compare(&self, book: &Invite, tx: &mut SendStream, rx: &mut RecvStream) -> Result<()> {
        let ours = book.directory.revision;
        tx.write_all(&ours.to_be_bytes()).await?;
        let mut theirs = [0; 8];
        timeout(DIRECTORY_REPLY, rx.read_exact(&mut theirs)).await??;
        let theirs = u64::from_be_bytes(theirs);
        if theirs < ours {
            tx.write_all(&serde_json::to_vec(book)?).await?;
        }
        tx.finish()?;
        if theirs > ours {
            let bytes = timeout(DIRECTORY_REPLY, rx.read_to_end(DIRECTORY)).await??;
            self.learn(Invite::parse(&bytes)?)?;
        }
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

    /// Join the application's stream to its counterpart on `name`. If no
    /// stream can be had, the application reads the reason where the peer's
    /// identity would have been.
    pub(crate) async fn dial_peer(
        &self,
        conn: &Connection,
        name: &str,
        mut app: UnixStream,
    ) -> Result<()> {
        let opened = async {
            let (tx, rx) = Op::Peer.open(conn).await?;
            let (changes, header) = self.peer_header(conn.remote_id(), Some(name))?;
            Ok::<_, anyhow::Error>((changes, header, tx, rx))
        };
        match opened.await {
            Ok((changes, header, tx, rx)) => bridge(changes, header, app, tx, rx).await,
            Err(err) => {
                refuse_peer(&mut app, &err).await;
                Err(err)
            }
        }
    }

    // Authenticate both ends against one directory snapshot.
    // go/peer.go binds peer.sock and reads the header line.
    fn peer_header(
        &self,
        peer: EndpointId,
        expected: Option<&str>,
    ) -> Result<(watch::Receiver<Invite>, serde_json::Value)> {
        let mut changes = self.book.subscribe();
        let header = {
            let book = changes.borrow_and_update();
            let d = &book.directory;
            d.machine(self.id)?;
            let (name, member) = d.machine(peer)?;
            ensure!(expected.is_none_or(|e| e == name), "peer changed");
            serde_json::json!({"name": name, "assignment": member.assignment, "revision": d.revision})
        };
        Ok((changes, header))
    }

    pub(crate) async fn handle(
        &self,
        op: Op,
        peer: EndpointId,
        mut tx: SendStream,
        mut rx: RecvStream,
    ) -> Result<()> {
        match op {
            Op::Peer => {
                let (changes, header) = self.peer_header(peer, None)?;
                let app = UnixStream::connect(self.dir.join("peer.sock")).await?;
                bridge(changes, header, app, tx, rx).await
            }
            Op::Revision => {
                let book = self.grant(peer, |book, _| book.clone())?;
                self.compare(&book, &mut tx, &mut rx).await
            }
            Op::Directory => {
                let offered = rx.read_to_end(DIRECTORY).await?;
                if !offered.is_empty() {
                    self.learn(Invite::parse(&offered)?)?;
                }
                let reply = self.grant(peer, |book, _| serde_json::to_vec(book))??;
                tx.write_all(&reply).await?;
                tx.finish()?;
                Ok(())
            }
            Op::Application => {
                let socket = self.grant(peer, |_, access| match access {
                    Access::Operator => "operator.sock",
                    Access::Read => "read.sock",
                })?;
                let mut app = UnixStream::connect(self.dir.join(socket)).await?;
                io::copy_bidirectional(&mut io::join(rx, tx), &mut app).await?;
                Ok(())
            }
            Op::Subscribe => bail!("not an owner link"),
        }
    }
}

/// The first line an application reads on a peer stream when there is none.
pub(crate) async fn refuse_peer(app: &mut UnixStream, err: &anyhow::Error) {
    let refusal = serde_json::json!({"error": err.to_string()});
    let _ = app.write_all(format!("{refusal}\n").as_bytes()).await;
}

// On a directory edit the stream ends, so the app reconnects and never
// keeps using a superseded grant.
async fn bridge(
    mut changes: watch::Receiver<Invite>,
    header: serde_json::Value,
    mut app: UnixStream,
    tx: SendStream,
    rx: RecvStream,
) -> Result<()> {
    let mut remote = io::join(rx, tx);
    tokio::select! {
        biased;
        _ = changes.changed() => {}
        result = async {
            app.write_all(format!("{header}\n").as_bytes()).await?;
            io::copy_bidirectional(&mut app, &mut remote).await
        } => { result?; }
    }
    Ok(())
}
