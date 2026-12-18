use anyhow::{Result, bail};
use iroh::endpoint::{Connection, RecvStream, SendStream};

/// The first byte of every stream on [`crate::ALPN`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Op {
    /// Offer a signed directory, or none, and receive the acceptor's.
    Directory = 0,
    /// Bytes for the application's operator or read socket.
    Application = 1,
    /// Both ends follow each other's observations.
    Subscribe = 3,
    /// Compare directory revisions. Only the side behind receives the directory.
    Revision = 4,
    /// Bytes for the application's peer socket on another machine.
    Peer = 5,
}

impl Op {
    pub(crate) async fn open(self, conn: &Connection) -> Result<(SendStream, RecvStream)> {
        let (mut tx, rx) = conn.open_bi().await?;
        tx.write_all(&[self as u8]).await?;
        Ok((tx, rx))
    }

    pub(crate) async fn read(rx: &mut RecvStream) -> Result<Self> {
        let mut op = [0];
        rx.read_exact(&mut op).await?;
        let known = [
            Self::Directory,
            Self::Application,
            Self::Subscribe,
            Self::Revision,
            Self::Peer,
        ];
        match known.into_iter().find(|known| *known as u8 == op[0]) {
            Some(op) => Ok(op),
            None => bail!("unknown operation"),
        }
    }
}
