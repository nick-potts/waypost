//! Visiting clients have a long-lived signing key and a fresh Iroh endpoint per process.
//! The application supplies the locally approved readers. A visit grants no owner link.
use iroh::{
    EndpointId, SecretKey, Signature,
    endpoint::{Connection, RecvStream, SendStream},
};
use std::{io, time::Duration};
use tokio::{
    sync::watch,
    time::{Instant, timeout, timeout_at},
};

/// Use a distinct, stable label for each host protocol's key proof.
#[derive(Clone, Copy)]
pub struct Protocol(pub &'static [u8]);

impl Protocol {
    fn message(self, conn: &Connection) -> io::Result<Vec<u8>> {
        let mut binding = [0; 32];
        conn.export_keying_material(&mut binding, self.0, &[])
            .map_err(|error| io::Error::other(format!("reader binding: {error:?}")))?;
        Ok([self.0, &binding].concat())
    }

    /// The public key and signature that start the first stream.
    pub fn proof(self, conn: &Connection, key: &SecretKey) -> io::Result<[u8; 96]> {
        let mut proof = [0; 96];
        proof[..32].copy_from_slice(key.public().as_bytes());
        proof[32..].copy_from_slice(&key.sign(&self.message(conn)?).to_bytes());
        Ok(proof)
    }

    /// Authenticate the visitor. The host must authorize the key before serving a request.
    pub async fn accept(
        self,
        conn: &Connection,
        limit: Duration,
    ) -> Option<(Visitor, SendStream, RecvStream)> {
        timeout(limit, async {
            let (send, mut recv) = conn.accept_bi().await.ok()?;
            let mut key = [0; 32];
            let mut signature = [0; 64];
            recv.read_exact(&mut key).await.ok()?;
            recv.read_exact(&mut signature).await.ok()?;
            let id = EndpointId::from_bytes(&key).ok()?;
            id.verify(
                &self.message(conn).ok()?,
                &Signature::from_bytes(&signature),
            )
            .ok()?;
            Some((Visitor(id), send, recv))
        })
        .await
        .ok()?
    }
}

/// A client key proved on the connection that opened this stream.
pub struct Visitor(EndpointId);

/// The approval's identity and scope belong in `G`. Use a new identity for each
/// reissue so a missed removal followed by a reissue still ends the old visit.
#[derive(PartialEq, Eq)]
pub enum Grant<G> {
    Held(G),
    Until(Instant, G),
}

impl Visitor {
    pub fn id(&self) -> EndpointId {
        self.0
    }

    /// The host resolves the visitor against its own approved records. The read
    /// ends on withdrawal, expiry, a changed grant or loss of the policy owner.
    pub async fn read<T, G: Eq, R>(
        &self,
        mut records: watch::Receiver<T>,
        lookup: impl Fn(&T, EndpointId) -> Option<Grant<G>>,
        serve: impl AsyncFnOnce(&G) -> R,
    ) -> Option<R> {
        records.has_changed().ok()?;
        let grant = lookup(&records.borrow_and_update(), self.0)?;
        let read = async {
            match &grant {
                Grant::Held(scope) => Some(serve(scope).await),
                Grant::Until(end, scope) if *end > Instant::now() => {
                    timeout_at(*end, serve(scope)).await.ok()
                }
                Grant::Until(..) => None,
            }
        };
        tokio::select! {
            biased;
            _ = records.wait_for(|record| lookup(record, self.0).as_ref() != Some(&grant)) => None,
            result = read => result,
        }
    }
}
