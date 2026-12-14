//! Prove a signing key on the first bidirectional stream of an Iroh connection.
use iroh::{
    EndpointId, SecretKey, Signature,
    endpoint::{Connection, RecvStream, SendStream},
};
use std::{io, time::Duration};
use tokio::time::timeout;

/// Use a distinct, stable label for each host protocol's key proof.
#[derive(Clone, Copy)]
pub struct Protocol(pub &'static [u8]);

impl Protocol {
    fn exporter(self, conn: &Connection) -> io::Result<[u8; 32]> {
        let mut binding = [0; 32];
        conn.export_keying_material(&mut binding, self.0, &[])
            .map_err(|error| io::Error::other(format!("reader binding: {error:?}")))?;
        Ok(binding)
    }

    fn message(self, exporter: &[u8; 32]) -> Vec<u8> {
        [self.0, exporter].concat()
    }

    /// The public key and signature that start the first stream.
    pub fn proof(self, conn: &Connection, key: &SecretKey) -> io::Result<[u8; 96]> {
        Ok(self.sign(&self.exporter(conn)?, key))
    }

    fn sign(self, exporter: &[u8; 32], key: &SecretKey) -> [u8; 96] {
        let mut proof = [0; 96];
        proof[..32].copy_from_slice(key.public().as_bytes());
        proof[32..].copy_from_slice(&key.sign(&self.message(exporter)).to_bytes());
        proof
    }

    /// The signing key can differ from the transport peer. The host must authorize it.
    pub async fn accept(
        self,
        conn: &Connection,
        limit: Duration,
    ) -> Option<(EndpointId, SendStream, RecvStream)> {
        timeout(limit, async {
            let (send, mut recv) = conn.accept_bi().await.ok()?;
            let mut key = [0; 32];
            let mut signature = [0; 64];
            recv.read_exact(&mut key).await.ok()?;
            recv.read_exact(&mut signature).await.ok()?;
            let id = EndpointId::from_bytes(&key).ok()?;
            id.verify(
                &self.message(&self.exporter(conn).ok()?),
                &Signature::from_bytes(&signature),
            )
            .ok()?;
            Some((id, send, recv))
        })
        .await
        .ok()?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proof_matches_the_python_ed25519_vector() {
        const EXPECTED: [u8; 96] = [
            0xea, 0x4a, 0x6c, 0x63, 0xe2, 0x9c, 0x52, 0x0a, 0xbe, 0xf5, 0x50, 0x7b, 0x13, 0x2e,
            0xc5, 0xf9, 0x95, 0x47, 0x76, 0xae, 0xbe, 0xbe, 0x7b, 0x92, 0x42, 0x1e, 0xea, 0x69,
            0x14, 0x46, 0xd2, 0x2c, 0x66, 0x45, 0x06, 0xe0, 0xfb, 0x93, 0x40, 0x21, 0x9f, 0x9e,
            0x7d, 0x1e, 0x18, 0x18, 0x0d, 0x10, 0x85, 0xf8, 0x38, 0xc7, 0x4f, 0x74, 0x4e, 0x49,
            0x2a, 0x4f, 0x22, 0xe6, 0x90, 0x6e, 0x10, 0x60, 0xb3, 0xcf, 0xa7, 0x7a, 0x88, 0x26,
            0xd1, 0x0f, 0x9e, 0x01, 0xff, 0x3b, 0xaa, 0xcd, 0xb3, 0xb6, 0xf6, 0x1a, 0x95, 0x6a,
            0xed, 0xba, 0x16, 0x5d, 0x2e, 0xe4, 0x8e, 0xd8, 0x2c, 0x25, 0x19, 0x0b,
        ];
        let key = SecretKey::from_bytes(&[7; 32]);
        assert_eq!(Protocol(b"example/read/1").sign(&[42; 32], &key), EXPECTED);
    }
}
