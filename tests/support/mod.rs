//! Endpoints for embedded nodes, and a hand-written owner peer. The peer
//! spells out the bytes of a subscription so that a change to the wire
//! format fails these tests instead of passing through shared code.
#![allow(dead_code)]

use anyhow::Result;
use iroh::{
    Endpoint, EndpointAddr, EndpointId, SecretKey,
    endpoint::{Connection, RecvStream, SendStream, presets},
    protocol::Router,
};
use std::{net::SocketAddr, path::PathBuf};
use waypost::{ALPN, Change, Node};

const SUBSCRIBE: u8 = 3;
const REVISION: u8 = 4;

pub async fn endpoint() -> Result<Endpoint> {
    endpoint_with(SecretKey::generate()).await
}

pub async fn endpoint_with(key: SecretKey) -> Result<Endpoint> {
    Ok(builder(key)?.bind().await?)
}

/// An endpoint that accepts owner links itself, without a router.
pub async fn accepting() -> Result<Endpoint> {
    Ok(builder(SecretKey::generate())?
        .alpns(vec![ALPN.into()])
        .bind()
        .await?)
}

fn builder(key: SecretKey) -> Result<iroh::endpoint::Builder> {
    Ok(Endpoint::builder(presets::Minimal)
        .secret_key(key)
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0")?)
}

pub fn scratch(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!("{tag}-{}", SecretKey::generate().public()))
}

pub fn pin(ep: &Endpoint) -> (EndpointId, SocketAddr) {
    (ep.id(), ep.bound_sockets()[0])
}

pub fn target(ep: &Endpoint) -> EndpointAddr {
    EndpointAddr::new(ep.id()).with_ip_addr(ep.bound_sockets()[0])
}

pub fn route(ep: &Endpoint, node: &Node) -> Router {
    Router::builder(ep.clone())
        .accept(ALPN, node.protocol())
        .spawn()
}

/// Open a subscription to `reader` and exchange cursors, claiming to have
/// read nothing. Returns the reader's cursor.
pub async fn subscribe(
    owner: &Endpoint,
    reader: &Endpoint,
) -> Result<(Connection, SendStream, RecvStream, u64)> {
    let conn = owner.connect(target(reader), ALPN).await?;
    let (mut tx, rx, cursor) = request(&conn).await?;
    reply(&mut tx).await?;
    Ok((conn, tx, rx, cursor))
}

/// The first half of the exchange: ask to subscribe and read the other
/// end's cursor. It sends and lists nothing until `reply`.
pub async fn request(conn: &Connection) -> Result<(SendStream, RecvStream, u64)> {
    let (mut tx, mut rx) = conn.open_bi().await?;
    tx.write_all(&[SUBSCRIBE]).await?;
    let mut cursor = [0; 8];
    rx.read_exact(&mut cursor).await?;
    Ok((tx, rx, u64::from_be_bytes(cursor)))
}

pub async fn reply(tx: &mut SendStream) -> Result<()> {
    tx.write_all(&[0; 8]).await?;
    Ok(())
}

/// The subscription a node opens on a link it dialled, up to its cursor.
pub async fn requested(conn: &Connection) -> Result<(SendStream, RecvStream)> {
    let (tx, mut rx) = conn.accept_bi().await?;
    let mut hello = [0; 9];
    rx.read_exact(&mut hello).await?;
    assert_eq!(hello[0], SUBSCRIBE);
    Ok((tx, rx))
}

/// The directory revision a machine offers on the next stream it opens.
pub async fn offered(conn: &Connection) -> Result<u64> {
    let (_tx, mut rx) = conn.accept_bi().await?;
    let mut hello = [0; 9];
    rx.read_exact(&mut hello).await?;
    assert_eq!(hello[0], REVISION);
    Ok(u64::from_be_bytes(hello[1..].try_into()?))
}

/// Send one change, or with None the empty frame that says "caught up".
pub async fn frame(tx: &mut SendStream, change: Option<&Change>) -> Result<()> {
    let bytes = change
        .map(serde_json::to_vec)
        .transpose()?
        .unwrap_or_default();
    tx.write_all(&(bytes.len() as u32).to_be_bytes()).await?;
    tx.write_all(&bytes).await?;
    Ok(())
}

/// Start a frame and stop one byte short of its end.
pub async fn cut_frame(tx: &mut SendStream, change: &Change) -> Result<()> {
    let bytes = serde_json::to_vec(change)?;
    tx.write_all(&(bytes.len() as u32).to_be_bytes()).await?;
    tx.write_all(&bytes[..bytes.len() - 1]).await?;
    Ok(())
}

/// The next change the other end sends, skipping its "caught up" frames.
pub async fn receive(rx: &mut RecvStream) -> Result<Change> {
    loop {
        let mut size = [0; 4];
        rx.read_exact(&mut size).await?;
        let mut bytes = vec![0; u32::from_be_bytes(size) as usize];
        rx.read_exact(&mut bytes).await?;
        if !bytes.is_empty() {
            return Ok(serde_json::from_slice(&bytes)?);
        }
    }
}

/// End one subscription and wait until the reader has dropped it.
pub async fn finish(mut tx: SendStream, mut rx: RecvStream) {
    tx.finish().unwrap();
    let _ = rx.read_to_end(1 << 10).await;
}
