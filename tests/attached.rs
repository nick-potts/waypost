use anyhow::Result;
use iroh::{
    EndpointAddr, SecretKey,
    endpoint::Connection,
    protocol::{AcceptError, ProtocolHandler, Router},
};
use std::{collections::BTreeMap, net::SocketAddr, time::Duration};
use waypost::{ALPN, Node};

#[derive(Debug)]
struct Echo;
impl ProtocolHandler for Echo {
    async fn accept(&self, conn: Connection) -> Result<(), AcceptError> {
        let (mut send, mut receive) = conn.accept_bi().await?;
        let mut bytes = [0u8; 4];
        receive.read_exact(&mut bytes).await.unwrap();
        send.write_all(&bytes).await.unwrap();
        send.finish().unwrap();
        let _ = send.stopped().await;
        Ok(())
    }
}

#[tokio::test]
async fn one_endpoint_can_serve_an_application_beside_owner_updates() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(12), async {
        let dir = std::env::temp_dir().join(format!("shared-{}", SecretKey::generate().public()));
        let mut peers = Vec::new();
        for name in ["a", "b"] {
            let ep = waypost::direct::endpoint(SecretKey::generate(), "127.0.0.1:0".parse()?, None)
                .await?;
            let addr: SocketAddr = ep.bound_sockets()[0];
            let node = Node::attach(&dir.join(name), name, ep.clone())?;
            let router = Router::builder(ep.clone())
                .accept(ALPN, node.protocol())
                .accept(b"echo/1", Echo)
                .spawn();
            peers.push((ep, addr, node, router));
        }
        let [(a, aa, owner, _), (b, ab, reader, _)] = peers.as_slice() else {
            unreachable!()
        };
        owner.set_peers(BTreeMap::from([("b".into(), (b.id(), *ab))]))?;
        reader.set_peers(BTreeMap::from([("a".into(), (a.id(), *aa))]))?;
        owner.set("app", "state", "ready")?;
        assert_eq!(reader.next("a", "app", 0).await?.value, "ready");
        let echo = b
            .connect(EndpointAddr::new(a.id()).with_ip_addr(*aa), b"echo/1")
            .await?;
        let (mut tx, mut rx) = echo.open_bi().await?;
        tx.write_all(b"ping").await?;
        tx.finish()?;
        assert_eq!(rx.read_to_end(4).await?, b"ping");
        reader.set("reply", "state", "done")?;
        assert_eq!(owner.next("b", "reply", 0).await?.value, "done");
        for (_, _, _, router) in peers {
            router.shutdown().await?;
        }
        std::fs::remove_dir_all(dir)?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn local_receipts_and_owner_versions_commit_together() -> Result<()> {
    let path =
        std::env::temp_dir().join(format!("publisher-{}.db", SecretKey::generate().public()));
    let db = rusqlite::Connection::open(&path)?;
    db.execute_batch("CREATE TABLE receipts(id TEXT PRIMARY KEY)")?;
    let ep = waypost::direct::endpoint(SecretKey::generate(), "127.0.0.1:0".parse()?, None).await?;
    let node = Node::attach_database(rusqlite::Connection::open(&path)?, "a", ep.clone())?;
    let publish = |id: &str, payload: String| {
        node.publish("state", |tx, _| {
            tx.execute("INSERT INTO receipts VALUES(?1)", [id])?;
            Ok((
                (),
                BTreeMap::from([("a".to_owned(), id.to_owned()), ("b".to_owned(), payload)]),
            ))
        })
    };
    publish("first", "first".into())?;
    let before = node.get("a", "state", "a")?;
    assert!(publish("second", "x".repeat(4 << 20)).is_err());
    assert_eq!(node.get("a", "state", "a")?, before);
    publish("second", "second".into())?;
    let current = node.get("a", "state", "a")?.unwrap();
    assert_eq!(current.value, "second");
    drop(node);
    let reopened = Node::attach_database(rusqlite::Connection::open(&path)?, "a", ep.clone())?;
    assert_eq!(reopened.get("a", "state", "a")?, Some(current));
    assert_eq!(
        db.query_row("SELECT count(*) FROM receipts", [], |r| r.get::<_, i64>(0))?,
        2
    );
    drop((db, reopened));
    ep.close().await;
    std::fs::remove_file(path)?;
    Ok(())
}
