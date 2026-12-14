use anyhow::Result;
use iroh::{
    Endpoint, EndpointAddr, SecretKey,
    endpoint::{Connection, presets},
    protocol::{AcceptError, ProtocolHandler, Router},
};
use std::{collections::BTreeMap, net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
};
use waypost::local::{self, Access};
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
            let ep = Endpoint::builder(presets::Minimal)
                .clear_ip_transports()
                .bind_addr("127.0.0.1:0")?
                .bind()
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
        let links = dir.join("links");
        let samples = tokio::spawn(local::serve(
            reader.clone(),
            UnixListener::bind(&links)?,
            Access::Links,
        ));
        reader.peers(Some(vec![])).await;
        assert!(local::rtts(&links).await?["a"] > Duration::ZERO);
        reader.set_peers(BTreeMap::from([(
            "a".into(),
            (SecretKey::generate().public(), *aa),
        )]))?;
        assert!(local::rtts(&links).await?.is_empty());
        samples.abort();
        for (_, _, _, router) in peers {
            router.shutdown().await?;
        }
        std::fs::remove_dir_all(dir)?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn links_listener_refuses_other_operations() -> Result<()> {
    let key = SecretKey::generate();
    let dir = std::env::temp_dir().join(format!("scope-{}", key.public()));
    let node = Node::bind(&dir, "a", key, "127.0.0.1:0".parse()?).await?;
    let saved = node.set("dns", "host", "original")?;
    let links = dir.join("links");
    let samples = tokio::spawn(local::serve(
        node.clone(),
        UnixListener::bind(&links)?,
        Access::Links,
    ));
    assert!(local::rtts(&links).await?.is_empty());
    for request in [
        r#"{"op":"changes","topic":"private"}"#,
        r#"{"op":"get","topic":"dns","owner":"a","key":"host"}"#,
        r#"{"op":"set","topic":"dns","key":"host","value":"bad"}"#,
        r#"{"op":"delete","topic":"dns","key":"host"}"#,
        r#"{"op":"replace","topic":"dns","entries":{}}"#,
        "peer a",
    ] {
        let mut client = UnixStream::connect(&links).await?;
        client.write_all(format!("{request}\n").as_bytes()).await?;
        let mut reply = String::new();
        BufReader::new(client).read_line(&mut reply).await?;
        assert!(
            serde_json::from_str::<serde_json::Value>(&reply)?["error"].is_string(),
            "{request}"
        );
    }
    assert_eq!(node.get("a", "dns", "host")?, Some(saved));
    samples.abort();
    std::fs::remove_dir_all(dir)?;
    Ok(())
}
