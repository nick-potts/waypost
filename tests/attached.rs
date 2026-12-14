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
    time::timeout,
};
use waypost::local::{self, Access, Subscription, Update};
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
        let topic = dir.join("topic");
        let server = tokio::spawn(local::serve(
            reader.clone(),
            UnixListener::bind(&topic)?,
            Access::Topic("app".into()),
        ));
        let mut watcher = Subscription::new(&topic, "app");
        let Update::Snapshot(snapshot) = watcher.next().await? else {
            panic!()
        };
        assert_eq!(snapshot.changes[0].value, "ready");
        reader.set_peers(BTreeMap::from([(
            "a".into(),
            (SecretKey::generate().public(), *aa),
        )]))?;
        assert!(local::rtts(&links).await?.is_empty());
        let Update::Snapshot(reset) = watcher.next().await? else {
            panic!()
        };
        assert_eq!(reset.members, snapshot.members);
        assert!(reset.changes.is_empty());
        server.abort();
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
async fn scoped_listeners_refuse_other_operations() -> Result<()> {
    let key = SecretKey::generate();
    let dir = std::env::temp_dir().join(format!("scope-{}", key.public()));
    let node = Node::bind(&dir, "a", key, "127.0.0.1:0".parse()?).await?;
    let saved = node.set("dns", "host", "original")?;
    let topic = dir.join("topic");
    let links = dir.join("links");
    let dns = tokio::spawn(local::serve(
        node.clone(),
        UnixListener::bind(&topic)?,
        Access::Topic("dns".into()),
    ));
    let samples = tokio::spawn(local::serve(
        node.clone(),
        UnixListener::bind(&links)?,
        Access::Links,
    ));
    assert!(local::rtts(&links).await?.is_empty());
    assert!(local::rtts(&topic).await.is_err());
    assert!(Subscription::new(&links, "dns").next().await.is_err());
    for socket in [&topic, &links] {
        for request in [
            r#"{"op":"changes","topic":"private"}"#,
            r#"{"op":"changes","topic":"dns","cursor":1}"#,
            r#"{"op":"changes","topic":"dns","cursor":0,"members":["a"]}"#,
            r#"{"op":"get","topic":"dns","owner":"a","key":"host"}"#,
            r#"{"op":"set","topic":"dns","key":"host","value":"bad"}"#,
            r#"{"op":"delete","topic":"dns","key":"host"}"#,
            r#"{"op":"replace","topic":"dns","entries":{}}"#,
            "peer a",
        ] {
            let mut client = UnixStream::connect(socket).await?;
            client.write_all(format!("{request}\n").as_bytes()).await?;
            let mut reply = String::new();
            BufReader::new(client).read_line(&mut reply).await?;
            assert!(
                serde_json::from_str::<serde_json::Value>(&reply)?["error"].is_string(),
                "{request}"
            );
        }
    }
    assert_eq!(node.get("a", "dns", "host")?, Some(saved));
    dns.abort();
    samples.abort();
    std::fs::remove_dir_all(dir)?;
    Ok(())
}

#[tokio::test]
async fn subscription_retries_only_complete_frames_and_resets_on_restart() -> Result<()> {
    let key = SecretKey::generate();
    let dir = std::env::temp_dir().join(format!("retry-{}", key.public()));
    let path = dir.join("dns");
    let addr = "127.0.0.1:0".parse()?;
    let node = Node::bind(&dir, "a", key.clone(), addr).await?;
    let first = node.set("dns", "host", "one")?;
    let server = tokio::spawn(local::serve(
        node.clone(),
        UnixListener::bind(&path)?,
        Access::Topic("dns".into()),
    ));
    let mut reader = Subscription::new(&path, "dns");
    let Update::Snapshot(snapshot) = reader.next().await? else {
        panic!()
    };
    assert_eq!(snapshot.changes, [first]);
    node.set("dns", "host", "two")?;
    let latest = node.set("dns", "host", "three")?;
    let Update::Delta(delta) = timeout(Duration::from_secs(2), reader.next()).await?? else {
        panic!()
    };
    assert_eq!(delta.changes, std::slice::from_ref(&latest));
    server.abort();
    let _ = server.await;
    drop(node);
    std::fs::remove_file(&path)?;
    let listener = UnixListener::bind(&path)?;
    let interrupted = async {
        let (stream, _) = listener.accept().await?;
        let mut client = BufReader::new(stream);
        let mut line = String::new();
        client.read_line(&mut line).await?;
        let request: serde_json::Value = serde_json::from_str(&line)?;
        let reply = serde_json::json!({"result": {
            "cursor": 99, "members": ["a"], "changes": [],
            "snapshot": false, "generation": request["generation"]
        }});
        client.write_all(reply.to_string().as_bytes()).await?;
        Ok::<_, anyhow::Error>(request)
    };
    let (result, sent) = tokio::join!(reader.next(), interrupted);
    assert!(result.is_err());
    let sent = sent?;
    let retry = async {
        let (stream, _) = listener.accept().await?;
        let mut line = String::new();
        BufReader::new(stream).read_line(&mut line).await?;
        assert_eq!(serde_json::from_str::<serde_json::Value>(&line)?, sent);
        Ok::<_, anyhow::Error>(())
    };
    tokio::select! {
        result = retry => result?,
        _ = reader.next() => panic!("watch finished before cancellation"),
    }
    let node = Node::bind(&dir, "a", key, addr).await?;
    let server = tokio::spawn(local::serve(node, listener, Access::Topic("dns".into())));
    let Update::Snapshot(snapshot) = timeout(Duration::from_secs(2), reader.next()).await?? else {
        panic!()
    };
    assert_eq!(snapshot.changes, [latest]);
    server.abort();
    std::fs::remove_dir_all(dir)?;
    Ok(())
}
