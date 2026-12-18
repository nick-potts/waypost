use anyhow::Result;
use iroh::{
    Endpoint, EndpointAddr, SecretKey,
    endpoint::{
        AfterHandshakeOutcome, BeforeConnectOutcome, Connection, EndpointHooks, PathId, Side,
        WeakConnectionHandle, presets,
    },
    protocol::{ProtocolHandler, Router},
};
use std::{collections::BTreeMap, time::Duration};
use tokio::{
    net::UdpSocket,
    time::{sleep, timeout},
};
use waypost::{ALPN, Node};

#[derive(Debug)]
struct Capture {
    connected: tokio::sync::mpsc::UnboundedSender<WeakConnectionHandle>,
    reject: Option<tokio::sync::mpsc::UnboundedSender<()>>,
}
impl EndpointHooks for Capture {
    async fn before_connect(&self, _: &EndpointAddr, alpn: &[u8]) -> BeforeConnectOutcome {
        if alpn == ALPN
            && let Some(tx) = &self.reject
        {
            tx.send(()).unwrap();
            return BeforeConnectOutcome::Reject;
        }
        BeforeConnectOutcome::Accept
    }

    async fn after_handshake(&self, conn: &Connection) -> AfterHandshakeOutcome {
        if conn.alpn() == ALPN && conn.side() == Side::Client {
            self.connected.send(conn.weak_handle()).unwrap();
        }
        AfterHandshakeOutcome::accept()
    }
}

#[tokio::test]
async fn late_accept_recovers_rtt() -> Result<()> {
    timeout(Duration::from_secs(8), run(Case::Late)).await?
}

#[tokio::test]
async fn early_accept_keeps_one_link() -> Result<()> {
    timeout(Duration::from_secs(8), run(Case::Early)).await?
}

#[tokio::test]
async fn failed_recovery_preserves_owner_stream() -> Result<()> {
    timeout(Duration::from_secs(8), run(Case::Reject)).await?
}

#[derive(PartialEq)]
enum Case {
    Early,
    Late,
    Reject,
}

async fn run(case: Case) -> Result<()> {
    let early = case == Case::Early;
    let (refuse, mut rejected) = tokio::sync::mpsc::unbounded_channel();
    let mut keys = [SecretKey::generate(), SecretKey::generate()];
    // The lower ID dials first, so `a` is the client, and `b` holds back
    // long enough for a's link to arrive before it would dial.
    keys.sort_by_key(|key| key.public());
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut eps = Vec::new();
    for (i, key) in keys.into_iter().enumerate() {
        eps.push(
            Endpoint::builder(presets::Minimal)
                .secret_key(key)
                .hooks(Capture {
                    connected: tx.clone(),
                    reject: (i == 1 && case == Case::Reject).then(|| refuse.clone()),
                })
                .clear_ip_transports()
                .bind_addr("[::1]:0")?
                .alpns(vec![ALPN.to_vec(), b"other".to_vec()])
                .bind()
                .await?,
        );
    }
    let a = &eps[0];
    let b = &eps[1];
    let aa = a.bound_sockets()[0];
    let bb = b.bound_sockets()[0];
    let dir = std::env::temp_dir().join(a.id().to_string());
    let client = Node::attach(&dir.join("a"), "a", a.clone())?;
    let server = Node::attach(&dir.join("b"), "b", b.clone())?;
    let udp = UdpSocket::bind("[::1]:0").await?;
    let proxy = udp.local_addr()?;
    let forward = tokio::spawn(async move {
        let mut buf = [0; 65536];
        loop {
            let (n, from) = udp.recv_from(&mut buf).await.unwrap();
            let to = if from == aa {
                bb
            } else if from == bb {
                aa
            } else {
                continue;
            };
            sleep(Duration::from_millis(12)).await;
            udp.send_to(&buf[..n], to).await.unwrap();
        }
    });
    client.set_peers(BTreeMap::from([("b".into(), (b.id(), proxy))]))?;
    let mut pending = b.accept().await.unwrap().accept()?;
    assert_eq!(pending.alpn().await?, ALPN);
    let outbound = rx.recv().await.unwrap().upgrade().unwrap();
    let pending = pending.into_0rtt();

    if early {
        pending.handshake_completed().await?;
    }
    let (other, reverse) = open_direct_route(a, b).await?;
    let id = loop {
        if let Some(path) = outbound
            .paths()
            .iter()
            .find(|p| p.is_selected() && p.id() != PathId::ZERO)
            && pending.rtt(PathId::ZERO).is_none()
            && pending.rtt(path.id()).is_some()
        {
            break path.id();
        }
        sleep(Duration::from_millis(5)).await;
    };
    let conn = pending.handshake_completed().await?;
    forward.abort();
    let router = Router::builder(a.clone())
        .accept(ALPN, client.protocol())
        .spawn();
    assert_eq!(conn.remote_id(), a.id());
    assert_eq!(outbound.remote_id(), b.id());
    assert_eq!(conn.paths().is_empty(), !early);
    server.set_peers(BTreeMap::from([("a".into(), (a.id(), aa))]))?;
    let protocol = server.protocol();
    let link = conn.clone();
    tokio::spawn(async move { protocol.accept(link).await.unwrap() });
    client.peers(Some(vec![])).await;
    server.peers(Some(vec![])).await;
    for i in 0..3 {
        let c = client.set("topic", "key", &i.to_string())?;
        assert_eq!(server.next("a", "topic", c.version - 1).await?, c);
        let s = server.set("back", "key", &i.to_string())?;
        assert_eq!(client.next("b", "back", s.version - 1).await?, s);
        assert!(conn.close_reason().is_none());
        assert!(outbound.close_reason().is_none());
        assert!(conn.rtt(id).is_some());
        assert!(client.rtts().contains_key("b"));
    }
    if case == Case::Reject {
        timeout(Duration::from_secs(2), rejected.recv())
            .await?
            .unwrap();
        server.set_peers(BTreeMap::from([("a".into(), (a.id(), proxy))]))?;
        assert_no_redial(&mut rejected).await;
        assert!(server.rtts().is_empty());
    } else if !early {
        let recovery = timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("no reverse owner dial")
            .unwrap()
            .upgrade()
            .unwrap();
        assert_eq!(recovery.remote_id(), a.id());
        while !server.rtts().contains_key("a") {
            sleep(Duration::from_millis(5)).await;
        }
        assert!(recovery.paths().iter().any(|p| p.is_selected()));
        recovery.close(0u8.into(), b"done");
        while server.rtts().contains_key("a") {
            sleep(Duration::from_millis(5)).await;
        }
    }
    assert_no_redial(&mut rx).await;
    let c = client.set("topic", "key", "still live")?;
    assert_eq!(server.next("a", "topic", c.version - 1).await?, c);
    assert!(conn.close_reason().is_none());
    assert!(outbound.close_reason().is_none());
    let back = server.set("back", "key", "still live")?;
    assert_eq!(client.next("b", "back", back.version - 1).await?, back);
    assert!(other.close_reason().is_none());
    assert!(reverse.close_reason().is_none());
    server.set_peers(BTreeMap::new())?;
    assert!(server.peers(None).await.is_empty());
    assert!(server.rtts().is_empty());
    router.shutdown().await?;
    drop((client, server));
    std::fs::remove_dir_all(dir)?;
    Ok(())
}

async fn open_direct_route(a: &Endpoint, b: &Endpoint) -> Result<(Connection, Connection)> {
    tokio::try_join!(
        async {
            Ok::<_, anyhow::Error>(
                b.connect(
                    EndpointAddr::new(a.id()).with_ip_addr(a.bound_sockets()[0]),
                    b"other",
                )
                .await?,
            )
        },
        async { Ok::<_, anyhow::Error>(a.accept().await.unwrap().await?) }
    )
}

async fn assert_no_redial<T>(attempts: &mut tokio::sync::mpsc::UnboundedReceiver<T>) {
    assert!(
        timeout(Duration::from_millis(350), attempts.recv())
            .await
            .is_err()
    );
}
