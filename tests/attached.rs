use anyhow::Result;
use iroh::{
    Endpoint, EndpointAddr, EndpointId, SecretKey,
    endpoint::{Connection, RecvStream, SendStream, presets},
    protocol::{AcceptError, ProtocolHandler, Router},
};
use std::{collections::BTreeMap, net::SocketAddr, time::Duration};
use waypost::{ALPN, Change, Node};

type Owned = (EndpointId, Option<u64>, Option<Change>);

fn seen(owned: &Owned) -> (EndpointId, Option<Change>) {
    (owned.0, owned.2.clone())
}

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
        reader.set("reply", "state", "done")?;
        assert_eq!(owner.next("b", "reply", 0).await?.value, "done");
        owner.set_peers(BTreeMap::new())?;
        tx.write_all(b"ping").await?;
        tx.finish()?;
        assert_eq!(rx.read_to_end(4).await?, b"ping");
        for (_, _, _, router) in peers {
            router.shutdown().await?;
        }
        std::fs::remove_dir_all(dir)?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn replacing_a_pin_closes_pending_and_live_links() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(8), async {
        let endpoint = || {
            Endpoint::builder(presets::Minimal)
                .clear_ip_transports()
                .bind_addr("127.0.0.1:0")
                .unwrap()
                .bind()
        };
        let host = endpoint().await?;
        let peer = endpoint().await?;
        let dir = std::env::temp_dir().join(host.id().to_string());
        let original = Node::attach(&dir, "host", host.clone())?;
        original.set("public", "item", "saved")?;
        drop(original);
        assert!(Node::attach_key(&dir, "host", host.clone(), "other", "item").is_err());
        let node = Node::attach_key(&dir, "host", host.clone(), "public", "item")?;
        let router = Router::builder(host.clone())
            .accept(ALPN, node.protocol())
            .spawn();
        let roster = |id| BTreeMap::from([("peer".into(), (id, peer.bound_sockets()[0]))]);
        node.set_peers(roster(peer.id()))?;
        let target = EndpointAddr::new(host.id()).with_ip_addr(host.bound_sockets()[0]);
        let mut held = Vec::new();
        for ready in [true, true, false] {
            let link = peer.connect(target.clone(), ALPN).await?;
            let (mut tx, mut rx) = link.open_bi().await?;
            tx.write_all(&[3]).await?;
            rx.read_exact(&mut [0; 8]).await?;
            if ready {
                tx.write_all(&[0; 12]).await?;
                rx.read_exact(&mut [0; 4]).await?;
            }
            held.push((link, tx, rx));
        }
        assert_eq!(node.peers(Some(vec![])).await, ["peer"]);
        node.set_peers(roster(SecretKey::generate().public()))?;
        assert!(node.peers(None).await.is_empty());
        for (link, _, _) in held {
            link.closed().await;
        }
        router.shutdown().await?;
        drop(node);
        std::fs::remove_dir_all(dir)?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn watch_replaces_pins_and_replays_the_last_offline_write() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(12), async {
        let dir = std::env::temp_dir().join(format!("watch-{}", SecretKey::generate().public()));
        let mut nodes = Vec::new();
        for (i, name) in ["reader", "owner", "owner"].into_iter().enumerate() {
            let ep = Endpoint::builder(presets::Minimal)
                .clear_ip_transports()
                .bind_addr("127.0.0.1:0")?
                .bind()
                .await?;
            let node = Node::attach(&dir.join(i.to_string()), name, ep.clone())?;
            let pin = (ep.id(), ep.bound_sockets()[0]);
            let router = Router::builder(ep).accept(ALPN, node.protocol()).spawn();
            nodes.push((node, pin, router));
        }
        let [(reader, r, _), (old, a, _), (new, b, _)] = nodes.as_slice() else {
            unreachable!()
        };
        let peers = |pin| BTreeMap::from([("owner".into(), pin)]);
        let publish = |node: &Node, value: &str| {
            node.replace("app", &BTreeMap::from([("state".into(), value.into())]))
        };
        old.set_peers(BTreeMap::from([("reader".into(), *r)]))?;
        publish(old, "first")?;
        publish(old, "second")?;
        reader.set_peers(peers(*a))?;
        let initial = reader.next("owner", "app", 1).await?;
        let (rev, view) = reader.watch_key("app", "state", None).await?;
        assert_eq!(seen(&view["owner"]), (a.0, Some(initial)));
        reader.set_peers(peers(*b))?;
        let (rev, view) = reader.watch_key("app", "state", Some(rev)).await?;
        assert_eq!(seen(&view["owner"]), (b.0, None));
        let fresh = publish(new, "new")?.remove(0);
        new.set_peers(BTreeMap::from([("reader".into(), *r)]))?;
        let (rev, view) = reader.watch_key("app", "state", Some(rev)).await?;
        assert_eq!(seen(&view["owner"]), (b.0, Some(fresh)));
        reader.set_peers(BTreeMap::new())?;
        new.set_peers(BTreeMap::new())?;
        let last = publish(new, "last")?.remove(0);
        reader.set_peers(peers(*b))?;
        let (_, offline) = reader.watch_key("app", "state", None).await?;
        assert_eq!(seen(&offline["owner"]), (b.0, None));
        new.set_peers(BTreeMap::from([("reader".into(), *r)]))?;
        reader.next("owner", "app", 1).await?;
        let (next, view) = reader.watch_key("app", "state", Some(rev)).await?;
        assert!(next > rev + 1);
        assert_eq!(seen(&view["owner"]), (b.0, Some(last)));
        reader.set_peers(BTreeMap::from([("different".into(), *b)]))?;
        let (_, view) = reader.watch_key("app", "state", Some(next)).await?;
        assert_eq!(view["different"], (b.0, None, None));
        reader.set_peers(peers(*b))?;
        let deleted = new.replace("app", &BTreeMap::new())?.remove(0);
        reader.next("owner", "app", deleted.version - 1).await?;
        let (_, view) = reader.watch_key("app", "state", None).await?;
        assert!(deleted.deleted);
        assert_eq!(seen(&view["owner"]), (b.0, Some(deleted)));
        for (_, _, router) in nodes {
            router.shutdown().await?;
        }
        std::fs::remove_dir_all(dir)?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

async fn bind(key: SecretKey) -> Result<Endpoint> {
    Ok(Endpoint::builder(presets::Minimal)
        .secret_key(key)
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0")?
        .bind()
        .await?)
}

// Act as the owner's side of one subscription. Returns the reader's cursor.
async fn subscribe(
    owner: &Endpoint,
    reader: &Endpoint,
) -> Result<(Connection, SendStream, RecvStream, u64)> {
    let target = EndpointAddr::new(reader.id()).with_ip_addr(reader.bound_sockets()[0]);
    let conn = owner.connect(target, ALPN).await?;
    let (mut tx, mut rx) = conn.open_bi().await?;
    tx.write_all(&[3]).await?;
    let mut cursor = [0; 8];
    rx.read_exact(&mut cursor).await?;
    tx.write_all(&[0; 8]).await?;
    Ok((conn, tx, rx, u64::from_be_bytes(cursor)))
}

async fn frame(tx: &mut SendStream, change: Option<&Change>) -> Result<()> {
    let bytes = change
        .map(serde_json::to_vec)
        .transpose()?
        .unwrap_or_default();
    tx.write_all(&(bytes.len() as u32).to_be_bytes()).await?;
    tx.write_all(&bytes).await?;
    Ok(())
}

// End one subscription and wait until the reader has dropped it.
async fn finish(mut tx: SendStream, mut rx: RecvStream) {
    tx.finish().unwrap();
    let _ = rx.read_to_end(1 << 10).await;
}

async fn until(
    node: &Node,
    mut rev: Option<u64>,
    done: impl Fn(&Owned) -> bool,
) -> Result<(u64, Owned)> {
    loop {
        let (next, view) = node.watch_key("app", "state", rev).await?;
        if done(&view["owner"]) {
            return Ok((next, view["owner"].clone()));
        }
        rev = Some(next);
    }
}

// Polls once, so no real wait.
async fn quiet(node: &Node, rev: u64) -> bool {
    tokio::time::timeout(Duration::ZERO, node.watch_key("app", "state", Some(rev)))
        .await
        .is_err()
}

#[tokio::test]
async fn watch_names_the_newest_caught_up_subscription() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(12), async {
        let key = SecretKey::generate();
        let mut ep = bind(key.clone()).await?;
        let owner = bind(SecretKey::generate()).await?;
        let dir = std::env::temp_dir().join(format!("links-{}", ep.id()));
        let start = |ep: &Endpoint| -> Result<(Node, Router)> {
            let node = Node::attach_key(&dir, "reader", ep.clone(), "app", "state")?;
            let router = Router::builder(ep.clone())
                .accept(ALPN, node.protocol())
                .spawn();
            Ok((node, router))
        };
        let (mut reader, mut router) = start(&ep)?;
        // The reader's own dials fail. Only the owner's streams count.
        let pin = (owner.id(), "127.0.0.1:1".parse()?);
        let peers = BTreeMap::from([("owner".to_string(), pin)]);
        reader.set_peers(peers.clone())?;
        let v = |version: u64| Change {
            owner: "owner".into(),
            topic: "app".into(),
            key: "state".into(),
            version,
            value: format!("v{version}"),
            deleted: false,
        };
        let (rev, view) = reader.watch_key("app", "state", None).await?;
        assert_eq!(view["owner"], (owner.id(), None, None));
        assert_eq!(view["reader"].1, None);

        // A stream that dies before it catches up commits whole frames only
        // and never names a subscription.
        let (conn, mut tx, _rx, cursor) = subscribe(&owner, &ep).await?;
        assert_eq!(cursor, 0);
        frame(&mut tx, Some(&v(1))).await?;
        let partial = serde_json::to_vec(&v(2))?;
        tx.write_all(&(partial.len() as u32).to_be_bytes()).await?;
        tx.write_all(&partial[..partial.len() - 1]).await?;
        let (rev, cut) = until(&reader, Some(rev), |o| o.2.is_some()).await?;
        assert_eq!(cut, (owner.id(), None, Some(v(1))));
        conn.close(0u8.into(), b"cut");

        // The next stream resumes after the last whole frame.
        let (_c1, mut tx1, rx1, cursor) = subscribe(&owner, &ep).await?;
        assert_eq!(cursor, 1);
        frame(&mut tx1, Some(&v(2))).await?;
        frame(&mut tx1, None).await?;
        let (rev, first) = until(&reader, Some(rev), |o| o.1.is_some()).await?;
        assert_eq!(first.2, Some(v(2)));
        let s1 = first.1;

        // Idle frames and an unchanged roster wake nothing.
        reader.set_peers(peers.clone())?;
        assert!(quiet(&reader, rev).await);
        frame(&mut tx1, None).await?;
        frame(&mut tx1, Some(&v(3))).await?;
        let (next, view) = reader.watch_key("app", "state", Some(rev)).await?;
        assert_eq!(next, rev + 1);
        assert_eq!(view["owner"], (owner.id(), s1, Some(v(3))));
        frame(&mut tx1, None).await?;

        // An overlapping stream that catches up wakes and becomes newest.
        let (_c2, mut tx2, rx2, _) = subscribe(&owner, &ep).await?;
        frame(&mut tx2, None).await?;
        let (rev, second) = until(&reader, Some(next), |o| o.1 != s1).await?;
        assert!(second.1 > s1);
        let (_c3, mut tx3, rx3, _) = subscribe(&owner, &ep).await?;
        frame(&mut tx3, None).await?;
        let (rev, third) = until(&reader, Some(rev), |o| o.1 != second.1).await?;
        assert!(third.1 > second.1);

        // A late close of an older stream changes nothing.
        finish(tx1, rx1).await;
        assert!(quiet(&reader, rev).await);
        // Closing the newest falls back, and the final close leaves the
        // observation without a subscription.
        finish(tx3, rx3).await;
        let (rev, view) = reader.watch_key("app", "state", Some(rev)).await?;
        assert_eq!(view["owner"].1, second.1);
        finish(tx2, rx2).await;
        let (rev, view) = reader.watch_key("app", "state", Some(rev)).await?;
        assert_eq!(view["owner"], (owner.id(), None, Some(v(3))));

        // A rekey wakes without a new value.
        let other = SecretKey::generate().public();
        reader.set_peers(BTreeMap::from([("owner".into(), (other, pin.1))]))?;
        let (_, view) = reader.watch_key("app", "state", Some(rev)).await?;
        assert_eq!(view["owner"], (other, None, None));

        // Re-adding the same pin is a new admission.
        reader.set_peers(BTreeMap::new())?;
        reader.set_peers(peers.clone())?;
        let (rev, view) = reader.watch_key("app", "state", None).await?;
        assert_eq!(view["owner"], (owner.id(), None, None));
        let (c4, mut tx4, _rx4, cursor) = subscribe(&owner, &ep).await?;
        assert_eq!(cursor, 0);
        frame(&mut tx4, Some(&v(4))).await?;
        frame(&mut tx4, None).await?;
        let (_, readded) = until(&reader, Some(rev), |o| o.1.is_some()).await?;
        assert!(readded.1 > third.1);
        assert_eq!(readded.2, Some(v(4)));

        // A pinned restart keeps no observation or subscription.
        c4.close(0u8.into(), b"restart");
        router.shutdown().await?;
        drop(reader);
        ep = bind(key).await?;
        (reader, router) = start(&ep)?;
        reader.set_peers(peers)?;
        let (rev, view) = reader.watch_key("app", "state", None).await?;
        assert_eq!(view["owner"], (owner.id(), None, None));
        let (c5, mut tx5, _rx5, cursor) = subscribe(&owner, &ep).await?;
        assert_eq!(cursor, 0);
        frame(&mut tx5, Some(&v(5))).await?;
        frame(&mut tx5, None).await?;
        let (_, restarted) = until(&reader, Some(rev), |o| o.1.is_some()).await?;
        assert_eq!(restarted.2, Some(v(5)));
        c5.close(0u8.into(), b"done");
        router.shutdown().await?;
        owner.close().await;
        drop(reader);
        std::fs::remove_dir_all(dir)?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}
