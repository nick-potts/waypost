use anyhow::Result;
use iroh::{
    Endpoint, EndpointAddr, SecretKey,
    endpoint::{Connection, presets},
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
        assert_eq!(view["owner"], (a.0, Some(initial)));
        reader.set_peers(peers(*b))?;
        let (rev, view) = reader.watch_key("app", "state", Some(rev)).await?;
        assert_eq!(view["owner"], (b.0, None));
        let fresh = publish(new, "new")?.remove(0);
        new.set_peers(BTreeMap::from([("reader".into(), *r)]))?;
        let (rev, view) = reader.watch_key("app", "state", Some(rev)).await?;
        assert_eq!(view["owner"], (b.0, Some(fresh)));
        reader.set_peers(BTreeMap::new())?;
        new.set_peers(BTreeMap::new())?;
        let last = publish(new, "last")?.remove(0);
        reader.set_peers(peers(*b))?;
        let (_, offline) = reader.watch_key("app", "state", None).await?;
        assert_eq!(offline["owner"], (b.0, None));
        new.set_peers(BTreeMap::from([("reader".into(), *r)]))?;
        reader.next("owner", "app", 1).await?;
        let (next, view) = reader.watch_key("app", "state", Some(rev)).await?;
        assert!(next > rev + 1);
        assert_eq!(view["owner"], (b.0, Some(last)));
        reader.set_peers(BTreeMap::from([("different".into(), *b)]))?;
        let (_, view) = reader.watch_key("app", "state", Some(next)).await?;
        assert_eq!(view["different"], (b.0, None));
        reader.set_peers(peers(*b))?;
        let deleted = new.replace("app", &BTreeMap::new())?.remove(0);
        reader.next("owner", "app", deleted.version - 1).await?;
        let (_, view) = reader.watch_key("app", "state", None).await?;
        assert!(deleted.deleted);
        assert_eq!(view["owner"], (b.0, Some(deleted)));
        for (_, _, router) in nodes {
            router.shutdown().await?;
        }
        std::fs::remove_dir_all(dir)?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}
