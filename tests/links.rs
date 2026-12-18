mod support;

use anyhow::{Context, Result};
use std::{collections::BTreeMap, time::Duration};
use support::{
    accepting, cut_frame, endpoint, finish, frame, pin, receive, request, requested, route,
    scratch, subscribe, target,
};
use tokio::time::timeout;
use waypost::{ALPN, Change, Node};

#[tokio::test]
async fn withdrawal_closes_both_directions_before_cursor_reply() -> Result<()> {
    timeout(Duration::from_secs(10), async {
        let a = accepting().await?;
        let b = accepting().await?;
        let dir = scratch("withdraw");
        let node = Node::attach(&dir, "a", a.clone())?;
        let router = route(&a, &node);
        node.set_peers(BTreeMap::from([("b".into(), pin(&b))]))?;
        let outgoing = b.accept().await.unwrap().await?;
        let _unanswered = requested(&outgoing).await?;
        let incoming = b.connect(target(&a), ALPN).await?;
        let _pending = request(&incoming).await?;
        assert!(node.peers(None).await.is_empty());
        node.set_peers(BTreeMap::new())?;
        timeout(Duration::from_secs(2), async {
            tokio::join!(incoming.closed(), outgoing.closed());
        })
        .await
        .context("withdrawal left a silent owner link open")?;
        router.shutdown().await?;
        std::fs::remove_dir_all(dir)?;
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn late_batch_then_fin_keeps_the_other_subscription() -> Result<()> {
    timeout(Duration::from_secs(10), async {
        let a = endpoint().await?;
        let b = endpoint().await?;
        let dir = scratch("overlap");
        let node = Node::attach_key(&dir, "a", a.clone(), "probe", "k")?;
        let router = route(&a, &node);
        // The node's own dials fail. Only b's streams count.
        let peers = BTreeMap::from([("b".to_string(), (b.id(), "127.0.0.1:1".parse()?))]);
        node.set_peers(peers.clone())?;
        let v = |version: u64, value: &str| Change {
            owner: "b".into(),
            topic: "probe".into(),
            key: "k".into(),
            version,
            value: value.into(),
            deleted: false,
        };

        let (old, mut old_tx, old_rx, _) = subscribe(&b, &a).await?;
        frame(&mut old_tx, None).await?;
        assert_eq!(node.peers(Some(vec![])).await, ["b"]);
        let (new, mut new_tx, mut new_rx, _) = subscribe(&b, &a).await?;
        frame(&mut new_tx, None).await?;
        frame(&mut new_tx, Some(&v(1, "v"))).await?;
        node.next("b", "probe", 0).await?;

        // The older stream ends in the middle of a frame.
        frame(&mut old_tx, None).await?;
        let delayed = v(2, "final");
        cut_frame(&mut old_tx, &delayed).await?;
        finish(old_tx, old_rx).await;
        assert_eq!(node.peers(None).await, ["b"]);
        assert!(node.rtts().contains_key("b"));
        assert_eq!(node.get("b", "probe", "k")?, Some(v(1, "v")));

        // Another key is refused from the owner and from this node alike.
        let (_stray, mut stray_tx, stray_rx, _) = subscribe(&b, &a).await?;
        let mut unrelated = v(2, "final");
        unrelated.key = "extra".into();
        frame(&mut stray_tx, Some(&unrelated)).await?;
        finish(stray_tx, stray_rx).await;
        assert_eq!(node.get("b", "probe", "extra")?, None);
        assert!(node.set("other", "k", "extra").is_err());

        // Withdrawing the pin closes the surviving stream, and it stays
        // closed when the same pin returns.
        old.close(0u8.into(), b"done");
        node.set_peers(BTreeMap::new())?;
        assert!(node.rtts().is_empty());
        node.set_peers(peers)?;
        node.set("probe", "k", "after")?;
        assert!(receive(&mut new_rx).await.is_err());
        new.closed().await;

        // The returning pin is a new admission: nothing is resumed.
        let (fresh, mut fresh_tx, mut fresh_rx, cursor) = subscribe(&b, &a).await?;
        assert_eq!(cursor, 0);
        frame(&mut fresh_tx, None).await?;
        frame(&mut fresh_tx, Some(&delayed)).await?;
        assert_eq!(node.next("b", "probe", 1).await?, delayed);
        assert_eq!(receive(&mut fresh_rx).await?.value, "after");
        assert_eq!(node.peers(Some(vec![])).await, ["b"]);
        fresh.close(0u8.into(), b"done");
        router.shutdown().await?;
        std::fs::remove_dir_all(dir)?;
        Ok(())
    })
    .await?
}
