use anyhow::Result;
use iroh::SecretKey;
use std::{collections::BTreeMap, net::UdpSocket, time::Duration};
use waypost::Node;

#[tokio::test]
async fn owners() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(15), async {
        let dir = std::env::temp_dir().join(format!("owners-{}", SecretKey::generate().public()));
        let akey = SecretKey::generate();
        let bkey = SecretKey::generate();
        let addr = || UdpSocket::bind("[::1]:0").unwrap().local_addr().unwrap();
        let aa = addr();
        let ab = addr();
        let a = Node::bind(&dir.join("a"), "a", akey.clone(), aa).await?;
        let b = Node::bind(&dir.join("b"), "b", bkey.clone(), ab).await?;
        assert_eq!(a.changes("disk", None).await?, (vec![], vec![]));
        let empty = BTreeMap::new();
        tokio::select! {
            biased;
            _ = a.changes("disk", &empty) => panic!("unchanged membership must wait"),
            _ = std::future::ready(()) => {}
        }
        let bs = BTreeMap::from([("b".into(), (bkey.public(), ab))]);
        a.set_peers(bs.clone())?;
        b.set_peers(BTreeMap::from([("a".into(), (akey.public(), aa))]))?;
        a.publish("cpu", "1")?;
        b.publish("cpu", "2")?;
        let (x, y) = tokio::try_join!(a.next("b", "cpu", 0), b.next("a", "cpu", 0))?;
        a.peers(Some(Vec::new())).await;
        assert!(a.rtts()["b"] > Duration::ZERO);
        assert_eq!((x.value.as_str(), y.value.as_str()), ("2", "1"));
        let mut extended = bs.clone();
        extended.insert("offline".into(), (SecretKey::generate().public(), addr()));
        a.set_peers(extended)?;
        assert_eq!(a.peers(None).await, ["b"]);
        a.set_peers(bs.clone())?;
        assert_eq!(a.peers(None).await, ["b"]);
        a.set_peers(BTreeMap::new())?;
        assert!(a.rtts().is_empty());
        assert!(a.snapshot("b", "cpu").is_err());
        let memory = b.publish("memory", "100")?;
        b.publish("cpu", "3")?;
        let disk = b.publish("disk", "200")?;
        assert_eq!(b.publish("memory", "100")?, memory);
        let cpu = b.publish("cpu", "4")?;
        a.set_peers(bs)?;
        // Seeing the last write means we saw every intervening topic,
        // even if an intermediate value for cpu was skipped.
        assert_eq!(a.next("b", "cpu", cpu.version - 1).await?, cpu);
        assert_eq!(a.snapshot("b", "memory")?, Some(memory));
        assert_eq!(a.snapshot("b", "disk")?, Some(disk.clone()));
        let (_, rows) = a.changes("disk", &BTreeMap::new()).await?;
        assert_eq!(rows, [disk]);
        assert_eq!(a.changes("disk", None).await?.1, rows);
        drop(a);
        drop(b);
        std::fs::remove_dir_all(dir)?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}
