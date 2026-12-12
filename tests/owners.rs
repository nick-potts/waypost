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
        let bs = BTreeMap::from([("b".into(), (bkey.public(), ab))]);
        a.set_peers(bs.clone())?;
        b.set_peers(BTreeMap::from([("a".into(), (akey.public(), aa))]))?;
        a.publish("cpu", "1")?;
        b.publish("cpu", "2")?;
        let (x, y) = tokio::try_join!(a.next("b", "cpu", 0), b.next("a", "cpu", 0))?;
        a.peers(Some(Vec::new())).await;
        assert!(a.rtts()["b"] > Duration::ZERO);
        assert_eq!((x.value.as_str(), y.value.as_str()), ("2", "1"));
        a.set_peers(BTreeMap::new())?;
        assert!(a.rtts().is_empty());
        assert!(a.snapshot("b", "cpu").is_err());
        b.publish("cpu", "3")?;
        a.set_peers(bs)?;
        assert_eq!(a.next("b", "cpu", x.version).await?.value, "3");
        drop(a);
        drop(b);
        std::fs::remove_dir_all(dir)?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}
