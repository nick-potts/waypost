use anyhow::Result;
use iroh::{
    Endpoint, EndpointAddr, SecretKey,
    endpoint::{BeforeConnectOutcome, EndpointHooks, presets},
};
use std::{collections::BTreeMap, net::UdpSocket, sync::Mutex, time::Duration};
use waypost::Node;

fn addr() -> std::net::SocketAddr {
    UdpSocket::bind("[::1]:0").unwrap().local_addr().unwrap()
}

#[tokio::test]
async fn owners() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(15), async {
        let dir = std::env::temp_dir().join(format!("owners-{}", SecretKey::generate().public()));
        let akey = SecretKey::generate();
        let bkey = SecretKey::generate();
        let aa = addr();
        let ab = addr();
        let a = Node::bind(&dir.join("a"), "a", akey.clone(), aa).await?;
        let b = Node::bind(&dir.join("b"), "b", bkey.clone(), ab).await?;
        let bs = BTreeMap::from([("b".into(), (bkey.public(), ab))]);
        a.set_peers(bs.clone())?;
        b.set_peers(BTreeMap::from([("a".into(), (akey.public(), aa))]))?;
        a.set("load", "cpu", "1")?;
        b.set("load", "cpu", "2")?;
        let (x, y) = tokio::try_join!(a.next("b", "load", 0), b.next("a", "load", 0))?;
        a.peers(Some(Vec::new())).await;
        assert!(a.rtts()["b"] > Duration::ZERO);
        assert_eq!((x.value.as_str(), y.value.as_str()), ("2", "1"));
        a.set_peers(BTreeMap::new())?;
        assert!(a.rtts().is_empty());
        assert!(a.get("b", "load", "cpu").is_err());
        let memory = b.set("load", "memory", "100")?;
        b.set("load", "cpu", "3")?;
        let disk = b.set("disk", "root", "200")?;
        let cpu = b.set("load", "cpu", "4")?;
        // An identical value keeps its version, so nothing new is sent.
        assert_eq!(b.set("load", "cpu", "4")?, cpu);
        a.set_peers(bs)?;
        // Seeing the last write means we saw every earlier one.
        assert_eq!(a.next("b", "load", cpu.version - 1).await?, cpu);
        assert_eq!(a.get("b", "load", "memory")?, Some(memory));
        assert_eq!(a.get("b", "disk", "root")?, Some(disk.clone()));
        let snapshot = a.changes("disk", 0, None).await?;
        assert_eq!(snapshot.changes, [disk]);
        assert_eq!(snapshot.members, ["a", "b"]);
        drop(a);
        drop(b);
        std::fs::remove_dir_all(dir)?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn replace_sends_only_what_changed() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(15), async {
        let dir = std::env::temp_dir().join(format!("replace-{}", SecretKey::generate().public()));
        let keys = [
            SecretKey::generate(),
            SecretKey::generate(),
            SecretKey::generate(),
        ];
        let addrs = [addr(), addr(), addr()];
        let names = ["a", "b", "c"];
        let mut nodes = Vec::new();
        for i in 0..3 {
            nodes.push(Node::bind(&dir.join(names[i]), names[i], keys[i].clone(), addrs[i]).await?);
        }
        let roster = |n: usize| {
            (0..n)
                .map(|i| (names[i].to_string(), (keys[i].public(), addrs[i])))
                .collect::<BTreeMap<_, _>>()
        };
        let (a, b, c) = (&nodes[0], &nodes[1], &nodes[2]);
        a.set_peers(roster(2))?;
        b.set_peers(roster(2))?;
        let entries = |pairs: &[(&str, &str)]| {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<BTreeMap<_, _>>()
        };
        let first = a.replace(
            "containers",
            &entries(&[("web", "up"), ("db", "up"), ("cache", "up")]),
        )?;
        assert_eq!(first.len(), 3);
        let mut seen = b.changes("containers", 0, None).await?;
        while seen.changes.len() < 3 {
            let more = b
                .changes("containers", seen.cursor, Some(&seen.members))
                .await?;
            seen.changes.extend(more.changes);
            seen.cursor = more.cursor;
        }

        // One changed and one removed key travel. The unchanged key does not.
        let second = a.replace("containers", &entries(&[("web", "down"), ("cache", "up")]))?;
        assert_eq!(second.len(), 2);
        assert!(second.iter().any(|c| c.key == "db" && c.deleted));
        let mut got = Vec::new();
        let mut cursor = seen.cursor;
        while got.len() < 2 {
            let more = b.changes("containers", cursor, Some(&seen.members)).await?;
            cursor = more.cursor;
            got.extend(more.changes);
        }
        got.sort_by_key(|c| c.key.clone());
        assert_eq!(got, {
            let mut s = second.clone();
            s.sort_by_key(|c| c.key.clone());
            s
        });
        assert_eq!(b.get("a", "containers", "db")?, None);
        assert!(
            a.replace("containers", &entries(&[("web", "down"), ("cache", "up")]))?
                .is_empty()
        );

        // Admitting a third machine keeps the existing link, and the
        // newcomer gets the current entries without deletions.
        assert_eq!(b.peers(None).await, ["a"]);
        b.set_peers(roster(3))?;
        assert_eq!(b.peers(None).await, ["a"]);
        a.set_peers(roster(3))?;
        c.set_peers(roster(3))?;
        let members = seen.members.clone();
        let joined = b.changes("containers", cursor, Some(&members)).await?;
        assert_eq!(joined.members, ["a", "b", "c"]);
        // Entries travel in version order, so the last one brings the rest.
        let last = second.iter().map(|c| c.version).max().unwrap();
        c.next("a", "containers", last - 1).await?;
        let current = c.changes("containers", 0, None).await?.changes;
        let current: Vec<_> = current
            .iter()
            .map(|c| (c.key.as_str(), c.value.as_str()))
            .collect();
        assert_eq!(current, [("cache", "up"), ("web", "down")]);
        drop(nodes);
        std::fs::remove_dir_all(dir)?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}
#[tokio::test]
async fn one_writer_per_owner_directory() -> Result<()> {
    let key = SecretKey::generate();
    let dir = std::env::temp_dir().join(format!("writer-{}", key.public()));
    let first = Node::bind(&dir, "a", key.clone(), addr()).await?;
    let owner = first.clone();
    drop(first);
    let error = Node::bind(&dir, "a", key.clone(), addr())
        .await
        .err()
        .expect("two writers");
    assert!(matches!(
        error.downcast_ref::<std::fs::TryLockError>(),
        Some(std::fs::TryLockError::WouldBlock)
    ));
    drop(owner);
    for (name, other) in [("b", key.clone()), ("a", SecretKey::generate())] {
        let error = Node::bind(&dir, name, other, addr())
            .await
            .err()
            .expect("changed owner");
        assert_eq!(
            error.downcast::<std::io::Error>()?.kind(),
            std::io::ErrorKind::InvalidData
        );
    }
    let owner = Node::bind(&dir, "a", key.clone(), addr()).await?;
    let saved = owner.set("load", "cpu", "1")?;
    drop(owner);
    let reopened = Node::bind(&dir, "a", key, addr()).await?;
    assert_eq!(reopened.get("a", "load", "cpu")?, Some(saved));
    drop(reopened);
    std::fs::remove_dir_all(dir)?;
    Ok(())
}

#[tokio::test]
async fn a_full_frame_must_leave_the_key_withdrawable() -> Result<()> {
    let identity = SecretKey::generate();
    let dir = std::env::temp_dir().join(format!("frame-{}", identity.public()));
    let owner = "a\"";
    let topic = "jobs\n";
    let node = Node::bind(&dir, owner, identity.clone(), addr()).await?;
    let old = node.set(topic, "old", "running")?;
    let mut deletion = waypost::Change {
        owner: owner.into(),
        topic: topic.into(),
        key: "key\\".into(),
        version: i64::MAX as u64,
        deleted: true,
        value: String::new(),
    };
    let padding = (4 << 20) - serde_json::to_vec(&deletion)?.len();
    deletion.key.push_str(&"x".repeat(padding));
    let key = deletion.key;
    // The omission of "old" and the small insert precede the bad key.
    let bad = BTreeMap::from([
        ("first".into(), "new".into()),
        (format!("{key}x"), String::new()),
    ]);
    assert!(node.replace(topic, &bad).is_err());
    let snapshot = node.changes(topic, 0, None).await?;
    assert_eq!(snapshot.cursor, 1);
    assert_eq!(snapshot.changes, [old]);
    drop(node);
    let node = Node::bind(&dir, owner, identity, addr()).await?;
    assert_eq!(node.changes(topic, 0, None).await?, snapshot);
    let saved = node.set(topic, &key, "")?;
    assert_eq!(saved.version, 2);
    assert!(node.delete(topic, &key)?.unwrap().deleted);
    drop(node);
    std::fs::remove_dir_all(dir)?;
    Ok(())
}

// A dial in flight must not keep a dropped node's directory locked.
#[tokio::test]
async fn dropping_a_node_during_a_dial_releases_its_directory() -> Result<()> {
    #[derive(Debug)]
    struct DialStarted(Mutex<Option<tokio::sync::oneshot::Sender<()>>>);
    impl EndpointHooks for DialStarted {
        async fn before_connect(&self, _: &EndpointAddr, alpn: &[u8]) -> BeforeConnectOutcome {
            if alpn == waypost::ALPN
                && let Some(started) = self.0.lock().unwrap().take()
            {
                let _ = started.send(());
            }
            BeforeConnectOutcome::Accept
        }
    }
    let (started, dialling) = tokio::sync::oneshot::channel();
    let key = SecretKey::generate();
    let ep = Endpoint::builder(presets::Minimal)
        .secret_key(key.clone())
        .hooks(DialStarted(Mutex::new(Some(started))))
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0")?
        .bind()
        .await?;
    // Nothing answers here, so the dial stays in flight until it times out.
    let silent = UdpSocket::bind("127.0.0.1:0")?;
    let dir = std::env::temp_dir().join(format!("drop-dial-{}", key.public()));
    let node = Node::attach(&dir, "a", ep.clone())?;
    let peer = (SecretKey::generate().public(), silent.local_addr()?);
    node.set_peers(BTreeMap::from([("b".into(), peer)]))?;
    tokio::time::timeout(Duration::from_secs(2), dialling).await??;
    drop(node);
    drop(Node::attach(&dir, "a", ep)?);
    std::fs::remove_dir_all(dir)?;
    Ok(())
}
