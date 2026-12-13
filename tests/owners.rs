use anyhow::Result;
use iroh::SecretKey;
use std::{collections::BTreeMap, net::UdpSocket, time::Duration};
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
        assert!(a.view("b", "load", 0).is_err());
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
        let view = a.view("b", "disk", 0)?.unwrap();
        assert_eq!(
            view.entries,
            BTreeMap::from([("root".into(), "200".into())])
        );
        b.delete("disk", "root")?;
        assert!(a.next("b", "disk", view.version).await?.deleted);
        assert!(
            a.view("b", "disk", view.version)?
                .unwrap()
                .entries
                .is_empty()
        );
        let disk = b.set("disk", "root", "200")?;
        a.next("b", "disk", disk.version - 1).await?;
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

        let before = b.view("a", "containers", 0)?.unwrap();
        assert_eq!(before.entries.len(), 3);
        assert!(b.view("a", "containers", before.version)?.is_none());

        let inspected = BTreeMap::from([
            ("web".into(), Some("down".into())),
            ("cache".into(), None),
            ("new".into(), None),
        ]);
        let second = a.observe("containers", &inspected)?;
        assert!(a.observe("containers", &inspected)?.is_empty());
        assert_eq!(a.get("a", "containers", "cache")?.unwrap().value, "up");
        assert!(a.get("a", "containers", "new")?.is_none());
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
        let fresh = b.view("a", "containers", before.version)?.unwrap();
        assert_eq!(fresh.entries, entries(&[("cache", "up"), ("web", "down")]));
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
        let mut current = c.changes("containers", 0, None).await?;
        while current.changes.len() < 2 {
            c.changes("containers", current.cursor, Some(&current.members))
                .await?;
            current = c.changes("containers", 0, None).await?;
        }
        let current: Vec<_> = current
            .changes
            .iter()
            .map(|c| (c.key.as_str(), c.value.as_str()))
            .collect();
        assert_eq!(current, [("cache", "up"), ("web", "down")]);
        let restored = entries(&[("db", "")]);
        a.replace("containers", &restored)?;
        assert!(a.replace("containers", &restored)?.is_empty());
        assert_eq!(
            a.view("a", "containers", fresh.version)?.unwrap().entries,
            restored
        );
        drop(nodes);
        std::fs::remove_dir_all(dir)?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}
