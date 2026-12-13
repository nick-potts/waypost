use anyhow::Result;
use std::{net::UdpSocket, time::Duration};
use waypost::{Node, direct};

#[tokio::test]
async fn join_by_invitation_then_remove_and_readmit_a_live_peer() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(15), async {
        let root = std::env::temp_dir().join(format!(
            "directory-{}",
            iroh::SecretKey::generate().public()
        ));
        let admin = root.join("admin");
        direct::key(&admin)?;
        let admit = |name: &str| -> Result<_> {
            let dir = root.join(name);
            let fields = [
                direct::key(&dir)?.to_string(),
                UdpSocket::bind("127.0.0.1:0")?.local_addr()?.to_string(),
                "machine".into(),
            ];
            std::fs::write(
                dir.join("invite"),
                direct::amend(&admin, name, Some(&fields))?,
            )?;
            Ok(fields)
        };
        admit("a")?;
        let a = Node::open(&root.join("a")).await?;
        admit("b")?;
        let b = Node::open(&root.join("b")).await?;
        assert_eq!(a.peers(Some(vec![])).await, ["b"]);
        assert_eq!(b.peers(Some(vec![])).await, ["a"]);

        let c = admit("c")?;
        direct::Session::visit(&admin, "a").await?;
        assert_eq!(b.directory(Some(vec!["a".into()])).await, ["a", "c"]);
        assert_eq!(b.peers(None).await, ["a"]);
        let third = Node::open(&root.join("c")).await?;
        third.publish("status", "online")?;
        assert_eq!(b.next("c", "status", 0).await?.value, "online");

        direct::amend(&admin, "c", None)?;
        direct::Session::visit(&admin, "b").await?;
        assert_eq!(a.directory(Some(vec!["b".into(), "c".into()])).await, ["b"]);
        assert_eq!(b.directory(Some(vec!["a".into(), "c".into()])).await, ["a"]);
        assert!(a.snapshot("c", "status").is_err());
        assert_eq!(a.peers(None).await, ["b"]);

        direct::amend(&admin, "c", Some(&c))?;
        direct::Session::visit(&admin, "a").await?;
        assert_eq!(b.directory(Some(vec!["a".into()])).await, ["a", "c"]);
        let fresh = third.publish("status", "back")?;
        assert_eq!(b.next("c", "status", fresh.version - 1).await?, fresh);
        drop((a, b, third));
        std::fs::remove_dir_all(root)?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}
