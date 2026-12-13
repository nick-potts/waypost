use anyhow::Result;
use iroh::SecretKey;
use std::{net::UdpSocket, time::Duration};
use waypost::{Node, direct};

fn addr() -> String {
    UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string()
}

// An edit handed to one machine reaches the others over the owner links
// they already hold, whichever side dialed each link.
#[tokio::test]
async fn an_admission_reaches_every_connected_machine() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(20), async {
        let root = std::env::temp_dir().join(format!("dir-{}", SecretKey::generate().public()));
        let admin = root.join("admin");
        direct::key(&admin)?;
        let names = ["m0", "m1", "m2", "m3"];
        let mut args = Vec::new();
        for name in names {
            args.extend([
                name.to_string(),
                direct::key(&root.join(name))?.to_string(),
                addr(),
                "machine".to_string(),
            ]);
        }
        let invite = direct::invite(&admin, &args)?;
        let mut nodes = Vec::new();
        for name in names {
            std::fs::write(root.join(name).join("invite"), &invite)?;
            nodes.push(Node::open(&root.join(name)).await?);
        }
        for node in &nodes {
            let mut peers = node.peers(None).await;
            while peers.len() < names.len() - 1 {
                peers = node.peers(Some(peers)).await;
            }
        }
        let extra = direct::key(&root.join("extra"))?.to_string();
        direct::amend(&admin, "extra", Some(&[extra, addr(), "machine".into()]))?;
        let _visit = direct::Session::visit(&admin, "m0").await?;
        for node in &nodes {
            let mut members = node.directory(None).await;
            while members.len() < names.len() {
                members = node.directory(Some(members)).await;
            }
            assert!(members.contains(&"extra".to_string()));
            // The existing links stayed up.
            assert_eq!(node.peers(None).await.len(), names.len() - 1);
        }
        drop(nodes);
        std::fs::remove_dir_all(root)?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}
