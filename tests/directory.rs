mod support;

use anyhow::Result;
use iroh::{EndpointAddr, EndpointId, SecretKey};
use std::{
    collections::BTreeMap,
    net::{SocketAddr, UdpSocket},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use waypost::{ALPN, Node, direct};

fn addr() -> SocketAddr {
    UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

/// An administrator in `root/admin` and one keyed, invited machine per name
/// in `root/NAME`. The root is short because Unix socket paths must be, and
/// macOS's own temporary directory is not.
fn network(tag: &str, names: &[&str]) -> Result<(PathBuf, BTreeMap<String, EndpointAddr>)> {
    let root = PathBuf::from(format!("/tmp/wp-{tag}-{}", std::process::id()));
    let admin = root.join("admin");
    direct::key(&admin)?;
    let (mut args, mut machines) = (Vec::new(), BTreeMap::new());
    for name in names {
        let (id, addr) = (direct::key(&root.join(name))?, addr());
        args.extend([name.to_string(), id.to_string(), addr.to_string()]);
        args.push("machine".to_string());
        machines.insert(name.to_string(), EndpointAddr::new(id).with_ip_addr(addr));
    }
    let invite = direct::invite(&admin, &args)?;
    for name in names {
        std::fs::write(root.join(name).join("invite"), &invite)?;
    }
    Ok((root, machines))
}

/// Admit one more machine and hand the edit to `entry`.
async fn admit_extra(root: &Path, entry: &str) -> Result<direct::Session> {
    let admin = root.join("admin");
    let extra: EndpointId = direct::key(&root.join("extra"))?;
    direct::admit(
        &admin,
        "extra",
        &extra.to_string(),
        &addr().to_string(),
        "machine",
        "",
    )?;
    direct::Session::visit(&admin, entry).await
}

// An edit handed to one machine reaches the others over the owner links
// they already hold, whichever side dialed each link.
#[tokio::test]
async fn an_admission_reaches_every_connected_machine() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(20), async {
        let names = ["m0", "m1", "m2", "m3"];
        let (root, _) = network("spread", &names)?;
        let mut nodes = Vec::new();
        for name in names {
            nodes.push(Node::open(&root.join(name)).await?);
        }
        for node in &nodes {
            let mut peers = node.peers(None).await;
            while peers.len() < names.len() - 1 {
                peers = node.peers(Some(peers)).await;
            }
        }
        let _visit = admit_extra(&root, "m0").await?;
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

// A link counts for directory edits from the moment its subscription is
// asked for, not from when it is listed. Here the edit lands while the
// machine still waits for its peer's cursor.
#[tokio::test]
async fn an_edit_during_the_cursor_exchange_is_still_offered() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (root, machines) = network("setup", &["m0", "m1"])?;
        let m0 = Node::open(&root.join("m0")).await?;
        let (before, _) = m0.assignments(0).await?;
        // m1 is played by hand, with its real key.
        let key: [u8; 32] = std::fs::read(root.join("m1/key"))?.try_into().unwrap();
        let m1 = support::endpoint_with(SecretKey::from_bytes(&key)).await?;
        let link = m1.connect(machines["m0"].clone(), ALPN).await?;
        let (mut tx, _rx, _) = support::request(&link).await?;

        let _visit = admit_extra(&root, "m0").await?;
        let (edited, _) = m0.assignments(before).await?;
        support::reply(&mut tx).await?;
        assert_eq!(support::offered(&link).await?, edited);
        drop(m0);
        std::fs::remove_dir_all(root)?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

// README, "Streams that are already open can keep going". A machine's own
// key can visit while its node is down. The far end knows that key as a
// member, but the visit answers no streams, so nothing may wait on it.
#[tokio::test]
async fn a_visiting_machines_stream_outlives_an_edit() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (root, _) = network("visit", &["m0", "m1"])?;
        let m0 = Node::open(&root.join("m0")).await?;
        let app = tokio::net::UnixListener::bind(root.join("m0/read.sock"))?;
        tokio::spawn(async move {
            let (mut stream, _) = app.accept().await.unwrap();
            let (mut rx, mut tx) = stream.split();
            tokio::io::copy(&mut rx, &mut tx).await
        });
        let visit = direct::Session::visit(&root.join("m1"), "m0").await?;
        let mut stream = visit.dial("m0").await?;
        let mut echo = [0; 4];
        stream.write_all(b"ping").await?;
        stream.read_exact(&mut echo).await?;

        let _spread = admit_extra(&root, "m0").await?;
        let mut members = m0.directory(None).await;
        while !members.contains(&"extra".to_string()) {
            members = m0.directory(Some(members)).await;
        }
        // Longer than a machine waits for a peer to answer a directory stream.
        tokio::time::sleep(Duration::from_secs(6)).await;
        stream.write_all(b"pong").await?;
        stream.read_exact(&mut echo).await?;
        assert_eq!(&echo, b"pong");
        drop(m0);
        std::fs::remove_dir_all(root)?;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}
