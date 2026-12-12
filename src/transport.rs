use super::*;
use iroh::{
    Endpoint, EndpointAddr,
    endpoint::{Connection, RecvStream, SendStream, presets},
};
use std::{sync::Weak, time::Duration};
const ALPN: &[u8] = b"waypost/1";
impl Node {
    pub(super) async fn start(&self) -> Result<()> {
        let ep = Endpoint::builder(presets::Minimal)
            .transport_config(
                iroh::endpoint::QuicTransportConfig::builder()
                    .keep_alive_interval(Duration::from_secs(1))
                    .max_idle_timeout(Some(Duration::from_secs(4).try_into()?))
                    .build(),
            )
            .secret_key(self.0.key.clone())
            .clear_ip_transports()
            .bind_addr(self.0.net.members[self.name()].addr)?
            .alpns(vec![ALPN.into()])
            .bind()
            .await?;
        for name in &self.0.net.neighbours() {
            let m = &self.0.net.members[name];
            let addr = EndpointAddr::new(m.key).with_ip_addr(m.addr);
            let ep = ep.clone();
            let weak = Arc::downgrade(&self.0);
            tokio::spawn(async move {
                while weak.strong_count() > 0 {
                    if let Ok(conn) = ep.connect(addr.clone(), ALPN).await {
                        let _ = exchange(weak.clone(), conn, true).await;
                    }
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
            });
        }
        let weak = Arc::downgrade(&self.0);
        let mut stop = self.0.changes.subscribe();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    changed = stop.changed() => if changed.is_err() {
                        ep.close().await;
                        return
                    },
                    incoming = ep.accept() => {
                        let Some(incoming) = incoming else { return };
                        let weak = weak.clone();
                        tokio::spawn(async move {
                            if let Ok(conn) = incoming.await {
                                let _ = exchange(weak, conn, false).await;
                            }
                        });
                    }
                }
            }
        });
        Ok(())
    }
}
async fn send(s: &mut SendStream, v: &impl Serialize) -> Result<()> {
    let buf = serde_json::to_vec(v)?;
    ensure!(buf.len() <= MAX, "oversize");
    s.write_all(&(buf.len() as u32).to_be_bytes()).await?;
    s.write_all(&buf).await?;
    Ok(())
}
async fn read<T: serde::de::DeserializeOwned>(r: &mut RecvStream) -> Result<T> {
    let mut size = [0; 4];
    r.read_exact(&mut size).await?;
    let len = u32::from_be_bytes(size) as usize;
    ensure!(len <= MAX, "oversize");
    let mut buf = vec![0; len];
    r.read_exact(&mut buf).await?;
    Ok(serde_json::from_slice(&buf)?)
}
async fn exchange(weak: Weak<Inner>, conn: Connection, dial: bool) -> Result<()> {
    let node = || weak.upgrade().ok_or_else(|| anyhow::anyhow!("closed"));
    let (peer, topics) = node()?
        .net
        .members
        .iter()
        .find(|(_, m)| m.key == conn.remote_id())
        .map(|(id, m)| (id.clone(), m.topics.clone()))
        .ok_or_else(|| anyhow::anyhow!("unknown peer"))?;
    let (mut tx, mut rx) = if dial {
        conn.open_bi().await?
    } else {
        conn.accept_bi().await?
    };
    let mut updates = node()?.updates.subscribe();
    let rows: Vec<_> = node()?
        .state
        .lock()
        .unwrap()
        .rows
        .values()
        .filter(|r| topics.contains(&r.change.name))
        .cloned()
        .collect();
    let inventory: Vec<_> = rows.iter().map(|r| (r.slot(), r.change.version)).collect();
    let (_, known) =
        tokio::try_join!(send(&mut tx, &inventory), read::<Vec<(Slot, u64)>>(&mut rx))?;
    let mut known: BTreeMap<_, _> = known.into_iter().collect();
    let outgoing = async {
        let mut initial = rows.into_iter();
        loop {
            let r = match initial.next() {
                Some(r) => r,
                None => {
                    let r = updates.recv().await?;
                    if r.via == Some(conn.remote_id()) {
                        continue;
                    }
                    r
                }
            };
            if topics.contains(&r.change.name)
                && known.get(&r.slot()).copied().unwrap_or(0) < r.change.version
            {
                send(&mut tx, &*r).await?;
                known.insert(r.slot(), r.change.version);
            }
        }
        #[allow(unreachable_code)]
        Ok::<(), anyhow::Error>(())
    };
    let incoming = async {
        loop {
            let mut r: Record = read(&mut rx).await?;
            r.via = Some(conn.remote_id());
            let n = Node(node()?);
            ensure!(
                n.0.net.permits(&r.change.owner, &r.change.name) && topics.contains(&r.change.name),
                "out of scope"
            );
            let mut state = n.0.state.lock().unwrap();
            if state
                .rows
                .get(&r.slot())
                .is_some_and(|old| old.change.version >= r.change.version)
            {
                continue;
            }
            ensure!(r.change.owner != n.name(), "local identity replay");
            r.verify(&n.0.net)?;
            n.commit(&mut state, r)?;
        }
        #[allow(unreachable_code)]
        Ok::<(), anyhow::Error>(())
    };
    node()?
        .links
        .send_modify(|peers| *peers.entry(peer.clone()).or_default() += 1);
    let result = tokio::select! {r=outgoing=>r,r=incoming=>r};
    node()?.links.send_modify(|peers| {
        if let Some(count) = peers.get_mut(&peer) {
            *count -= 1;
            if *count == 0 {
                peers.remove(&peer);
            }
        }
    });
    result
}
