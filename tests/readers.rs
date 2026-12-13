use anyhow::{Context, Result};
use iroh::{
    Endpoint, EndpointAddr, SecretKey,
    endpoint::{Connection, presets},
};
use std::{collections::BTreeMap, time::Duration};
use tokio::sync::{oneshot, watch};
use tokio::time::{Instant, timeout};
use waypost::readers::{Grant, Protocol, Visitor};

const READER: Protocol = Protocol(b"example/read/1");

async fn endpoints() -> Result<(Endpoint, Endpoint)> {
    let bind = || async {
        Ok::<_, anyhow::Error>(
            Endpoint::builder(presets::Minimal)
                .clear_ip_transports()
                .bind_addr("127.0.0.1:0")?
                .alpns(vec![READER.0.to_vec()])
                .bind()
                .await?,
        )
    };
    tokio::try_join!(bind(), bind())
}

async fn connect((reader, server): &(Endpoint, Endpoint)) -> Result<(Connection, Connection)> {
    let addr = EndpointAddr::new(server.id()).with_ip_addr(server.bound_sockets()[0]);
    let (a, b) = tokio::join!(reader.connect(addr, READER.0), async {
        server
            .accept()
            .await
            .context("closed")?
            .await
            .context("accept")
    });
    Ok((a?, b?))
}

async fn authenticate(a: &Connection, b: &Connection, proof: &[u8]) -> Result<Option<Visitor>> {
    let (mut send, _recv) = a.open_bi().await?;
    send.write_all(proof).await?;
    send.finish()?;
    Ok(READER
        .accept(b, Duration::from_secs(2))
        .await
        .map(|(visitor, _, _)| visitor))
}

#[tokio::test]
async fn admission_follows_the_proved_client_and_ends_on_withdrawal() -> Result<()> {
    timeout(Duration::from_secs(12), async {
        let endpoints = endpoints().await?;
        let (a, b) = connect(&endpoints).await?;
        let key = SecretKey::generate();
        let proof = READER.proof(&a, &key)?;
        let visitor = authenticate(&a, &b, &proof).await?.context("no visitor")?;
        assert_eq!(visitor.id(), key.public());
        assert_ne!(visitor.id(), b.remote_id());
        let (c, d) = connect(&endpoints).await?;
        assert!(authenticate(&c, &d, &proof).await?.is_none());

        let (policy, records) = watch::channel(BTreeMap::new());
        let lookup = |row: &BTreeMap<_, _>, id| row.get(&id).copied().map(Grant::Held);
        assert!(
            visitor
                .read(records.clone(), lookup, async |_| ())
                .await
                .is_none()
        );
        policy.send_replace(BTreeMap::from([(key.public(), 1u64)]));
        assert_eq!(
            visitor
                .read(records.clone(), lookup, async |scope| *scope)
                .await,
            Some(1)
        );

        let (opened, opening) = oneshot::channel();
        let reading = visitor.read(records.clone(), lookup, async move |_| {
            let _ = opened.send(());
            std::future::pending::<()>().await
        });
        let (answer, ()) = tokio::join!(reading, async {
            opening.await.unwrap();
            policy.send_replace(BTreeMap::new());
        });
        assert!(answer.is_none());
        let expired = Instant::now();
        assert!(
            visitor
                .read(
                    records.clone(),
                    |_, _| Some(Grant::Until(expired, ())),
                    async |_| ()
                )
                .await
                .is_none()
        );
        drop(policy);
        assert!(
            visitor
                .read(records, |_, _| Some(Grant::Held(())), async |_| ())
                .await
                .is_none()
        );
        Ok::<_, anyhow::Error>(())
    })
    .await?
}
