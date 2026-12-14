use anyhow::{Context, Result};
use iroh::{
    Endpoint, EndpointAddr, SecretKey,
    endpoint::{Connection, presets},
};
use std::time::Duration;
use tokio::time::timeout;
use waypost_readers::Protocol;

const ALPN: &[u8] = b"example/rpc/1";
const READER: Protocol = Protocol(b"example/read/1");

async fn endpoints() -> Result<(Endpoint, Endpoint)> {
    let bind = || async {
        Ok::<_, anyhow::Error>(
            Endpoint::builder(presets::Minimal)
                .clear_ip_transports()
                .bind_addr("127.0.0.1:0")?
                .alpns(vec![ALPN.to_vec()])
                .bind()
                .await?,
        )
    };
    tokio::try_join!(bind(), bind())
}

async fn connect((reader, server): &(Endpoint, Endpoint)) -> Result<(Connection, Connection)> {
    let addr = EndpointAddr::new(server.id()).with_ip_addr(server.bound_sockets()[0]);
    let (a, b) = tokio::join!(reader.connect(addr, ALPN), async {
        server
            .accept()
            .await
            .context("closed")?
            .await
            .context("accept")
    });
    Ok((a?, b?))
}

const LIMIT: Duration = Duration::from_secs(2);

#[tokio::test]
async fn proof_leaves_the_request_on_the_stream() -> Result<()> {
    let endpoints = endpoints().await?;
    let (reader, host) = connect(&endpoints).await?;
    let key = SecretKey::generate();
    let (mut send, _recv) = reader.open_bi().await?;
    send.write_all(&READER.proof(&reader, &key)?).await?;
    send.write_all(b"request").await?;
    send.finish()?;

    let (id, _reply, mut request) = READER
        .accept(&host, LIMIT)
        .await
        .context("proof rejected")?;
    assert_eq!(id, key.public());
    assert_ne!(id, host.remote_id());
    assert_eq!(request.read_to_end(7).await?, b"request");
    Ok(())
}

async fn assert_rejected(reader: &Connection, host: &Connection, proof: &[u8]) -> Result<()> {
    let (mut send, _recv) = reader.open_bi().await?;
    send.write_all(proof).await?;
    send.finish()?;
    assert!(READER.accept(host, LIMIT).await.is_none());
    Ok(())
}

#[tokio::test]
async fn proof_is_bound_to_the_connection_and_protocol_and_must_be_complete() -> Result<()> {
    let endpoints = endpoints().await?;
    let key = SecretKey::generate();
    let (reader, host) = connect(&endpoints).await?;
    let proof = READER.proof(&reader, &key)?;
    let (other, other_host) = connect(&endpoints).await?;
    assert_rejected(&other, &other_host, &proof).await?;

    let wrong_label = Protocol(b"example/read/2").proof(&reader, &key)?;
    assert_rejected(&reader, &host, &wrong_label).await?;

    let (reader, host) = connect(&endpoints).await?;
    let proof = READER.proof(&reader, &key)?;
    assert_rejected(&reader, &host, &proof[..95]).await
}

#[tokio::test]
async fn deadline_covers_waiting_for_a_stream_and_an_unfinished_proof() -> Result<()> {
    let endpoints = endpoints().await?;
    let (reader, host) = connect(&endpoints).await?;
    assert!(
        timeout(LIMIT, READER.accept(&host, Duration::ZERO))
            .await?
            .is_none()
    );

    let (mut send, _recv) = reader.open_bi().await?;
    let proof = READER.proof(&reader, &SecretKey::generate())?;
    send.write_all(&proof[..95]).await?;
    assert!(
        timeout(LIMIT, READER.accept(&host, Duration::from_millis(100)))
            .await?
            .is_none()
    );
    Ok(())
}
