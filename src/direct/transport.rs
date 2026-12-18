use crate::ALPN;
use anyhow::Result;
use iroh::{
    Endpoint, EndpointAddr, EndpointId, RelayMode, RelayUrl, SecretKey,
    endpoint::{QuicTransportConfig, presets},
};
use std::{net::SocketAddr, time::Duration};

pub(super) const DIRECTORY_REPLY: Duration = Duration::from_secs(5);

pub(crate) fn transport() -> Result<QuicTransportConfig> {
    Ok(QuicTransportConfig::builder()
        // Every machine holds a link to every other, so keepalives grow with
        // the network. A silent machine still drops out within 15 seconds.
        .max_idle_timeout(Some(Duration::from_secs(15).try_into()?))
        .keep_alive_interval(Duration::from_secs(5))
        .build())
}

// Only the first invitation or a join without an invitation needs a hint.
pub(super) fn bootstrap_relay() -> Result<Option<RelayUrl>> {
    Ok(std::env::var("WAYPOST_RELAY")
        .ok()
        .map(|s| s.parse())
        .transpose()?)
}

pub(crate) fn target(id: EndpointId, addr: SocketAddr, relay: Option<RelayUrl>) -> EndpointAddr {
    let dst = EndpointAddr::new(id).with_ip_addr(addr);
    match relay {
        Some(url) => dst.with_relay_url(url),
        None => dst,
    }
}

pub(crate) async fn endpoint(
    sk: SecretKey,
    bind: SocketAddr,
    relay: Option<RelayUrl>,
) -> Result<Endpoint> {
    let mut builder = Endpoint::builder(presets::Minimal);
    if let Some(url) = relay {
        builder = builder.relay_mode(RelayMode::custom([url]));
    }
    Ok(builder
        .secret_key(sk)
        .clear_ip_transports()
        .bind_addr(bind)?
        .alpns(vec![ALPN.into()])
        .transport_config(transport()?)
        .bind()
        .await?)
}
