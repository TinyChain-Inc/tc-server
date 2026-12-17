use std::time::Duration;
#[cfg(feature = "mdns")]
use std::{
    env,
    net::{IpAddr, SocketAddr},
};

#[cfg(feature = "mdns")]
use mdns_sd::{ServiceDaemon, ServiceEvent, ServiceInfo};
use tc_error::{TCError, TCResult};
use tinychain::replication::normalize_peer;

#[cfg(feature = "mdns")]
const SERVICE_TYPE: &str = "_tinychain._tcp.local.";

/// The process-owned mDNS capability.
///
/// `mdns_sd::ServiceDaemon` is a handle to a background thread. Keeping that
/// handle here makes discovery and advertisement share one daemon whose
/// lifetime is bounded by the server, as opposed to detaching a new daemon for
/// each operation.
#[cfg(feature = "mdns")]
pub(crate) struct MdnsService {
    daemon: ServiceDaemon,
}

#[cfg(feature = "mdns")]
impl MdnsService {
    pub(crate) fn new() -> TCResult<Self> {
        let daemon = ServiceDaemon::new().map_err(mdns_error)?;
        Ok(Self { daemon })
    }

    pub(crate) async fn discover(&self, timeout_duration: Duration) -> TCResult<Vec<String>> {
        use tokio::time::{Instant, timeout};

        let receiver = self.daemon.browse(SERVICE_TYPE).map_err(mdns_error)?;
        let deadline = Instant::now() + timeout_duration;
        let mut peers = Vec::new();

        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }

            match timeout(remaining, receiver.recv_async()).await {
                Ok(Ok(ServiceEvent::ServiceResolved(info))) => {
                    let port = info.get_port();
                    for addr in info.get_addresses() {
                        peers.push(SocketAddr::new(*addr, port).to_string());
                    }
                }
                Ok(Ok(_)) => {}
                Ok(Err(cause)) => {
                    self.daemon.stop_browse(SERVICE_TYPE).map_err(mdns_error)?;
                    return Err(TCError::internal(cause.to_string()));
                }
                Err(_) => break,
            }
        }

        self.daemon.stop_browse(SERVICE_TYPE).map_err(mdns_error)?;
        Ok(peers)
    }

    pub(crate) fn advertise(&mut self, instance: &str, ip: IpAddr, port: u16) -> TCResult<()> {
        use std::collections::HashMap;

        let hostname = env::var("TC_HOSTNAME")
            .or_else(|_| env::var("HOSTNAME"))
            .unwrap_or_else(|_| instance.to_string());

        let hostname = if hostname.ends_with(".local.") {
            hostname
        } else if hostname.ends_with(".local") {
            format!("{hostname}.")
        } else {
            format!("{hostname}.local.")
        };

        let service = ServiceInfo::new(
            SERVICE_TYPE,
            instance,
            &hostname,
            ip,
            port,
            HashMap::<String, String>::default(),
        )
        .map_err(mdns_error)?;
        self.daemon.register(service).map_err(mdns_error)?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn daemon(&self) -> ServiceDaemon {
        self.daemon.clone()
    }
}

#[cfg(feature = "mdns")]
impl Drop for MdnsService {
    fn drop(&mut self) {
        let _ = self.daemon.shutdown();
    }
}

#[cfg(feature = "mdns")]
fn mdns_error(cause: impl std::fmt::Display) -> TCError {
    TCError::internal(cause.to_string())
}

pub(crate) async fn discover_k8s_peers(
    dns: &str,
    port: u16,
    timeout: Duration,
) -> TCResult<Vec<String>> {
    let dns = dns.trim();
    if dns.trim_matches('.').is_empty() || port == 0 {
        return Err(TCError::bad_request("invalid Kubernetes discovery address"));
    }

    let addresses = tokio::time::timeout(timeout, tokio::net::lookup_host((dns, port)))
        .await
        .map_err(|_| TCError::bad_gateway("Kubernetes discovery timed out"))?
        .map_err(|cause| TCError::bad_gateway(format!("cannot resolve {dns}: {cause}")))?;

    let peers: Vec<_> = addresses.map(|address| address.to_string()).collect();
    if peers.is_empty() {
        return Err(TCError::bad_gateway(format!("no addresses for {dns}")));
    }

    Ok(peers)
}

/// Compare origins after binding, including the actual port and IPv6 brackets.
pub(crate) fn seed_peers(
    peers: &mut Vec<String>,
    local_origins: &[pathlink::Host],
    scheduled: &mut std::collections::HashSet<String>,
) -> TCResult<Option<String>> {
    if peers.is_empty() {
        return Ok(None);
    }

    let mut origins = local_origins
        .iter()
        .map(|host| normalize_peer(&host.to_string()));

    let local = origins.next().ok_or_else(|| {
        TCError::bad_request("peer bootstrap requires a concrete bind or advertised IP")
    })??;

    scheduled.insert(local.clone());
    for origin in origins {
        scheduled.insert(origin?);
    }

    for peer in peers.iter_mut() {
        *peer = normalize_peer(peer)?;
    }

    peers.retain(|peer| scheduled.insert(peer.clone()));
    Ok((!peers.is_empty()).then_some(local))
}
