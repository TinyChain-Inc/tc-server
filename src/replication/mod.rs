#[cfg(feature = "http-client")]
pub(crate) mod client;
mod crypto;
mod gateway;
mod issuer;
mod membership;

use std::future::Future;

use futures::{StreamExt, TryStreamExt, stream};
use tc_error::{TCError, TCResult};

#[cfg(feature = "http-client")]
pub(crate) use self::client::{bootstrap_seed, read_seed_snapshot, read_seed_state};
pub use self::gateway::{ClusterGateway, LocalClusterGateway};
pub use self::issuer::{ReplicationIssuer, parse_psk_keys};
pub use self::membership::Replica;

pub(crate) const FANOUT_CONCURRENCY: usize = 8;

pub(crate) fn parse_state_hash(value: &str) -> Option<[u8; 32]> {
    let mut hash = [0; 32];
    if value.len() != 2 * hash.len() || value.bytes().any(|byte| byte.is_ascii_uppercase()) {
        return None;
    }

    hex::decode_to_slice(value, &mut hash).ok()?;
    Some(hash)
}

pub fn normalize_peer(peer: &str) -> TCResult<String> {
    let value = if peer.contains("://") {
        peer.to_string()
    } else {
        format!("http://{peer}")
    };

    let url = url::Url::parse(&value)
        .map_err(|error| TCError::bad_request(format!("invalid peer url: {error}")))?;

    let host = url
        .host_str()
        .ok_or_else(|| TCError::bad_request("peer URL missing host"))?;

    Ok(url.port().map_or_else(
        || format!("{}://{host}", url.scheme()),
        |port| format!("{}://{host}:{port}", url.scheme()),
    ))
}

pub fn normalize_replicated_prefix(prefix: &str) -> TCResult<String> {
    let trimmed = prefix.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return Err(TCError::bad_request(
            "trusted installer prefix must not be empty",
        ));
    }

    let supported = trimmed.parse::<pathlink::Link>().ok().is_some_and(|link| {
        crate::uri::split_application_link(&link).is_ok_and(|(_, segments, _)| !segments.is_empty())
    });
    if !supported {
        return Err(TCError::bad_request(format!(
            "trusted installer prefix must start with /lib/, /class/, or /service/: {trimmed}"
        )));
    }

    Ok(trimmed.to_string())
}

pub(crate) async fn forward_write(
    peers: &std::collections::BTreeSet<String>,
    txn: &crate::txn::TxnHandle,
    target: &pathlink::Link,
    key: tc_ir::Scalar,
    value: Option<crate::State>,
    gateway: &dyn ClusterGateway,
) -> TCResult<Fanout> {
    let token = txn
        .raw_token()
        .ok_or_else(|| tc_error::TCError::unauthorized("missing bearer token"))?;

    fanout_attempt(peers, |peer| {
        let (token, key, value) = (&token, &key, &value);
        async move {
            let _permit = txn.admit_outbound().await?;
            Ok(match value {
                Some(value) => {
                    gateway
                        .put(&peer, token, txn, target, key.clone(), value.clone())
                        .await
                }
                None => gateway.delete(&peer, token, txn, target, key.clone()).await,
            })
        }
    })
    .await
}

pub(crate) async fn forward_resource_decision(
    peers: &std::collections::BTreeSet<String>,
    txn: &crate::txn::TxnHandle,
    resource: &pathlink::PathBuf,
    outcome: crate::TransactionOutcome,
    gateway: &dyn ClusterGateway,
) -> TCResult<()> {
    let token = txn
        .raw_token()
        .ok_or_else(|| tc_error::TCError::unauthorized("missing bearer token"))?;

    stream::iter(peers.iter().cloned())
        .map(|peer| {
            let token = &token;
            async move {
                let _permit = txn.admit_outbound().await?;
                gateway
                    .decide_resource(&peer, token, txn, resource, outcome)
                    .await
            }
        })
        .buffer_unordered(FANOUT_CONCURRENCY)
        .try_for_each(|()| std::future::ready(Ok(())))
        .await
}

pub(crate) struct Fanout {
    outcomes: std::collections::BTreeMap<String, TCResult<()>>,
}

impl Fanout {
    pub(crate) fn complete(self) -> TCResult<()> {
        self.partition().2.map_or(Ok(()), Err)
    }

    pub(crate) fn strict_majority(self) -> TCResult<ReplicaEvictions> {
        let replica_count = self.outcomes.len() + 1;
        let (delivered, failed, error) = self.partition();
        match error {
            Some(error) if failure_priority(&error) < 2 || delivered.len() < replica_count / 2 => {
                Err(error)
            }
            _ => Ok(ReplicaEvictions { delivered, failed }),
        }
    }

    fn partition(
        self,
    ) -> (
        std::collections::BTreeSet<String>,
        std::collections::BTreeSet<String>,
        Option<TCError>,
    ) {
        let mut delivered = std::collections::BTreeSet::new();
        let mut failed = std::collections::BTreeSet::new();
        let mut first_error = None;
        for (peer, result) in self.outcomes {
            match result {
                Ok(()) => {
                    delivered.insert(peer);
                }
                Err(error) => {
                    failed.insert(peer);
                    if first_error
                        .as_ref()
                        .is_none_or(|first| failure_priority(&error) < failure_priority(first))
                    {
                        first_error = Some(error);
                    }
                }
            }
        }

        (delivered, failed, first_error)
    }
}

fn failure_priority(error: &TCError) -> u8 {
    use tc_error::ErrorKind::*;

    match error.code() {
        Conflict => 0,
        Timeout | Unavailable | TooManyRequests => 1,
        _ => 2,
    }
}

pub(crate) struct ReplicaEvictions {
    delivered: std::collections::BTreeSet<String>,
    failed: std::collections::BTreeSet<String>,
}

impl ReplicaEvictions {
    pub(crate) fn delivered(&self) -> &std::collections::BTreeSet<String> {
        &self.delivered
    }

    pub(crate) fn failed(&self) -> &std::collections::BTreeSet<String> {
        &self.failed
    }

    pub(crate) fn into_failed(self) -> std::collections::BTreeSet<String> {
        self.failed
    }
}

async fn fanout_attempt<F, Fut>(
    peers: &std::collections::BTreeSet<String>,
    apply: F,
) -> TCResult<Fanout>
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = TCResult<TCResult<()>>>,
{
    let results = stream::iter(peers.iter().cloned().map(|peer| {
        let fut = apply(peer.clone());
        async move { fut.await.map(|result| (peer, result)) }
    }))
    .buffer_unordered(FANOUT_CONCURRENCY)
    .try_collect()
    .await?;

    Ok(Fanout { outcomes: results })
}

#[cfg(test)]
#[path = "../../tests/support/replication.rs"]
mod tests;
