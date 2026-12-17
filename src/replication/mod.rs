#[cfg(feature = "http-client")]
pub(crate) mod client;
mod crypto;
mod gateway;
mod issuer;
mod membership;

use std::{collections::BTreeSet, future::Future};

use futures::{TryStreamExt, stream};
use tc_error::{TCError, TCResult};

#[cfg(feature = "http-client")]
pub(crate) use self::client::{bootstrap_seed, read_seed};
pub(crate) use self::issuer::{
    ReplicationIssuer, encrypted_body, encrypted_fields, parse_psk_keys,
};
pub use self::{gateway::ClusterGateway, membership::Replica};

#[cfg(feature = "http-client")]
pub(crate) const MAX_PEER_RESPONSE_BYTES: usize = 1024 * 1024;

const FANOUT_CONCURRENCY: usize = 8;

pub(crate) fn parse_state_hash(value: &str) -> Option<[u8; 32]> {
    let mut hash = [0; 32];
    if value.len() != 2 * hash.len() || value.bytes().any(|byte| byte.is_ascii_uppercase()) {
        return None;
    }

    hex::decode_to_slice(value, &mut hash).ok()?;
    Some(hash)
}

pub fn normalize_peer(peer: &str) -> TCResult<String> {
    Ok(peer_url(peer)?.origin().ascii_serialization())
}

pub(crate) fn peer_url(peer: &str) -> TCResult<url::Url> {
    let origin;
    let peer = if peer.contains("://") {
        peer
    } else {
        origin = format!("http://{peer}");
        &origin
    };

    let url = url::Url::parse(peer)
        .map_err(|error| TCError::bad_request(format!("invalid peer url: {error}")))?;

    if !matches!(url.scheme(), "http" | "https")
        || !url.has_host()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(TCError::bad_request("expected an HTTP(S) replica origin"));
    }

    Ok(url)
}

pub fn normalize_replicated_prefix(prefix: &str) -> TCResult<String> {
    let trimmed = prefix.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return Err(TCError::bad_request(
            "trusted installer prefix must not be empty",
        ));
    }

    let supported = trimmed.parse::<pathlink::Link>().ok().is_some_and(|link| {
        crate::uri::split_application_link(&link).is_ok_and(|(path, _)| path.len() > 1)
    });

    if !supported {
        return Err(TCError::bad_request(format!(
            "trusted installer prefix must start with /lib/, /class/, or /service/: {trimmed}"
        )));
    }

    Ok(trimmed.to_string())
}

pub(crate) async fn forward_write<'a>(
    peers: &'a BTreeSet<String>,
    required: usize,
    txn: &crate::txn::TxnHandle,
    target: &pathlink::Link,
    key: tc_ir::Scalar,
    value: Option<crate::State>,
    gateway: &dyn ClusterGateway,
) -> TCResult<BTreeSet<&'a str>> {
    txn.with_bearer(async |token| {
        failed_writes(peers, required, |peer| {
            let (key, value) = (&key, &value);
            async move {
                let _permit = txn.admit_outbound().await?;
                let send = gateway.write(peer, token, txn, target, key.clone(), value.clone());
                Ok(send.await)
            }
        })
        .await
    })
    .await
}

pub(crate) async fn deliver_all<'a, T: 'a, F: Future<Output = TCResult<()>>>(
    targets: &'a std::collections::BTreeSet<T>,
    deliver: impl Fn(&'a T) -> F,
) -> TCResult<()> {
    let mut deliveries = stream::FuturesUnordered::new();
    for target in targets {
        if deliveries.len() == FANOUT_CONCURRENCY {
            deliveries.try_next().await?;
        }

        deliveries.push(deliver(target));
    }

    while deliveries.try_next().await?.is_some() {}
    Ok(())
}

async fn failed_writes<'a, F, Fut>(
    peers: &'a BTreeSet<String>,
    required: usize,
    apply: F,
) -> TCResult<BTreeSet<&'a str>>
where
    F: Fn(&'a str) -> Fut,
    Fut: Future<Output = TCResult<TCResult<()>>>,
{
    let count = peers.len();
    let mut peers = peers.iter();
    let mut deliveries = stream::FuturesUnordered::new();
    let mut failed = BTreeSet::new();
    let mut first = None;

    loop {
        while deliveries.len() < FANOUT_CONCURRENCY
            && let Some(peer) = peers.next()
        {
            let peer = peer.as_str();
            let write = apply(peer);
            deliveries.push(async move { write.await.map(|result| (peer, result)) });
        }

        let Some((peer, result)) = deliveries.try_next().await? else {
            break;
        };

        if let Err(error) = result {
            failed.insert(peer);
            let rank = (failure_priority(&error), peer);
            if first.as_ref().is_none_or(|(previous, _)| rank < *previous) {
                first = Some((rank, error));
            }
        }
    }

    match first {
        Some(((priority, _), error)) if priority < 2 || count - failed.len() < required => {
            Err(error)
        }
        _ => Ok(failed),
    }
}

fn failure_priority(error: &TCError) -> u8 {
    use tc_error::ErrorKind::*;

    match error.code() {
        Conflict => 0,
        Timeout | Unavailable | TooManyRequests | PayloadTooLarge => 1,
        _ => 2,
    }
}

#[cfg(test)]
#[path = "../../tests/support/replication.rs"]
mod tests;

#[cfg(test)]
pub(crate) use tests::test_replica;
