use hyper::Body;
use safecast::TryCastFrom;
use tc_error::{TCError, TCResult};

use crate::{
    http::{ContentType, Format},
    http_client::build_http_request,
};

pub(crate) async fn bootstrap_seed(
    seed: &str,
    txn: &crate::TxnHandle,
    resource: &pathlink::Link,
    identity: &super::Replica,
    issuer: &super::ReplicationIssuer,
) -> TCResult<crate::cluster::BootstrapSession> {
    let txn_id = txn.id();
    let deadline = txn.deadline();
    let seed = super::normalize_peer(seed)?;
    let url = crate::http_client::peer_txn_url(&seed, crate::uri::HOST_ROOT, txn_id)?;
    let requests = issuer
        .bootstrap_requests(txn_id, txn.bearer_expiry(), resource, identity)
        .await?;

    if requests.is_empty() {
        return Err(TCError::bad_gateway("bootstrap has no configured PSK"));
    }
    let mut last_error = None;
    for (nonce, ciphertext) in requests {
        let permit = txn.admit_outbound().await?;
        let encoded = Format::Tbon.body(tc_ir::Scalar::Tuple(vec![
            tc_ir::Scalar::from(tc_value::Value::Bytes(nonce.into())),
            tc_ir::Scalar::from(tc_value::Value::Bytes(ciphertext.into())),
        ]));

        let request = build_http_request(
            hyper::Method::GET,
            url.clone(),
            None,
            Some(ContentType::State(Format::Tbon)),
            encoded,
        )?;

        match txn
            .http_client()
            .request_response(request, deadline, crate::literal::MAX_DEFINITION_BYTES)
            .await
        {
            Ok(response) => {
                let scalar: tc_ir::Scalar = match crate::outbound_http::decode(
                    response,
                    (),
                    deadline,
                    crate::literal::MAX_DEFINITION_BYTES,
                )
                .await
                {
                    Ok(scalar) => scalar,
                    Err(error) => {
                        last_error = Some(error);
                        continue;
                    }
                };

                drop(permit);
                let tc_ir::Scalar::Tuple(response) = scalar else {
                    return Err(TCError::bad_gateway(
                        "bootstrap response was not an encrypted tuple",
                    ));
                };
                let [nonce, ciphertext]: [tc_ir::Scalar; 2] =
                    response.try_into().map_err(|_| {
                        TCError::bad_gateway("bootstrap response must contain nonce and ciphertext")
                    })?;

                let bytes = |value| match tc_value::Value::opt_cast_from(value) {
                    Some(tc_value::Value::Bytes(bytes)) => Ok(bytes),
                    _ => Err(TCError::bad_gateway(
                        "bootstrap encrypted fields must be bytes",
                    )),
                };

                let nonce = bytes(nonce)?;
                let ciphertext = bytes(ciphertext)?;
                match issuer
                    .open_response(seed.clone(), &nonce, &ciphertext)
                    .await
                {
                    Ok(session) => return Ok(session),
                    Err(error) => last_error = Some(error),
                }
            }
            Err(error) => last_error = Some(error),
        }
    }

    Err(last_error.unwrap_or_else(|| TCError::bad_gateway("bootstrap failed")))
}

pub(crate) async fn read_seed_state(
    seed: &str,
    token: &str,
    txn: &crate::TxnHandle,
    target: &pathlink::Link,
    response_bound: usize,
) -> TCResult<crate::State> {
    // Definitions contain scalar declaration references, not allocated collections.
    read_seed::<tc_ir::Scalar>(seed, token, txn, target, (), response_bound)
        .await
        .map(crate::State::from)
}

pub(crate) async fn read_seed_snapshot(
    seed: &str,
    token: &str,
    txn: &crate::TxnHandle,
    target: &pathlink::Link,
    response_bound: usize,
) -> TCResult<crate::State> {
    use tc_collection::StorageContext;

    read_seed(
        seed,
        token,
        txn,
        target,
        txn.subcontext_unique(),
        response_bound,
    )
    .await
}

async fn read_seed<T: destream::de::FromStream>(
    seed: &str,
    token: &str,
    txn: &crate::TxnHandle,
    target: &pathlink::Link,
    context: T::Context,
    response_bound: usize,
) -> TCResult<T> {
    let url = crate::http_client::peer_txn_url(seed, &target.to_string(), txn.id())?;
    let _permit = txn.admit_outbound().await?;
    let request = build_http_request(
        hyper::Method::GET,
        url,
        Some(format!("Bearer {token}")),
        None,
        Body::empty(),
    )?;

    let response = txn
        .http_client()
        .request_response(request, txn.deadline(), response_bound)
        .await?;

    crate::outbound_http::decode(response, context, txn.deadline(), response_bound).await
}
