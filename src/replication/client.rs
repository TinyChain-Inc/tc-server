use tc_error::{TCError, TCResult};

use crate::{
    http::{ContentType, Format},
    http_client::peer_request,
};

pub(crate) async fn bootstrap_seed(
    seed: &str,
    txn: &crate::TxnHandle,
    resource: &pathlink::Link,
    identity: &super::Replica,
    owner: &crate::auth::SignedToken,
    issuer: &super::ReplicationIssuer,
) -> TCResult<(super::Replica, crate::auth::AuthContext, [u8; 32])> {
    let txn_id = txn.id();
    let deadline = txn.deadline();
    let requests = issuer
        .bootstrap_requests(txn_id, owner, resource, identity)
        .await?;

    let mut last_error = None;
    let bound = super::MAX_PEER_RESPONSE_BYTES;
    for request in requests {
        let value = {
            let _permit = txn.admit_outbound().await?;
            let (nonce, ciphertext) = request?;
            let encoded = Format::Tbon.encode(super::encrypted_body(nonce, ciphertext));
            let request = peer_request(
                crate::Method::Get,
                seed,
                crate::uri::HOST_ROOT,
                txn_id,
                None,
                Some((ContentType::State(Format::Tbon), (encoded, None))),
            )?;

            async {
                let response = txn.send_http(request, bound).await?;
                crate::outbound_http::decode(response, (), deadline, bound).await
            }
            .await
        };

        let value = match value {
            Ok(value) => value,
            Err(error) => {
                last_error = Some(error);
                continue;
            }
        };

        let (nonce, ciphertext) = super::encrypted_fields(value).map_err(TCError::bad_gateway)?;
        match issuer
            .open_response(seed.to_owned(), &nonce, &ciphertext)
            .await
        {
            Ok(session) => return Ok(session),
            Err(error) => last_error = Some(error),
        }
    }

    Err(last_error.unwrap_or_else(|| TCError::bad_gateway("bootstrap failed")))
}

pub(crate) async fn read_seed<T: destream::de::FromStream>(
    seed: &str,
    token: &str,
    txn: &crate::TxnHandle,
    target: &pathlink::Link,
    context: T::Context,
    response_bound: usize,
) -> TCResult<T> {
    let _permit = txn.admit_outbound().await?;
    let request = peer_request(
        crate::Method::Get,
        seed,
        &target.to_string(),
        txn.id(),
        Some(token),
        None,
    )?;

    let response = txn.send_http(request, response_bound).await?;

    crate::outbound_http::decode(response, context, txn.deadline(), response_bound).await
}
