use futures::{Stream, TryStreamExt};
use tc_collection::StorageContext;
use tc_error::{TCError, TCResult};

use super::ContentType;

/// Decode transport representations without selecting or executing an operation.
pub(super) async fn decode_body<Txn: StorageContext>(
    body: impl Stream<Item = hyper::Result<bytes::Bytes>> + Send + Unpin,
    txn: &Txn,
    limit: usize,
    installation: Option<pathlink::Label>,
    content: ContentType,
) -> TCResult<tc_state::State<Txn>> {
    let mut body = crate::http_body::BoundedBody::new(body, limit);
    let result = match (installation, content.for_request(installation)?) {
        (_, ContentType::Wasm) => (&mut body)
            .try_fold(Vec::new(), |mut bytes, chunk| async move {
                bytes.extend_from_slice(&chunk);
                Ok(bytes)
            })
            .await
            .map_err(|error| TCError::bad_request(error.to_string()))
            .and_then(|bytes| crate::wasm_installation(bytes.into())),
        (Some(_), ContentType::State(format)) => format
            .decode::<crate::Definition>((), &mut body)
            .await
            .map(Into::into)
            .map_err(TCError::bad_request),
        (None, ContentType::State(format)) => format
            .decode(txn.clone(), &mut body)
            .await
            .map_err(TCError::bad_request),
    };

    if body.exceeded() {
        Err(crate::literal::body_too_large(limit))
    } else {
        result
    }
}
