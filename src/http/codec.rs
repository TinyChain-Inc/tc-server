use std::io;

use bytes::Bytes;
use futures::Stream;
use tc_error::TCResult;

use crate::BoundResponse;
use super::{Body, ContentType, Format, Response, header};

/// Project a native result at the HTTP boundary.
pub(crate) async fn native_state_response(
    response: BoundResponse,
    format: Format,
) -> TCResult<Response> {
    let stream = response
        .encode(|view| format.encode(view), io::Error::other)
        .await?;

    Ok(stream_response(stream, format))
}

pub(super) fn stream_response(
    stream: impl Stream<Item = io::Result<Bytes>> + Send + 'static,
    format: Format,
) -> Response {
    let mut response = Response::new(Body::wrap_stream(stream));
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, ContentType::State(format).into());

    response
}

#[cfg(test)]
#[path = "../../tests/support/http_body.rs"]
mod tests;
