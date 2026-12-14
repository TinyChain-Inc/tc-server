use std::io;

use bytes::Bytes;
use futures::stream::{self, BoxStream, TryStreamExt};
use tc_error::TCResult;

use super::{Body, ContentType, Format, Response, header};
use crate::State;

type ResponseStream = BoxStream<'static, io::Result<Bytes>>;

/// Project a native result at the HTTP boundary.
pub(crate) async fn native_state_response(
    state: State,
    request: crate::BoundRequest,
    format: Format,
) -> TCResult<Response> {
    let view = request.txn().view(state, request.deadline()).await?;
    let stream = request_stream(format.encode(view), request);
    Ok(stream_response(stream, format))
}

pub(super) fn stream_response(stream: ResponseStream, format: Format) -> Response {
    let mut response = Response::new(Body::wrap_stream(stream));
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, ContentType::State(format).into());

    response
}

fn request_stream(stream: ResponseStream, request: crate::BoundRequest) -> ResponseStream {
    let deadline = request.deadline();
    Box::pin(stream::try_unfold(
        (stream, request),
        move |(mut stream, request)| async move {
            request.txn().check_active().map_err(io::Error::other)?;
            deadline.check().map_err(io::Error::other)?;

            let next = deadline.wait(stream.try_next()).await;
            request.txn().check_active().map_err(io::Error::other)?;
            deadline.check().map_err(io::Error::other)?;

            let next = next.map_err(io::Error::other)??;
            Ok(next.map(|bytes| (bytes, (stream, request))))
        },
    ))
}

#[cfg(test)]
#[path = "../../tests/support/http_body.rs"]
mod tests;
