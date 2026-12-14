use std::io;

use bytes::Bytes;
use futures::stream::{self, BoxStream, TryStreamExt};
use tc_error::TCResult;

use crate::{BoundResponse, Deadline};
use super::{Body, ContentType, Format, Response, header};

type ResponseStream = BoxStream<'static, io::Result<Bytes>>;

/// Project a native result at the HTTP boundary.
pub(crate) async fn native_state_response(
    response: BoundResponse,
    format: Format,
) -> TCResult<Response> {
    let view = response.into_view().await?;
    let deadline = view.deadline();
    let (view, check_active) = view.into_wire();

    Ok(stream_response(
        format.encode(view),
        format,
        deadline,
        check_active,
    ))
}

pub(super) fn stream_response(
    stream: ResponseStream,
    format: Format,
    deadline: Deadline,
    check_active: impl Fn() -> TCResult<()> + Send + 'static,
) -> Response {
    let stream = stream::try_unfold(
        (stream, check_active),
        move |(mut stream, check_active)| async move {
            check_active()
                .and_then(|()| deadline.check())
                .map_err(io::Error::other)?;

            let next = deadline.wait(stream.try_next()).await;
            check_active()
                .and_then(|()| deadline.check())
                .map_err(io::Error::other)?;

            let next = next.map_err(io::Error::other)??;
            Ok::<_, io::Error>(next.map(|bytes| (bytes, (stream, check_active))))
        },
    );

    let mut response = Response::new(Body::wrap_stream(stream));
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, ContentType::State(format).into());

    response
}

#[cfg(test)]
#[path = "../../tests/support/http_body.rs"]
mod tests;
