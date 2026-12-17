use std::io;

use bytes::Bytes;
use futures::Stream;
use hyper::StatusCode;
use tc_error::{ErrorKind, TCError};

use super::{Body, ContentType, Format, Response, header};

pub(super) fn tc_error_response(err: TCError, format: Format) -> Response {
    let status = match err.code() {
        ErrorKind::BadGateway => StatusCode::BAD_GATEWAY,
        ErrorKind::BadRequest => StatusCode::BAD_REQUEST,
        ErrorKind::Conflict => StatusCode::CONFLICT,
        ErrorKind::MethodNotAllowed => StatusCode::METHOD_NOT_ALLOWED,
        ErrorKind::NotFound => StatusCode::NOT_FOUND,
        ErrorKind::PayloadTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
        ErrorKind::TooManyRequests => StatusCode::TOO_MANY_REQUESTS,
        ErrorKind::Unauthorized => StatusCode::UNAUTHORIZED,
        ErrorKind::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        ErrorKind::Timeout => StatusCode::REQUEST_TIMEOUT,
        ErrorKind::Forbidden => StatusCode::FORBIDDEN,
        ErrorKind::Internal => StatusCode::INTERNAL_SERVER_ERROR,
        ErrorKind::NotImplemented => StatusCode::NOT_IMPLEMENTED,
    };

    let retry_after = err
        .pressure()
        .and_then(|pressure| pressure.retry_after_ms());

    let mut response = stream_response(format.encode(err), format);
    *response.status_mut() = status;
    if let Some(retry_after_ms) = retry_after {
        let seconds = retry_after_ms.div_ceil(1000).max(1);
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, seconds.into());
    }

    response
}

/// Project ordinary values; completed requests have no response body.
pub(crate) async fn request_response(
    response: Option<crate::kernel::BoundResponse>,
    format: Format,
) -> tc_error::TCResult<Response> {
    let Some(response) = response else {
        let mut response = Response::new(Body::empty());
        *response.status_mut() = StatusCode::NO_CONTENT;
        return Ok(response);
    };

    let stream = response.encode(|view| format.encode(view)).await?;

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
