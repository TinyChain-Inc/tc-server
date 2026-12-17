use destream::de::FromStream;
use futures::TryStreamExt;
use tc_error::{ErrorKind, Pressure, PressureReason, TCError, TCResult};

use crate::{
    http::{ContentType, Format},
    http_body::BoundedBody,
};

pub(crate) async fn decode<T>(
    response: hyper::Response<hyper::Body>,
    context: T::Context,
    deadline: crate::Deadline,
    bound: usize,
) -> TCResult<T>
where
    T: FromStream,
{
    decode_with(response, deadline, bound, async move |format, body| {
        format.decode(context, body).await
    })
    .await
}

async fn decode_with<T>(
    response: hyper::Response<hyper::Body>,
    deadline: crate::Deadline,
    bound: usize,
    decode: impl AsyncFnOnce(Format, &mut BoundedBody<hyper::Body>) -> std::io::Result<T>,
) -> TCResult<T> {
    let Some(ContentType::State(format)) = ContentType::from_headers(response.headers()) else {
        return Err(TCError::bad_gateway("unsupported response content type"));
    };

    deadline.check()?;
    let mut body = BoundedBody::new(response.into_body(), bound);
    let result = deadline.wait(decode(format, &mut body)).await?;
    if body.exceeded() {
        return Err(TCError::payload_too_large(
            format!("HTTP body exceeds the {bound}-byte limit"),
            Pressure::new("/host/resource/http/body", PressureReason::QuotaExceeded),
        ));
    }

    let value = result.map_err(|error| {
        TCError::bad_gateway(format!("invalid {} response: {error}", format.media_type()))
    })?;

    deadline.check()?;
    Ok(value)
}

pub(crate) async fn mutation(
    response: hyper::Response<hyper::Body>,
    installation: Option<pathlink::Label>,
    deadline: crate::Deadline,
    bound: usize,
) -> TCResult<()> {
    if installation.is_some() {
        return acknowledge(response, deadline).await;
    }

    if response.status() != hyper::StatusCode::OK {
        return Err(TCError::bad_gateway(format!(
            "expected HTTP 200, got {}",
            response.status()
        )));
    }

    decode(response, (), deadline, bound).await
}

/// Installations and transaction decisions both complete without a result.
pub(crate) async fn acknowledge(
    response: hyper::Response<hyper::Body>,
    deadline: crate::Deadline,
) -> TCResult<()> {
    if response.status() != hyper::StatusCode::NO_CONTENT {
        return Err(TCError::bad_gateway(format!(
            "expected HTTP 204, got {}",
            response.status()
        )));
    }

    deadline.check()?;
    let mut body = response.into_body();
    deadline
        .run(async {
            while let Some(chunk) = body.try_next().await.map_err(TCError::bad_gateway)? {
                if !chunk.is_empty() {
                    return Err(TCError::bad_gateway("expected an empty response body"));
                }
            }

            deadline.check()
        })
        .await
}

pub(crate) async fn check_status(
    response: hyper::Response<hyper::Body>,
    deadline: crate::Deadline,
    bound: usize,
    upload_complete: bool,
) -> TCResult<hyper::Response<hyper::Body>> {
    use hyper::StatusCode;

    match response.status() {
        StatusCode::OK | StatusCode::CREATED | StatusCode::NO_CONTENT => Ok(response),
        status if status.is_client_error() || status.is_server_error() => {
            // An early rejection can arrive while the upload is still open.
            // Read its error value without waiting for Hyper to make the connection reusable.
            let error = decode_with(
                response,
                deadline,
                bound,
                async |format, body| match format {
                    _ if upload_complete => format.decode((), body).await,
                    Format::Json => {
                        let body = body.map_err(destream::de::Error::custom);
                        TCError::from_stream((), &mut destream_json::de::Decoder::from_stream(body))
                            .await
                            .map_err(std::io::Error::other)
                    }
                    Format::Tbon => {
                        let body = body.map_err(destream::de::Error::custom);
                        TCError::from_stream((), &mut tbon::de::Decoder::from_stream(body))
                            .await
                            .map_err(std::io::Error::other)
                    }
                },
            )
            .await;

            let protected = match status {
                StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
                    Some(ErrorKind::Timeout)
                }
                StatusCode::CONFLICT => Some(ErrorKind::Conflict),
                StatusCode::PAYLOAD_TOO_LARGE => Some(ErrorKind::PayloadTooLarge),
                StatusCode::TOO_MANY_REQUESTS => Some(ErrorKind::TooManyRequests),
                StatusCode::SERVICE_UNAVAILABLE => Some(ErrorKind::Unavailable),
                _ => None,
            };

            let classified = match (protected, error) {
                (Some(kind), Ok(error)) if error.code() == kind => error,
                (Some(kind), Ok(error) | Err(error)) => {
                    TCError::new(kind, format!("peer returned HTTP {status}")).consume(error)
                }
                (None, Ok(error) | Err(error)) => error,
            };

            Err(classified)
        }
        status => Err(TCError::bad_gateway(format!(
            "unexpected HTTP status {status}"
        ))),
    }
}

#[cfg(test)]
#[path = "../tests/support/outbound_http.rs"]
mod tests;
