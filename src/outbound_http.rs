use destream::de::FromStream;
use futures::TryStreamExt;
use tc_error::{TCError, TCResult};

use crate::{http::ContentType, http_body::BoundedBody};

pub(crate) async fn decode<T>(
    response: hyper::Response<hyper::Body>,
    context: T::Context,
    deadline: crate::Deadline,
    bound: usize,
) -> TCResult<T>
where
    T: FromStream,
{
    let Some(ContentType::State(format)) = ContentType::from_headers(response.headers()) else {
        return Err(TCError::bad_gateway("unsupported response content type"));
    };

    let mut body = BoundedBody::new(response.into_body(), bound, None);
    match deadline.wait(format.decode(context, &mut body)).await? {
        Ok(value) => Ok(value),
        Err(error) => Err(body.take_failure().unwrap_or_else(|| {
            TCError::bad_gateway(format!("invalid {} response: {error}", format.media_type()))
        })),
    }
}

pub(crate) async fn consume(
    response: hyper::Body,
    deadline: crate::Deadline,
    bound: usize,
    require_empty: bool,
) -> TCResult<()> {
    let mut body = BoundedBody::new(response, bound, None);
    let result = deadline
        .wait(async {
            while let Some(chunk) = body.try_next().await? {
                if require_empty && !chunk.is_empty() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "expected an empty response body",
                    ));
                }
            }
            Ok::<_, std::io::Error>(())
        })
        .await?;
    result.map_err(|error| {
        body.take_failure()
            .unwrap_or_else(|| TCError::bad_gateway(error.to_string()))
    })
}

pub(crate) async fn check_status(
    response: hyper::Response<hyper::Body>,
    deadline: crate::Deadline,
    bound: usize,
) -> TCResult<hyper::Response<hyper::Body>> {
    if response.status().is_success() {
        return Ok(response);
    }

    let status = response.status();
    if status.is_redirection() {
        return Err(TCError::bad_gateway(format!(
            "unexpected HTTP redirect {status}"
        )));
    }

    Err(decode(response, (), deadline, bound).await?)
}

#[cfg(test)]
#[path = "../tests/support/outbound_http.rs"]
mod tests;
