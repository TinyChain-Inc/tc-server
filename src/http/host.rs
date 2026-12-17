use bytes::Bytes;
use futures::stream;
use tc_error::{TCError, TCResult};
use url::form_urlencoded;

use super::{Format, Response};
use crate::{Deadline, Kernel, Method, uri};

impl Kernel {
    pub(super) async fn host_response(
        &self,
        method: Method,
        target: &hyper::Uri,
        deadline: Deadline,
        format: Format,
    ) -> TCResult<Option<Response>> {
        let path = target.path();
        if !matches!(
            path,
            uri::HOST_HEALTH | uri::HOST_METRICS | uri::HOST_PUBLIC_KEY
        ) {
            return Ok(None);
        }

        let admission = self.admit_projection(deadline).await?;
        let raw = target
            .path_and_query()
            .map_or(path, |target| target.as_str());

        if uri::split_path_and_txn_id(raw)?.1.is_some() {
            return Err(TCError::bad_request(
                "host inspection does not accept a transaction ID",
            ));
        }

        if method != Method::Get {
            return Err(TCError::method_not_allowed(method, path));
        }

        let value = match path {
            uri::HOST_HEALTH => self.health()?,
            uri::HOST_METRICS => self.resources().metrics(),
            _ => {
                let actor = public_key_actor(target.query().unwrap_or_default()).await?;
                self.public_key(&actor)?
            }
        };

        deadline.check()?;
        let stream = admission.stream(format.encode(value), std::io::Error::other);
        Ok(Some(super::response::stream_response(stream, format)))
    }
}

async fn public_key_actor(query: &str) -> TCResult<String> {
    let mut keys =
        form_urlencoded::parse(query.as_bytes()).filter(|(key, _)| key.eq_ignore_ascii_case("key"));

    let (_, key) = keys
        .next()
        .ok_or_else(|| TCError::bad_request("missing key query parameter"))?;

    if keys.next().is_some() {
        return Err(TCError::bad_request("multiple key query parameters"));
    }

    destream_json::decode((), stream::iter([Bytes::from(key.into_owned())]))
        .await
        .map_err(|_| TCError::bad_request("invalid key query parameter"))
}
