use bytes::Bytes;
use futures::stream;
use tc_error::{TCError, TCResult};
use tc_value::Value;
use url::form_urlencoded;

use super::Request;

pub(crate) async fn public_key_actor(req: &Request) -> TCResult<String> {
    let query = req.uri().query().unwrap_or("");
    let key = form_urlencoded::parse(query.as_bytes())
        .into_owned()
        .find(|(key, _)| key.eq_ignore_ascii_case("key"))
        .map(|(_, value)| value)
        .ok_or_else(|| TCError::bad_request("missing key query parameter"))?;

    match destream_json::try_decode::<_, _, Value>(
        (),
        stream::iter([Ok::<Bytes, std::io::Error>(Bytes::from(key.into_bytes()))]),
    )
    .await
    {
        Ok(tc_value::Value::String(actor_id)) => Ok(actor_id),
        _ => Err(TCError::bad_request("invalid key query parameter")),
    }
}
