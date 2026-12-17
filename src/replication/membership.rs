use std::sync::Arc;

use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
#[cfg(feature = "http-client")]
use destream::de::{self, Error as _};
use safecast::TryCastFrom;
use tc_error::{TCError, TCResult};
use tc_value::Value;

use crate::State;

#[derive(Clone)]
pub struct Replica {
    endpoint: String,
    host: pathlink::Link,
    actor_id: String,
    key: Arc<rjwt::VerifyingKey>,
}

impl std::fmt::Debug for Replica {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Replica")
            .field("endpoint", &self.endpoint)
            .field("host", &self.host)
            .field("actor_id", &self.actor_id)
            .finish_non_exhaustive()
    }
}

impl PartialEq for Replica {
    fn eq(&self, other: &Self) -> bool {
        self.endpoint == other.endpoint
            && self.host == other.host
            && self.actor_id == other.actor_id
            && self.key.alg() == other.key.alg()
            && self.key.to_bytes() == other.key.to_bytes()
    }
}

impl Eq for Replica {}

impl Replica {
    pub fn new(
        endpoint: String,
        host: pathlink::Link,
        actor_id: String,
        key: rjwt::VerifyingKey,
    ) -> TCResult<Self> {
        if host.host().is_none() && host.path().is_empty()
            || actor_id.trim().is_empty()
            || actor_id.trim() != actor_id
        {
            return Err(TCError::bad_request("invalid replica identity"));
        }

        Ok(Self {
            endpoint: super::normalize_peer(&endpoint)?,
            host,
            actor_id,
            key: Arc::new(key),
        })
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn host(&self) -> &pathlink::Link {
        &self.host
    }

    pub fn actor_id(&self) -> &str {
        &self.actor_id
    }

    pub fn verifying_key(&self) -> &rjwt::VerifyingKey {
        &self.key
    }

    pub(super) fn from_wire(
        endpoint: String,
        host: String,
        actor_id: String,
        algorithm: String,
        public_key_b64: String,
    ) -> TCResult<Self> {
        let host = host.parse().map_err(TCError::bad_request)?;
        let algorithm = algorithm.parse().map_err(TCError::bad_request)?;
        let key = BASE64
            .decode(&public_key_b64)
            .map_err(TCError::bad_request)?;

        let key =
            crate::auth::verifying_key_from_bytes(algorithm, &key).map_err(TCError::bad_request)?;

        Self::new(endpoint, host, actor_id, key)
    }

    pub(crate) fn from_put(endpoint: String, value: State) -> TCResult<(Self, [u8; 32])> {
        let [host, actor, algorithm, key, hash] = fields(value)?;
        let replica = Self::from_wire(
            endpoint,
            string(host)?,
            string(actor)?,
            string(algorithm)?,
            string(key)?,
        )?;

        let hash = super::parse_state_hash(&string(hash)?)
            .ok_or_else(|| TCError::bad_request("invalid replica state hash"))?;

        Ok((replica, hash))
    }

    fn identity(&self) -> impl Iterator<Item = State> {
        [
            self.host.to_string(),
            self.actor_id.clone(),
            self.key.alg().name().to_string(),
            BASE64.encode(self.key.to_bytes()),
        ]
        .into_iter()
        .map(|field| State::from(Value::from(field)))
    }

    pub(crate) fn put_state(&self, hash: [u8; 32]) -> State {
        State::Tuple(
            self.identity()
                .chain([Value::from(hex::encode(hash)).into()])
                .collect(),
        )
    }

    #[cfg(feature = "http-client")]
    fn from_fields([endpoint, host, actor, algorithm, key]: [Value; 5]) -> TCResult<Self> {
        Self::from_wire(
            string(endpoint)?,
            string(host)?,
            string(actor)?,
            string(algorithm)?,
            string(key)?,
        )
    }
}

impl From<&Replica> for State {
    fn from(replica: &Replica) -> Self {
        let endpoint = State::from(Value::from(replica.endpoint.clone()));
        State::Tuple(
            std::iter::once(endpoint)
                .chain(replica.identity())
                .collect(),
        )
    }
}

#[cfg(feature = "http-client")]
impl de::FromStream for Replica {
    type Context = ();

    async fn from_stream<D: de::Decoder>((): (), decoder: &mut D) -> Result<Self, D::Error> {
        // Decode TinyChain strings so strings which look like links keep their type.
        let fields = <[Value; 5]>::from_stream((), decoder).await?;
        Self::from_fields(fields).map_err(D::Error::custom)
    }
}

fn fields(value: State) -> TCResult<[Value; 5]> {
    let Some(Value::Tuple(fields)) = Value::opt_cast_from(value) else {
        return Err(TCError::bad_request("expected a replica tuple"));
    };

    fields
        .try_into()
        .map_err(|_| TCError::bad_request("expected five replica fields"))
}

fn string(value: Value) -> TCResult<String> {
    match value {
        Value::String(value) => Ok(value),
        _ => Err(TCError::bad_request(
            "replica record fields must be strings",
        )),
    }
}
