use destream::{de, en};
use get_size::GetSize;
use pathlink::Link;
use safecast::TryCastFrom;
use tc_error::{Pressure, PressureReason, TCError, TCResult};
use tc_ir::Scalar;

pub(crate) const MAX_DEFINITION_BYTES: usize = 1024 * 1024;

/// Canonical one-entry application definition shared by transport adapters.
#[derive(Clone, Debug)]
pub struct Definition(pub Link, pub Scalar);

impl Definition {
    /// Admit an already constructed native definition by its retained size.
    pub fn into_state(self, limit: usize) -> TCResult<crate::State> {
        if self.0.get_size().saturating_add(self.1.get_size()) > limit {
            return Err(body_too_large(limit));
        }

        Ok(self.into())
    }
}

pub(crate) fn body_too_large(limit: usize) -> TCError {
    TCError::payload_too_large(
        format!("request body exceeds the {limit}-byte limit"),
        Pressure::new("/host/resource/request/body", PressureReason::QuotaExceeded),
    )
}

impl<Txn: tc_collection::StorageContext> From<Definition> for tc_state::State<Txn> {
    fn from(definition: Definition) -> Self {
        Self::from(Scalar::from(definition))
    }
}

impl From<Definition> for Scalar {
    fn from(Definition(identity, definition): Definition) -> Self {
        Self::Tuple(vec![tc_value::Value::from(identity).into(), definition])
    }
}

/// Construct the native installation value for an uploaded WASM Library.
pub fn wasm_installation<Txn: tc_collection::StorageContext>(
    bytes: std::sync::Arc<[u8]>,
) -> TCResult<tc_state::State<Txn>> {
    if bytes.is_empty() {
        return Err(TCError::bad_request("empty WASM Library"));
    }

    Ok(tc_state::State::from(vec![
        tc_state::State::default(),
        tc_state::State::from(tc_value::Value::from(bytes)),
    ]))
}

impl de::FromStream for Definition {
    type Context = ();

    async fn from_stream<D: de::Decoder>(_context: (), decoder: &mut D) -> Result<Self, D::Error> {
        struct Visitor;

        impl de::Visitor for Visitor {
            type Value = Definition;

            fn expecting() -> &'static str {
                "one application URI mapped to its definition"
            }

            async fn visit_map<A: de::MapAccess>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let identity = map
                    .next_key::<Link>(())
                    .await?
                    .ok_or_else(|| de::Error::custom("empty application definition"))?;

                let definition = map.next_value(()).await?;
                if map.next_key::<de::IgnoredAny>(()).await?.is_some() {
                    return Err(de::Error::custom(
                        "an application definition must contain exactly one URI",
                    ));
                }
                Ok(Definition(identity, definition))
            }
        }

        decoder.decode_map(Visitor).await
    }
}

impl<'en> en::IntoStream<'en> for Definition {
    fn into_stream<E: en::Encoder<'en>>(self, encoder: E) -> Result<E::Ok, E::Error> {
        encoder.collect_map([(self.0, self.1)])
    }
}

impl<'en> en::ToStream<'en> for Definition {
    fn to_stream<E: en::Encoder<'en>>(&'en self, encoder: E) -> Result<E::Ok, E::Error> {
        encoder.collect_map([(&self.0, &self.1)])
    }
}

impl TryFrom<(Scalar, crate::State)> for Definition {
    type Error = TCError;

    fn try_from((key, value): (Scalar, crate::State)) -> TCResult<Self> {
        let Some(tc_value::Value::Link(identity)) = tc_value::Value::opt_cast_from(key) else {
            return Err(TCError::bad_request(
                "application installation requires its identity as the PUT key",
            ));
        };

        let value = Scalar::try_cast_from(value, |state| {
            TCError::bad_request(format!("expected a scalar value, found {state:?}"))
        })?;

        Ok(Self(identity, value))
    }
}

#[cfg(test)]
#[path = "../tests/support/literal.rs"]
mod tests;
