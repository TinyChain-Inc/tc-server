use destream::{de, en};
use pathlink::Link;
use safecast::TryCastFrom;
use tc_error::{TCError, TCResult};
use tc_ir::Scalar;

/// Canonical one-entry application definition shared by transport adapters.
#[derive(Clone, Debug)]
pub struct Definition(pub Link, pub Scalar);

impl From<Definition> for crate::State {
    fn from(Definition(identity, definition): Definition) -> Self {
        Self::from(Scalar::from(Definition(identity, definition)))
    }
}

impl From<Definition> for Scalar {
    fn from(Definition(identity, definition): Definition) -> Self {
        Self::Tuple(vec![tc_value::Value::from(identity).into(), definition])
    }
}

/// Construct the native installation value for an uploaded WASM Library.
pub(crate) fn wasm_installation(bytes: std::sync::Arc<[u8]>) -> TCResult<crate::State> {
    if bytes.is_empty() {
        return Err(TCError::bad_request("empty WASM Library"));
    }

    Ok(crate::State::from(vec![
        crate::State::default(),
        crate::State::from(tc_value::Value::from(bytes)),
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

#[cfg(feature = "http-client")]
pub(crate) const MAX_DEFINITION_BYTES: usize = 1024 * 1024;

pub(crate) fn into_put(key: Scalar, value: crate::State) -> TCResult<(Link, Scalar)> {
    let Some(tc_value::Value::Link(identity)) = tc_value::Value::opt_cast_from(key) else {
        return Err(TCError::bad_request(
            "application installation requires its identity as the PUT key",
        ));
    };

    let value = Scalar::try_cast_from(value, |state| {
        TCError::bad_request(format!("expected a scalar value, found {state:?}"))
    })?;
    Ok((identity, value))
}

#[cfg(test)]
#[path = "../tests/support/literal.rs"]
mod tests;
