use std::io;

use bytes::Bytes;
use destream::de;
use futures::stream;
use pathlink::{Link, PathBuf};
use tc_error::{TCError, TCResult};
use tc_ir::{Map, Scalar};

pub(super) struct WasmEntry {
    pub(super) identity: Link,
    pub(super) members: Map<Scalar>,
    pub(super) routes: Vec<RouteBinding>,
}

pub(super) struct RouteBinding {
    pub(super) path: PathBuf,
    pub(super) export: String,
}

impl de::FromStream for RouteBinding {
    type Context = ();

    async fn from_stream<D: de::Decoder>(
        _context: Self::Context,
        decoder: &mut D,
    ) -> Result<Self, D::Error> {
        struct BindingVisitor;

        impl de::Visitor for BindingVisitor {
            type Value = RouteBinding;

            fn expecting() -> &'static str {
                "a WASM route binding"
            }

            async fn visit_map<A: de::MapAccess>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut path = None;
                let mut export = None;
                while let Some(key) = map.next_key::<String>(()).await? {
                    match key.as_str() {
                        "path" if path.is_none() => {
                            path = Some(map.next_value::<String>(()).await?)
                        }
                        "export" if export.is_none() => export = Some(map.next_value(()).await?),
                        _ => {
                            return Err(de::Error::custom(format!(
                                "unknown or duplicate route field {key}"
                            )));
                        }
                    }
                }

                let path: Link = path
                    .ok_or_else(|| de::Error::custom("missing route path"))?
                    .parse()
                    .map_err(de::Error::custom)?;

                if path.host().is_some() || path.path().is_empty() {
                    return Err(de::Error::custom(
                        "a WASM route must be a local nonempty path",
                    ));
                }

                Ok(RouteBinding {
                    path: path.into_path(),
                    export: export.ok_or_else(|| de::Error::custom("missing route export"))?,
                })
            }
        }

        decoder.decode_map(BindingVisitor).await
    }
}

impl de::FromStream for WasmEntry {
    type Context = ();

    async fn from_stream<D: de::Decoder>(
        _context: Self::Context,
        decoder: &mut D,
    ) -> Result<Self, D::Error> {
        struct EntryVisitor;

        impl de::Visitor for EntryVisitor {
            type Value = WasmEntry;

            fn expecting() -> &'static str {
                "a canonical WASM Library entry"
            }

            async fn visit_map<A: de::MapAccess>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut definition = None;
                let mut routes = None;
                while let Some(key) = map.next_key::<String>(()).await? {
                    match key.as_str() {
                        "definition" if definition.is_none() => {
                            definition = Some(map.next_value(()).await?)
                        }
                        "routes" if routes.is_none() => routes = Some(map.next_value(()).await?),
                        _ => {
                            return Err(de::Error::custom(format!(
                                "unknown or duplicate WASM field {key}"
                            )));
                        }
                    }
                }

                let crate::Definition(identity, definition) =
                    definition.ok_or_else(|| de::Error::custom("missing Library definition"))?;

                let members = crate::library::members(definition).map_err(de::Error::custom)?;
                let mut routes: Vec<RouteBinding> =
                    routes.ok_or_else(|| de::Error::custom("missing routes"))?;

                // The same order indexes the bound functions after a guest restart.
                routes.sort_unstable_by(|a, b| a.path.cmp(&b.path));
                if routes.windows(2).any(|pair| pair[0].path == pair[1].path) {
                    return Err(de::Error::custom("duplicate WASM route"));
                }

                if routes
                    .iter()
                    .any(|route| crate::ir::member(&members, &route.path).is_none())
                {
                    return Err(de::Error::custom(
                        "WASM route has no embedded Library member",
                    ));
                }

                Ok(WasmEntry {
                    identity,
                    members,
                    routes,
                })
            }
        }

        decoder.decode_map(EntryVisitor).await
    }
}

pub(super) async fn decode_entry(bytes: Vec<u8>) -> TCResult<WasmEntry> {
    let input = stream::iter([Ok::<_, io::Error>(Bytes::from(bytes))]);
    destream_json::try_decode((), input)
        .await
        .map_err(|err| TCError::bad_request(format!("invalid WASM entry: {err}")))
}
