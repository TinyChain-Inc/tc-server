//! One immutable Library resource backed by a transactional filesystem directory.

use std::sync::Arc;

use pathlink::{Link, PathSegment};
use tc_error::{TCError, TCResult};
use tc_ir::{GetHandler, Handler, Map, PutHandler, Route, Scalar, TxnId, Typed};

use crate::storage::ApplicationBlock;

const MANIFEST: &str = "manifest.json";
const MODULE: &str = "module.wasm";

pub(crate) struct Root<'a> {
    libraries: &'a Arc<crate::cluster::Cluster<crate::cluster::Dir<Library>>>,
    #[cfg(feature = "wasm")]
    compiler: &'a crate::library::compiler::Compiler,
}

impl<'a> Root<'a> {
    pub(crate) fn new(
        libraries: &'a Arc<crate::cluster::Cluster<crate::cluster::Dir<Library>>>,
        #[cfg(feature = "wasm")] compiler: &'a crate::library::compiler::Compiler,
    ) -> Self {
        Self {
            libraries,
            #[cfg(feature = "wasm")]
            compiler,
        }
    }
}

impl<'a> Handler<'a, crate::State> for &'a Root<'_> {
    fn put<'txn>(self: Box<Self>) -> Option<PutHandler<'a, 'txn, crate::State>>
    where
        'txn: 'a,
    {
        Some(Box::new(move |txn, key, value| {
            Box::pin(async move {
                match (key, value) {
                    (
                        Scalar::Value(tc_value::Value::None),
                        crate::State::Scalar(Scalar::Value(tc_value::Value::Bytes(bytes))),
                    ) => {
                        #[cfg(feature = "wasm")]
                        {
                            let module = self
                                .compiler
                                .module(Arc::clone(&bytes), txn.deadline())
                                .await?;

                            let identity = module.identity().clone();
                            Arc::clone(self.libraries)
                                .install(txn, &identity, || {
                                    Ok((LibraryRuntime::Wasm(Box::new(module)), Some(bytes)))
                                })
                                .await
                        }

                        #[cfg(not(feature = "wasm"))]
                        {
                            let _ = bytes;
                            Err(TCError::new(
                                tc_error::ErrorKind::NotImplemented,
                                "this host does not support WASM Libraries",
                            ))
                        }
                    }
                    (key, value) => self.libraries.install_definition(txn, key, value).await,
                }
            })
        }))
    }
}

pub(crate) enum LibraryRuntime {
    Json(Map<Scalar>),
    #[cfg(feature = "wasm")]
    Wasm(Box<crate::wasm::WasmLibrary>),
}

impl LibraryRuntime {
    fn members(&self) -> &Map<Scalar> {
        match self {
            Self::Json(members) => members,
            #[cfg(feature = "wasm")]
            Self::Wasm(module) => module.members(),
        }
    }

    fn module_hash(&self) -> Option<[u8; 32]> {
        match self {
            Self::Json(_) => None,
            #[cfg(feature = "wasm")]
            Self::Wasm(module) => Some(module.module_hash()),
        }
    }

    fn hash(&self) -> [u8; 32] {
        let definition: [u8; 32] =
            async_hash::Hash::<async_hash::Sha256>::hash(Typed(self.members())).into();

        async_hash::Hash::<async_hash::Sha256>::hash((definition, self.module_hash())).into()
    }
}

pub(crate) struct Library {
    storage: txfs::Dir<TxnId, ApplicationBlock>,
    runtime: LibraryRuntime,
    scope: Arc<crate::txn::DependencyScope>,
}

impl Library {
    fn new(
        storage: txfs::Dir<TxnId, ApplicationBlock>,
        identity: Link,
        runtime: LibraryRuntime,
    ) -> Self {
        let scope = Arc::new(crate::txn::DependencyScope::new(
            identity,
            runtime.members().values(),
        ));

        Self {
            storage,
            runtime,
            scope,
        }
    }

    pub(crate) async fn load(
        compiler: super::compiler::Compiler,
        txn_id: TxnId,
        storage: txfs::Dir<TxnId, ApplicationBlock>,
    ) -> TCResult<Self> {
        let manifest_name: tc_ir::Id = MANIFEST.parse().expect("manifest file name");
        let module_name: tc_ir::Id = MODULE.parse().expect("module file name");
        let mut manifest = None;
        let mut module = None;
        let entries = storage.iter(txn_id).await.map_err(TCError::from)?;
        for (name, entry) in entries {
            let txfs::DirEntry::File(file) = &*entry else {
                return Err(TCError::bad_request("unsupported Library layout"));
            };

            if name == manifest_name {
                manifest = Some(file.clone());
            } else if name == module_name {
                module = Some(file.clone());
            } else {
                return Err(TCError::bad_request("unsupported Library layout"));
            }
        }

        let manifest =
            manifest.ok_or_else(|| TCError::bad_request("Library manifest is missing"))?;

        // Release the module file before entering the compiler or opening the manifest.
        #[cfg(feature = "wasm")]
        let module = if let Some(module) = module {
            let bytes = {
                let block = module
                    .read::<ApplicationBlock>(txn_id)
                    .await
                    .map_err(TCError::from)?;

                let ApplicationBlock::Module(bytes) = &*block else {
                    return Err(TCError::bad_request("unsupported Library module"));
                };

                Arc::clone(bytes)
            };

            Some(compiler.module(bytes, compiler.deadline()).await?)
        } else {
            None
        };

        let block = manifest
            .read::<ApplicationBlock>(txn_id)
            .await
            .map_err(TCError::from)?;

        let ApplicationBlock::Manifest(definition) = &*block else {
            return Err(TCError::bad_request("unsupported Library manifest"));
        };

        let crate::Definition(identity, definition) = definition.as_ref();
        crate::uri::validate_identity(identity, "lib")?;
        let Scalar::Map(members) = definition else {
            return Err(TCError::bad_request("a Library definition must be a map"));
        };

        let runtime = match module {
            None => LibraryRuntime::Json(members.clone()),
            #[cfg(feature = "wasm")]
            Some(wasm) => {
                if wasm.identity() != identity || wasm.members() != members {
                    return Err(TCError::internal(
                        "embedded WASM definition does not match manifest.json",
                    ));
                }

                LibraryRuntime::Wasm(Box::new(wasm))
            }
            #[cfg(not(feature = "wasm"))]
            Some(_) => {
                let _ = compiler;
                return Err(TCError::new(
                    tc_error::ErrorKind::NotImplemented,
                    "this host does not support WASM Libraries",
                ));
            }
        };

        Ok(Self::new(storage, identity.clone(), runtime))
    }
}

crate::cluster::transact_storage!(Library);

impl crate::cluster::DirItem for Library {
    type Definition = (LibraryRuntime, Option<Arc<[u8]>>);

    fn parse_definition(_identity: &Link, definition: Scalar) -> TCResult<Self::Definition> {
        Ok((LibraryRuntime::Json(super::members(definition)?), None))
    }

    fn matches(&self, (runtime, _): &Self::Definition) -> bool {
        self.runtime.hash() == runtime.hash()
    }

    #[cfg(feature = "http-client")]
    fn immutable_digest(&self) -> Option<[u8; 32]> {
        Some(self.runtime.hash())
    }

    fn replication(identity: &Link, (runtime, bytes): &Self::Definition) -> (Scalar, crate::State) {
        match bytes {
            Some(bytes) => (
                Scalar::default(),
                tc_value::Value::from(Arc::clone(bytes)).into(),
            ),
            None => (
                tc_value::Value::from(identity.clone()).into(),
                Scalar::Map(runtime.members().clone()).into(),
            ),
        }
    }

    async fn create(
        txn: &crate::TxnHandle,
        storage: txfs::Dir<TxnId, ApplicationBlock>,
        identity: Link,
        (runtime, module): Self::Definition,
    ) -> TCResult<Self> {
        let txn_id = txn.id();
        if let Some(bytes) = module {
            storage
                .create_file(
                    txn_id,
                    MODULE.parse().expect("module file name"),
                    ApplicationBlock::Module(bytes),
                )
                .await?;
        }

        storage
            .create_file(
                txn_id,
                MANIFEST.parse().expect("manifest file name"),
                ApplicationBlock::Manifest(Box::new(crate::Definition(
                    identity.clone(),
                    Scalar::Map(runtime.members().clone()),
                ))),
            )
            .await?;

        Ok(Self::new(storage, identity, runtime))
    }

    fn scope(&self) -> &Arc<crate::txn::DependencyScope> {
        &self.scope
    }
}

impl crate::cluster::Resource for Library {
    async fn hash(&self, _txn: &crate::TxnHandle) -> TCResult<[u8; 32]> {
        Ok(self.runtime.hash())
    }
}

impl Route<crate::State> for Library {
    fn route<'a>(
        &'a self,
        path: &[PathSegment],
    ) -> Option<Box<dyn Handler<'a, crate::State> + 'a>> {
        if path.is_empty() {
            return Some(Box::new(self));
        }

        #[cfg(feature = "wasm")]
        if let LibraryRuntime::Wasm(module) = &self.runtime {
            return module.route(path);
        }

        let (name, suffix) = path.split_first()?;
        let member = self.runtime.members().get(name.as_str())?;
        crate::ir::route_member(self.scope.identity(), member, suffix)
    }
}

impl<'a> Handler<'a, crate::State> for &'a Library {
    fn get<'txn>(self: Box<Self>) -> Option<GetHandler<'a, 'txn, crate::State>>
    where
        'txn: 'a,
    {
        Some(Box::new(move |_txn, _key| {
            Box::pin(async move {
                #[cfg(feature = "wasm")]
                if matches!(self.runtime, LibraryRuntime::Wasm(_)) {
                    let module: tc_ir::Id = MODULE.parse().expect("module file name");
                    let block = self
                        .storage
                        .read_file::<ApplicationBlock>(_txn.id(), &module)
                        .await
                        .map_err(TCError::from)?;

                    let ApplicationBlock::Module(bytes) = &*block else {
                        return Err(TCError::internal("invalid WASM Library module"));
                    };

                    return Ok(crate::State::from(tc_value::Value::from(bytes.clone())));
                }

                Ok(crate::State::from(Scalar::Map(
                    self.runtime.members().clone(),
                )))
            })
        }))
    }
}
