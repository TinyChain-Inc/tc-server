use std::sync::Arc;

use pathlink::{Link, PathSegment};
use tc_error::{TCError, TCResult};
use tc_ir::{Handler, Route, Scalar, TxnId};
use tc_state::ClassDef;

use crate::storage::ApplicationBlock;

const MANIFEST: &str = "manifest.json";

pub(crate) struct Class {
    storage: txfs::Dir<TxnId, ApplicationBlock>,
    class: Arc<ClassDef>,
    scope: Arc<crate::txn::DependencyScope>,
}

impl Class {
    pub(crate) async fn load(
        txn_id: TxnId,
        storage: txfs::Dir<TxnId, ApplicationBlock>,
    ) -> TCResult<Self> {
        let mut entries = storage.iter(txn_id).await.map_err(TCError::from)?;
        let name: tc_ir::Id = MANIFEST.parse().expect("manifest file name");
        let (entry_name, entry) = entries
            .next()
            .ok_or_else(|| TCError::bad_request("Class manifest is missing"))?;
        if entries.next().is_some() {
            return Err(TCError::bad_request("unsupported Class layout"));
        }
        if entry_name != name {
            return Err(TCError::bad_request("Class manifest is missing"));
        }
        let txfs::DirEntry::File(manifest) = &*entry else {
            return Err(TCError::bad_request("unsupported Class layout"));
        };

        let block = manifest
            .read::<ApplicationBlock>(txn_id)
            .await
            .map_err(TCError::from)?;

        let ApplicationBlock::Manifest(definition) = &*block else {
            return Err(TCError::bad_request("unsupported Class layout"));
        };

        let crate::Definition(identity, definition) = definition.as_ref();

        crate::uri::validate_identity(identity, "class")?;
        let class = ClassDef::from_definition(identity.clone(), definition.clone())
            .map_err(|error| TCError::bad_request(error.to_string()))?;

        Ok(Self::new(storage, class))
    }

    fn new(storage: txfs::Dir<TxnId, ApplicationBlock>, class: ClassDef) -> Self {
        let scope =
            crate::txn::DependencyScope::new(class.identity().clone(), class.prototype().values());

        Self {
            storage,
            class: Arc::new(class),
            scope: Arc::new(scope),
        }
    }

    pub(crate) fn definition(&self) -> &Arc<ClassDef> {
        &self.class
    }
}

crate::cluster::transact_storage!(Class);

impl crate::cluster::DirItem for Class {
    type Definition = ClassDef;

    fn parse_definition(identity: &Link, definition: Scalar) -> TCResult<ClassDef> {
        ClassDef::from_definition(identity.clone(), definition)
            .map_err(|error| TCError::bad_request(error.to_string()))
    }

    fn matches(&self, class: &ClassDef) -> bool {
        self.class.digest() == class.digest()
    }

    #[cfg(feature = "http-client")]
    fn immutable_digest(&self) -> Option<[u8; 32]> {
        Some(*self.class.digest())
    }

    async fn validate_install(txn: &crate::TxnHandle, class: &ClassDef) -> TCResult<()> {
        class.validate_install(txn).await
    }

    fn replication(identity: &Link, class: &ClassDef) -> (tc_ir::Scalar, crate::State) {
        (
            tc_value::Value::from(identity.clone()).into(),
            class.definition().into(),
        )
    }

    async fn create(
        txn: &crate::TxnHandle,
        storage: txfs::Dir<TxnId, ApplicationBlock>,
        identity: Link,
        class: ClassDef,
    ) -> TCResult<Self> {
        let txn_id = txn.id();
        storage
            .create_file(
                txn_id,
                MANIFEST.parse().expect("manifest file name"),
                ApplicationBlock::Manifest(Box::new(crate::Definition(
                    identity,
                    class.definition(),
                ))),
            )
            .await
            .map_err(TCError::from)?;

        Ok(Self::new(storage, class))
    }

    async fn validate_delete(
        &self,
        namespace: &crate::cluster::Dir<Self>,
        txn: &crate::TxnHandle,
    ) -> TCResult<()> {
        namespace
            .visit_items(txn.id(), &mut |cluster| {
                let class = cluster.state();
                if class.class.extends() == self.identity() {
                    return Err(TCError::conflict(format!(
                        "Class is a parent of {}",
                        class.identity()
                    )));
                }

                Ok(())
            })
            .await
    }

    fn scope(&self) -> &Arc<crate::txn::DependencyScope> {
        &self.scope
    }
}

impl crate::cluster::Resource for Class {
    async fn hash(&self, _txn: &crate::TxnHandle) -> TCResult<[u8; 32]> {
        Ok(*self.class.digest())
    }
}

impl Route<crate::State> for Class {
    fn route<'a>(
        &'a self,
        path: &[PathSegment],
    ) -> Option<Box<dyn Handler<'a, crate::State> + 'a>> {
        self.class.route(path)
    }
}
