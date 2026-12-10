use std::sync::Arc;

use pathlink::{Link, PathSegment};
use tc_error::{TCError, TCResult};
use tc_ir::{GetHandler, Handler, PostHandler, PutHandler, Route, Transact, TxnId};
use tc_state::ClassDef;

use crate::storage::ApplicationBlock;

const MANIFEST: &str = "manifest.json";

pub(crate) const MAX_CLASS_BYTES: usize = 1024 * 1024;

pub(crate) struct Root<'a>(pub(crate) &'a crate::cluster::Cluster<crate::cluster::Dir<Class>>);

impl<'a> Handler<'a, crate::State> for &'a Root<'_> {
    fn put<'txn>(self: Box<Self>) -> Option<PutHandler<'a, 'txn, crate::State>>
    where
        'txn: 'a,
    {
        Some(Box::new(move |txn, key, value| {
            Box::pin(async move {
                let (identity, definition) = crate::literal::into_put(key, value)?;
                self.0
                    .clone()
                    .create_item_if_absent(
                        txn,
                        &identity,
                        || {
                            let class =
                                ClassDef::from_definition(identity.clone(), definition.clone())
                                    .map_err(|error| TCError::bad_request(error.to_string()))?;

                            Ok((class, definition))
                        },
                        |existing, (class, _)| existing.class.digest() == class.digest(),
                        |(class, definition)| async {
                            class.validate_install(txn).await?;
                            Ok((
                                (
                                    tc_ir::Scalar::from(tc_value::Value::from(identity.clone())),
                                    crate::State::from(definition),
                                ),
                                move |storage| Class::create(txn.id(), storage, class),
                            ))
                        },
                    )
                    .await
            })
        }))
    }
}

#[derive(Clone)]
pub(crate) struct Class {
    storage: txfs::Dir<TxnId, ApplicationBlock>,
    class: Arc<ClassDef>,
    scope: Arc<crate::txn::DependencyScope>,
}

impl Class {
    pub(crate) async fn create(
        txn_id: TxnId,
        storage: txfs::Dir<TxnId, ApplicationBlock>,
        class: ClassDef,
    ) -> TCResult<Self> {
        storage
            .create_file(
                txn_id,
                MANIFEST.parse().expect("manifest file name"),
                ApplicationBlock::Manifest(Box::new(crate::Definition(
                    class.identity().clone(),
                    class.definition(),
                ))),
            )
            .await
            .map_err(TCError::from)?;

        Ok(Self::new(storage, class))
    }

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
        let scope = crate::txn::DependencyScope::new(
            class.identity().clone(),
            crate::ir::application_requirements(class.prototype().values()),
        );

        Self {
            storage,
            class: Arc::new(class),
            scope: Arc::new(scope),
        }
    }

    pub(crate) fn scope(&self) -> Arc<crate::txn::DependencyScope> {
        Arc::clone(&self.scope)
    }

    pub(crate) fn identity(&self) -> &Link {
        self.class.identity()
    }

    pub(crate) fn definition(&self) -> &Arc<ClassDef> {
        &self.class
    }
}

impl Transact for Class {
    async fn commit(&self, txn_id: TxnId) -> TCResult<()> {
        self.storage.commit(txn_id).await.map_err(TCError::from)
    }

    async fn rollback(&self, txn_id: &TxnId) -> TCResult<()> {
        self.storage.rollback(*txn_id).await.map_err(TCError::from)
    }

    async fn finalize(&self, txn_id: &TxnId) -> TCResult<()> {
        self.storage.finalize(*txn_id).await.map_err(TCError::from)
    }
}

impl crate::cluster::DirItem for Class {
    async fn validate_delete(
        &self,
        namespace: &crate::cluster::Dir<Self>,
        txn: &crate::TxnHandle,
    ) -> TCResult<()> {
        namespace
            .visit_items(txn.id(), &mut |class| {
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

    fn identity(&self) -> &Link {
        self.identity()
    }

    fn bind(&self, txn: &crate::TxnHandle) -> crate::TxnHandle {
        txn.for_application(self.scope())
    }
}

impl crate::cluster::AsyncHash for Class {
    async fn hash(&self, _txn: &crate::TxnHandle) -> TCResult<[u8; 32]> {
        Ok(*self.class.digest())
    }
}

impl Route<crate::State> for Class {
    fn route<'a>(
        &'a self,
        path: &[PathSegment],
    ) -> Option<Box<dyn Handler<'a, crate::State> + 'a>> {
        if path.is_empty() {
            Some(Box::new(self))
        } else {
            self.class.route(path)
        }
    }
}

impl<'a> Handler<'a, crate::State> for &'a Class {
    fn get<'txn>(self: Box<Self>) -> Option<GetHandler<'a, 'txn, crate::State>>
    where
        'txn: 'a,
    {
        let class = *self;
        Box::new(class.class.as_ref()).get()
    }

    fn post<'txn>(self: Box<Self>) -> Option<PostHandler<'a, 'txn, crate::State>>
    where
        'txn: 'a,
    {
        let class = *self;
        Box::new(class.class.as_ref()).post()
    }
}
