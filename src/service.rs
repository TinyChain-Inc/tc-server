//! One versioned Service. Attribute ownership, hashing, and recursive delegation
//! are ported from v1 `cluster/service.rs` (`Version`) and
//! `cluster/public/service.rs`, revision 17ef342e8f7026e4c4a60d2044de9aeb1b145b91.
//! V2's recursive application directories own version membership and definitions.

use std::sync::Arc;

use async_hash::{Digest, Hash, SequenceHash, Sha256};
use pathlink::{Link, PathSegment};
use safecast::TryCastFrom;
use tc_collection::{Collection, collection::CollectionSchema};
use tc_error::{TCError, TCResult};
use tc_ir::{
    GetHandler, Handler, Map, OpDef, OpRef, Route, Scalar, Subject, Transact, TxnId, Typed,
};
use tc_value::Value;

use crate::storage::ApplicationBlock;

const MANIFEST: &str = "manifest.json";
const MEMBERS: &str = ".native";

type Chain = tc_chain::SyncChain<crate::TxnHandle, ApplicationBlock>;

/// An attribute of one Service version, as in v1.
enum Attr<C = Chain> {
    Chain(C),
    Scalar(Scalar),
}

pub(crate) struct Service {
    storage: txfs::Dir<TxnId, ApplicationBlock>,
    definition: Scalar,
    attrs: Map<Attr>,
    scope: Arc<crate::txn::DependencyScope>,
}

impl Service {
    /// Open native members without replay; the complete unpublished kernel supplies
    /// original-ID capabilities afterward, before readiness or expiry processing.
    pub(crate) async fn load(
        txn_id: TxnId,
        storage: txfs::Dir<TxnId, ApplicationBlock>,
        capacity: usize,
    ) -> TCResult<Self> {
        let (manifest, native) = {
            let mut manifest = None;
            let mut native = None;
            for (name, entry) in storage.iter(txn_id).await? {
                match (name.as_str(), &*entry) {
                    (MANIFEST, txfs::DirEntry::File(file)) => manifest = Some(file.clone()),
                    (MEMBERS, txfs::DirEntry::Dir(dir)) => native = Some(dir.clone()),
                    _ => return Err(TCError::bad_request("unsupported Service layout")),
                }
            }
            (
                manifest.ok_or_else(|| TCError::bad_request("Service manifest is missing"))?,
                native,
            )
        };

        let (identity, definition) = {
            let block = manifest.read::<ApplicationBlock>(txn_id).await?;
            let ApplicationBlock::Manifest(definition) = &*block else {
                return Err(TCError::bad_request("unsupported Service manifest"));
            };

            let crate::Definition(identity, definition) = definition.as_ref();

            (identity.clone(), Scalar::clone(definition))
        };

        let proto = validate(&identity, &definition)?;
        let mut attrs = Map::new();
        for (name, attr) in proto {
            let attr = match attr {
                Attr::Chain(schema) => {
                    let native = native
                        .as_ref()
                        .ok_or_else(|| TCError::bad_request("missing Service native storage"))?;
                    let member = required_dir(native, name.as_str()).await?;
                    if member
                        .read()
                        .await
                        .names()
                        .any(|name| !matches!(name.as_str(), "subject" | "wal" | "values"))
                    {
                        return Err(TCError::bad_request("unsupported Chain member layout"));
                    }
                    let wal = required_dir(&member, "wal").await?;
                    let values = required_dir(&member, "values").await?;
                    let chain = tc_chain::SyncChain::open(
                        || async {
                            let subject = required_dir(&member, "subject").await?;
                            Collection::load(subject, schema).await
                        },
                        wal,
                        values,
                        capacity,
                    )
                    .await?;

                    Attr::Chain(chain)
                }
                Attr::Scalar(scalar) => Attr::Scalar(scalar),
            };

            attrs.insert(name, attr);
        }

        if let Some(native) = native {
            let native = native.read().await;
            if native
                .names()
                .any(|name| !matches!(attrs.get(name.as_str()), Some(Attr::Chain(_))))
            {
                return Err(TCError::bad_request("unexpected Service native member"));
            }
        }
        Ok(Self::new(storage, identity, definition, attrs))
    }

    fn new(
        storage: txfs::Dir<TxnId, ApplicationBlock>,
        identity: Link,
        definition: Scalar,
        attrs: Map<Attr>,
    ) -> Self {
        let members = attrs.values().filter_map(|attr| match attr {
            Attr::Scalar(scalar) => Some(scalar),
            Attr::Chain(_) => None,
        });

        let scope = Arc::new(crate::txn::DependencyScope::new(identity, members));

        Self {
            storage,
            definition,
            attrs,
            scope,
        }
    }

    fn chains(&self) -> impl Iterator<Item = (&tc_ir::Id, &Chain)> {
        self.attrs.iter().filter_map(|(name, attr)| match attr {
            Attr::Chain(chain) => Some((name, chain)),
            Attr::Scalar(_) => None,
        })
    }

    pub(crate) async fn recover(
        &self,
        mut transaction: impl FnMut(TxnId) -> TCResult<crate::TxnHandle> + Send,
    ) -> TCResult<()> {
        let mut bind = |id| std::future::ready(transaction(id));
        for (_, chain) in self.chains() {
            Box::pin(chain.recover::<crate::State, _, _>(&mut bind)).await?;
        }

        Ok(())
    }
}

impl Transact for Service {
    async fn commit(&self, txn_id: TxnId) -> TCResult<()> {
        for (_, chain) in self.chains() {
            chain.commit(txn_id).await?;
        }

        self.storage.commit(txn_id).await.map_err(Into::into)
    }

    async fn rollback(&self, txn_id: &TxnId) -> TCResult<()> {
        for (_, chain) in self.chains() {
            chain.rollback(txn_id).await?;
        }

        // A cancelled installation may have populated an unpublished native subtree.
        self.storage.rollback(*txn_id).await.map_err(Into::into)
    }

    async fn finalize(&self, txn_id: &TxnId) -> TCResult<()> {
        for (_, chain) in self.chains() {
            chain.finalize(txn_id).await?;
        }

        self.storage.finalize(*txn_id).await.map_err(Into::into)
    }
}

impl crate::cluster::DirItem for Service {
    type Definition = Scalar;

    #[cfg(feature = "http-client")]
    fn immutable_digest(&self) -> Option<[u8; 32]> {
        // The authenticated hash includes Chain contents.
        None
    }

    fn parse_definition(_identity: &Link, definition: Scalar) -> TCResult<Scalar> {
        Ok(definition)
    }

    fn matches(&self, definition: &Scalar) -> bool {
        Hash::<Sha256>::hash(Typed(&self.definition)) == Hash::<Sha256>::hash(Typed(definition))
    }

    fn replication(identity: &Link, definition: &Scalar) -> (Scalar, crate::State) {
        (
            Value::from(identity.clone()).into(),
            definition.clone().into(),
        )
    }

    async fn create(
        txn: &crate::TxnHandle,
        storage: txfs::Dir<TxnId, ApplicationBlock>,
        identity: Link,
        definition: Scalar,
    ) -> TCResult<Self> {
        let txn_id = txn.id();
        let capacity = txn.execution_limits().max_op_invocations;
        let proto = validate(&identity, &definition)?;
        let mut attrs = Map::new();
        let mut native = None;
        for (name, attr) in proto {
            let attr = match attr {
                Attr::Chain(schema) => {
                    let native = match &native {
                        Some(native) => freqfs::DirLock::clone(native),
                        None => native
                            .insert(
                                storage
                                    .create_dir(
                                        txn_id,
                                        MEMBERS.parse().expect("member directory name"),
                                    )
                                    .await?,
                            )
                            .clone(),
                    };

                    let member = native.write().await.create_dir(name.to_string())?;
                    let (subject, wal, values) = {
                        let mut member = member.write().await;
                        (
                            member.create_dir("subject".into())?,
                            member.create_dir("wal".into())?,
                            member.create_dir("values".into())?,
                        )
                    };

                    // Establish delegated roots and the member's namespace before
                    // their independent owners publish contents. The enclosing
                    // txfs lifecycle publishes .native in the Service directory.
                    member.sync_all().await?;

                    let subject = Collection::create(subject, schema).await?;
                    let chain = tc_chain::SyncChain::create(subject, wal, values, capacity).await?;

                    Attr::Chain(chain)
                }
                Attr::Scalar(scalar) => Attr::Scalar(scalar),
            };

            attrs.insert(name, attr);
        }

        storage
            .create_file(
                txn_id,
                MANIFEST.parse().expect("manifest name"),
                ApplicationBlock::Manifest(Box::new(crate::Definition(
                    identity.clone(),
                    definition.clone(),
                ))),
            )
            .await?;

        Ok(Self::new(storage, identity, definition, attrs))
    }

    async fn with_mutation<'a, F: Future<Output = TCResult<crate::State>> + Send>(
        cluster: &'a crate::cluster::Cluster<Self>,
        txn: &'a crate::TxnHandle,
        target: &'a Link,
        path: &[PathSegment],
        invoke: impl FnOnce(Option<Box<dyn Handler<'a, crate::State> + 'a>>) -> F + Send,
    ) -> TCResult<crate::State> {
        let service = cluster.state();
        let Some((name, suffix)) = path.split_first() else {
            return invoke(service.route(path)).await;
        };

        txn.check_write()?;
        if !txn.may_mutate(service.identity(), cluster.path()) {
            return Err(TCError::unauthorized("unauthorized Service mutation"));
        }

        let Some(Attr::Chain(chain)) = service.attrs.get(name.as_str()) else {
            return invoke(service.route(path)).await;
        };

        // Even an empty voting set must stay stable until the write completes.
        let mut membership = txn.hold_membership()?;
        let peers = cluster.replication_peers(txn).await?;
        let handler = if peers.is_empty() {
            chain.route(suffix)
        } else {
            chain.route_with(suffix, move |txn, key, value| async move {
                cluster
                    .replicate(txn, &mut membership, &peers, target, key, value)
                    .await
            })
        };

        invoke(handler).await
    }

    fn scope(&self) -> &Arc<crate::txn::DependencyScope> {
        &self.scope
    }

    #[cfg(feature = "http-client")]
    async fn synchronize(
        &self,
        txn: &crate::TxnHandle,
        seed: &str,
        session: &crate::cluster::BootstrapSession,
    ) -> TCResult<()> {
        use crate::cluster::Resource;

        if self.hash(txn).await? == session.state_hash() {
            return Ok(());
        }

        for (name, chain) in self.chains() {
            let target = self.identity().clone().append(name.clone());
            let snapshot = crate::replication::read_seed::<crate::State>(
                seed,
                session.token(),
                txn,
                &target,
                txn.clone(),
                txn.application_body_limit(),
            )
            .await?;

            let snapshot = Collection::try_cast_from(snapshot, |_| {
                TCError::bad_gateway("Service member snapshot is not a collection")
            })?;

            chain.replace_from(txn, &snapshot).await?;
        }

        if self.hash(txn).await? != session.state_hash() {
            return Err(TCError::conflict(
                "Service snapshot hash does not match its authenticated source",
            ));
        }

        Ok(())
    }
}

impl crate::cluster::Resource for Service {
    async fn hash(&self, txn: &crate::TxnHandle) -> TCResult<[u8; 32]> {
        let mut hash = SequenceHash::<Sha256>::default();
        for (name, attr) in &self.attrs {
            let value = match attr {
                Attr::Chain(chain) => <[u8; 32]>::from(chain.hash(txn).await?),
                Attr::Scalar(scalar) => Hash::<Sha256>::hash(Typed(scalar)).into(),
            };

            let mut attribute = Sha256::new();
            attribute.update(Hash::<Sha256>::hash(name));
            attribute.update(value);
            hash.update_hash(&attribute.finalize());
        }

        Ok(hash.finish().into())
    }
}

impl<'a> Handler<'a, crate::State> for &'a Service {
    fn get<'txn>(self: Box<Self>) -> Option<GetHandler<'a, 'txn, crate::State>>
    where
        'txn: 'a,
    {
        Some(Box::new(move |_txn, _key| {
            Box::pin(async move { Ok(crate::State::from(self.definition.clone())) })
        }))
    }
}

impl Route<crate::State> for Service {
    fn route<'a>(
        &'a self,
        path: &[PathSegment],
    ) -> Option<Box<dyn Handler<'a, crate::State> + 'a>> {
        let Some((name, suffix)) = path.split_first() else {
            return Some(Box::new(self));
        };

        match self.attrs.get(name.as_str())? {
            Attr::Chain(chain) => chain.route(suffix),
            Attr::Scalar(scalar) => crate::ir::route_member(self.scope.identity(), scalar, suffix),
        }
    }
}

async fn required_dir(
    parent: &freqfs::DirLock<ApplicationBlock>,
    name: &str,
) -> TCResult<freqfs::DirLock<ApplicationBlock>> {
    parent
        .read()
        .await
        .get_dir(name)
        .cloned()
        .ok_or_else(|| TCError::bad_request(format!("missing Service storage {name}")))
}

fn collection_schema(scalar: &Scalar) -> TCResult<Option<CollectionSchema>> {
    let tc_ir::Scalar::Ref(reference) = &scalar else {
        return if scalar.is_ref() {
            Err(TCError::bad_request(
                "Service attributes must be literal scalars or Chains",
            ))
        } else {
            Ok(None)
        };
    };

    let tc_ir::TCRef::Op(OpRef::Get((Subject::Link(class), collection))) = reference.as_ref()
    else {
        return Err(TCError::bad_request("expected a native Chain declaration"));
    };

    if class.host().is_some() || class.path().as_ref() != &tc_chain::SYNC_CHAIN[..] {
        return Err(TCError::bad_request("unsupported Chain variant"));
    }

    let tc_ir::Scalar::Ref(reference) = &collection else {
        return Err(TCError::bad_request("invalid collection declaration"));
    };

    let tc_ir::TCRef::Op(OpRef::Get((Subject::Link(class), schema))) = reference.as_ref() else {
        return Err(TCError::bad_request("invalid collection declaration"));
    };

    if class.host().is_some() {
        return Err(TCError::bad_request("collection class must be native"));
    }
    let schema = Value::try_cast_from(schema.clone(), |_| {
        TCError::bad_request("invalid collection schema")
    })?;

    CollectionSchema::try_from((class.path().clone(), schema))
        .map_err(|error| {
            TCError::bad_request("unsupported persistent collection schema").consume(error)
        })
        .map(Some)
}

fn validate(identity: &Link, definition: &Scalar) -> TCResult<Map<Attr<CollectionSchema>>> {
    crate::uri::validate_identity(identity, "service")?;
    let tc_ir::Scalar::Map(proto) = &definition else {
        return Err(TCError::bad_request(
            "Service definition must be an attribute map",
        ));
    };

    let mut attrs = Map::new();
    for (name, scalar) in proto {
        if name.as_str() == "replicas" {
            return Err(TCError::bad_request(
                "replicas is a reserved Service member",
            ));
        }
        let attr = match scalar.clone() {
            tc_ir::Scalar::Op(op) => {
                op.validate()?;
                let op = op.dereference_self(identity);
                if matches!(op, OpDef::Put(_) | OpDef::Delete(_)) {
                    let mut external_write = false;
                    for (_, value) in op.form() {
                        value.visit_referenced_methods(&mut |target, method| {
                            external_write |= method != tc_ir::Method::Get
                                && crate::uri::application_root(target).is_some()
                                && !crate::uri::within_application(identity, target);
                        });
                    }

                    if external_write {
                        return Err(TCError::bad_request(
                            "Service PUT and DELETE methods cannot write other resources",
                        ));
                    }
                }

                Attr::Scalar(Scalar::from(op))
            }
            kind => {
                let scalar = kind;
                match collection_schema(&scalar)? {
                    Some(schema) => Attr::Chain(schema),
                    None => Attr::Scalar(scalar),
                }
            }
        };

        attrs.insert(name.clone(), attr);
    }

    Ok(attrs)
}

#[cfg(test)]
#[path = "../tests/support/service_validation.rs"]
mod tests;
