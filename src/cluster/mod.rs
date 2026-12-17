use std::{
    collections::{BTreeMap, btree_map::Entry},
    fmt,
    future::Future,
    sync::Arc,
};

use parking_lot::Mutex;
use pathlink::{PathBuf, PathSegment};
use tc_error::{TCError, TCResult};
use tc_ir::{Handler, Route, Transact, TxnId};

use crate::replication::ClusterGateway;

macro_rules! transact_storage {
    ($item:ty) => {
        impl tc_ir::Transact for $item {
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
    };
}

pub(crate) use transact_storage;

macro_rules! with_cluster {
    ($entry:expr, $cluster:ident $(, $wrap:ident)? => $operation:expr) => {
        match $entry {
            $crate::cluster::dir::DirEntry::Dir($cluster) => {
                $(let $wrap = $crate::cluster::dir::DirEntry::Dir;)?
                $operation
            },
            $crate::cluster::dir::DirEntry::Item($cluster) => {
                $(let $wrap = $crate::cluster::dir::DirEntry::Item;)?
                $operation
            },
        }
    };
}

#[cfg(feature = "http-client")]
mod bootstrap;
mod dir;
mod participation;
mod replicas;

#[cfg(all(feature = "http-client", feature = "http-server", test))]
pub(crate) use bootstrap::seed_replicas;
#[cfg(feature = "http-client")]
pub(crate) use bootstrap::{Bootstrap, BootstrapSession};
pub(crate) use dir::Dir;
pub(crate) use participation::{Membership, Participation};

pub(crate) struct Install<'a, T>(&'a Arc<Cluster<Dir<T>>>);

impl<'a, T> Install<'a, T> {
    pub(crate) fn new(cluster: &'a Arc<Cluster<Dir<T>>>) -> Self {
        Self(cluster)
    }
}

impl<'a, T: DirItem> Handler<'a, crate::State> for &'a Install<'_, T> {
    fn put<'txn>(self: Box<Self>) -> Option<tc_ir::PutHandler<'a, 'txn, crate::State>>
    where
        'txn: 'a,
    {
        Some(Box::new(move |txn, key, value| {
            Box::pin(async move { self.0.install_definition(txn, key, value).await })
        }))
    }
}

const REPLICAS: &str = "replicas";

fn is_replica_route(path: &[PathSegment]) -> bool {
    path.first()
        .is_some_and(|segment| segment.as_str() == REPLICAS)
}

/// Each exact resource owns its digest and any reservations needed to change membership.
pub(crate) trait Resource: Sized + Send + Sync {
    fn reserve_membership(
        _cluster: &Cluster<Self>,
        _txn: &crate::TxnHandle,
    ) -> impl Future<Output = TCResult<()>> + Send {
        std::future::ready(Ok(()))
    }

    fn hash(&self, txn: &crate::TxnHandle) -> impl Future<Output = TCResult<[u8; 32]>> + Send;
}

pub(crate) trait DirItem:
    Sized + Resource + Route<crate::State> + Transact + Send + Sync + 'static
{
    type Definition: Send + Sync;

    fn parse_definition(
        identity: &pathlink::Link,
        definition: tc_ir::Scalar,
    ) -> TCResult<Self::Definition>;

    fn matches(&self, definition: &Self::Definition) -> bool;

    #[cfg(feature = "http-client")]
    fn immutable_digest(&self) -> Option<[u8; 32]>;

    fn validate_install(
        _txn: &crate::TxnHandle,
        _definition: &Self::Definition,
    ) -> impl Future<Output = TCResult<()>> + Send {
        std::future::ready(Ok(()))
    }

    fn replication(
        identity: &pathlink::Link,
        definition: &Self::Definition,
    ) -> (tc_ir::Scalar, crate::State);

    fn create(
        txn: &crate::TxnHandle,
        storage: txfs::Dir<TxnId, crate::storage::ApplicationBlock>,
        identity: pathlink::Link,
        definition: Self::Definition,
    ) -> impl Future<Output = TCResult<Self>> + Send;

    fn scope(&self) -> &Arc<crate::txn::DependencyScope>;

    fn identity(&self) -> &pathlink::Link {
        self.scope().identity()
    }

    fn validate_delete(
        &self,
        _namespace: &dir::Dir<Self>,
        _txn: &crate::TxnHandle,
    ) -> impl std::future::Future<Output = tc_error::TCResult<()>> + Send {
        std::future::ready(Ok(()))
    }

    fn with_mutation<'a, F: Future<Output = TCResult<crate::State>> + Send>(
        cluster: &'a Cluster<Self>,
        _txn: &'a crate::TxnHandle,
        _target: &'a pathlink::Link,
        path: &[PathSegment],
        invoke: impl FnOnce(Option<Box<dyn Handler<'a, crate::State> + 'a>>) -> F + Send,
    ) -> impl Future<Output = TCResult<crate::State>> + Send {
        invoke(cluster.state().route(path))
    }

    /// Immutable definitions are already installed by the tree walk.
    #[cfg(feature = "http-client")]
    fn synchronize(
        &self,
        _txn: &crate::TxnHandle,
        _seed: &str,
        _session: &BootstrapSession,
    ) -> impl Future<Output = TCResult<()>> + Send {
        std::future::ready(Ok(()))
    }
}

pub(crate) struct Cluster<T> {
    path: PathBuf,
    state: T,
    protocol: Arc<crate::ProtocolAuthority>,
    replicas: txn_lock::scalar::TxnLock<TxnId, BTreeMap<String, crate::replication::Replica>>,
    gateway: Arc<dyn ClusterGateway>,
    participation: Mutex<BTreeMap<TxnId, Option<Arc<Participation>>>>,
}

impl<T> fmt::Debug for Cluster<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "cluster at {}", self.path)
    }
}

impl<T> Cluster<T> {
    fn new(
        path: PathBuf,
        state: T,
        protocol: Arc<crate::ProtocolAuthority>,
        gateway: Arc<dyn ClusterGateway>,
    ) -> Arc<Self> {
        Self::with_replicas(path, state, protocol, gateway, BTreeMap::new())
    }

    fn with_replicas(
        path: PathBuf,
        state: T,
        protocol: Arc<crate::ProtocolAuthority>,
        gateway: Arc<dyn ClusterGateway>,
        replicas: BTreeMap<String, crate::replication::Replica>,
    ) -> Arc<Self> {
        Arc::new(Self {
            path,
            state,
            protocol,
            replicas: txn_lock::scalar::TxnLock::new(replicas),
            gateway,
            participation: Mutex::new(BTreeMap::new()),
        })
    }

    async fn new_child<U>(
        &self,
        txn_id: TxnId,
        name: &PathSegment,
        state: U,
    ) -> TCResult<Arc<Cluster<U>>> {
        let child = Cluster::with_replicas(
            self.path().clone().append(name.clone()),
            state,
            Arc::clone(&self.protocol),
            Arc::clone(&self.gateway),
            self.replicas.read(txn_id).await?.clone(),
        );

        child.reserve_structure(txn_id)?;
        Ok(child)
    }

    pub(crate) fn path(&self) -> &PathBuf {
        &self.path
    }

    pub(crate) fn state(&self) -> &T {
        &self.state
    }

    fn reserved_by_parent(&self, txn_id: &TxnId) -> bool {
        matches!(self.participation.lock().get(txn_id), Some(None))
    }

    fn reserve_structure(&self, txn_id: TxnId) -> TCResult<()> {
        let mut entries = self.participation.lock();
        if entries.get(&txn_id).is_some_and(Option::is_some) {
            return Err(TCError::conflict(
                "structural mutation would remove or overlap an enlisted owner",
            ));
        }

        // The namespace owner reserves descendant admission under the same lock
        // as ordinary enrollment. Preflight alone would race with a new call.
        // No descendant leadership is claimed; the namespace owns the lifecycle.
        entries.insert(txn_id, None);
        Ok(())
    }
}

impl<T> Transact for Cluster<T>
where
    T: Transact,
{
    async fn commit(&self, txn_id: TxnId) -> TCResult<()> {
        self.state.commit(txn_id).await?;
        self.replicas.commit(txn_id)?;
        Ok(())
    }

    async fn rollback(&self, txn_id: &TxnId) -> TCResult<()> {
        self.state.rollback(txn_id).await?;
        self.replicas.rollback(txn_id)?;
        Ok(())
    }

    async fn finalize(&self, cutoff: &TxnId) -> TCResult<()> {
        self.state.finalize(cutoff).await?;
        self.replicas.finalize(*cutoff)?;
        let mut entries = self.participation.lock();
        while entries
            .first_key_value()
            .is_some_and(|(id, _)| id <= cutoff)
        {
            entries.pop_first();
        }

        Ok(())
    }
}

impl<T: DirItem> Cluster<T> {
    async fn invoke(
        self: Arc<Self>,
        caller: &crate::TxnHandle,
        target: &pathlink::Link,
        suffix: &[PathSegment],
        method: tc_ir::Method,
        body: Option<crate::State>,
    ) -> TCResult<crate::State> {
        let apply = |cluster: Arc<Self>, txn: crate::TxnHandle| async move {
            let txn = txn.for_application(Arc::clone(cluster.state.scope()), method);
            let cluster = &cluster;
            let txn = &txn;
            let invoke = |handler: Option<_>| async move {
                let handler = handler.ok_or_else(|| TCError::not_found(target))?;
                caller.invoke_local(txn, handler, method, body).await
            };

            if is_replica_route(suffix) {
                invoke(cluster.replica_handler(suffix)).await
            } else if matches!(method, tc_ir::Method::Put | tc_ir::Method::Delete) {
                T::with_mutation(cluster, txn, target, suffix, invoke).await
            } else {
                invoke(cluster.state.route(suffix)).await
            }
        };

        // Exact GETs return a definition or construct an instance. Replica GETs
        // read membership. Neither executes an application member.
        self.dispatch_with_txn(caller, method, suffix, apply).await
    }
}

impl<T> Cluster<T> {
    async fn participate(
        &self,
        txn: &crate::TxnHandle,
        decision: Option<crate::TransactionOutcome>,
    ) -> TCResult<Arc<Participation>> {
        if decision.is_none() {
            txn.claim_cluster(&self.path, &self.protocol)?;
        } else {
            // A returning decision may omit the destination's retained leadership.
            // An untouched replica must prove it before creating a sealed entry.
            let existing = self.participation.lock().get(&txn.id()).cloned();
            if let Some(existing) = existing {
                let (owner, leader) = txn.resource_authority(&self.path, decision)?;
                let existing =
                    existing.ok_or_else(|| TCError::conflict("namespace structure is reserved"))?;

                existing.verify(&owner, leader.as_ref())?;
                return Ok(existing);
            }
        }

        let (owner, leader) = txn.resource_authority(&self.path, decision)?;
        let leader = leader.ok_or_else(|| TCError::conflict("resource was not claimed"))?;
        self.verify_leader(txn, &leader).await?;
        let (current_owner, current_leader) = txn.resource_authority(&self.path, decision)?;
        if current_owner != owner || current_leader.as_ref() != Some(&leader) {
            return Err(TCError::conflict(
                "resource ownership changed during verification",
            ));
        }

        let mut entries = self.participation.lock();
        let participant = match entries.entry(txn.id()) {
            Entry::Occupied(entry) => {
                let existing = entry
                    .get()
                    .as_ref()
                    .ok_or_else(|| TCError::conflict("namespace structure is reserved"))?;

                existing.verify(&owner, Some(&leader))?;
                Arc::clone(existing)
            }
            Entry::Vacant(entry) => {
                let participant = Arc::new(Participation::new(owner, leader));
                if decision.is_some() {
                    participant.seal()?;
                }

                entry.insert(Some(Arc::clone(&participant)));
                participant
            }
        };

        Ok(participant)
    }

    // The call ends with the operation, even if its result retains the transaction.
    async fn dispatch_with_txn<R, F: Future<Output = TCResult<R>>>(
        self: Arc<Self>,
        txn: &crate::TxnHandle,
        method: tc_ir::Method,
        suffix: &[PathSegment],
        apply: impl FnOnce(Arc<Self>, crate::TxnHandle) -> F,
    ) -> TCResult<R> {
        if method == tc_ir::Method::Get
            && (suffix.is_empty() || is_replica_route(suffix))
            && txn.is_unclaimed_read()
        {
            apply(self, txn.clone()).await
        } else {
            self.with_txn(txn, apply).await
        }
    }

    async fn with_txn<R, F: Future<Output = TCResult<R>>>(
        self: Arc<Self>,
        txn: &crate::TxnHandle,
        apply: impl FnOnce(Arc<Self>, crate::TxnHandle) -> F,
    ) -> TCResult<R> {
        let participant = self.participate(txn, None).await?;
        let (txn, _call) = txn.enter_resource(participant)?;
        apply(self, txn).await
    }

    async fn verify_leader(
        &self,
        txn: &crate::TxnHandle,
        (host, actor): &(pathlink::Link, String),
    ) -> TCResult<()> {
        if self.protocol.host() == host && actor == self.protocol.actor_id() {
            return Ok(());
        }

        self.replicas
            .read(txn.id())
            .await?
            .values()
            .any(|replica| replica.host() == host && replica.actor_id() == actor)
            .then_some(())
            .ok_or_else(|| TCError::unauthorized("resource leader is not an exact replica"))
    }
}
