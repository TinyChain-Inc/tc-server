use std::{fmt, future::Future, pin::Pin, sync::Arc};

use pathlink::PathSegment;
use semver::Version;
use tc_error::{TCError, TCResult};
use tc_ir::{Handler, Id, Map, Route, Scalar, Transact, TxnId};

use super::{Cluster, DirItem, REPLICAS, Resource};
use crate::{State, storage::ApplicationBlock};

impl Cluster<Dir<crate::service::Service>> {
    pub(crate) async fn recover(
        &self,
        txn_id: TxnId,
        mut transaction: impl FnMut(TxnId) -> TCResult<crate::TxnHandle> + Send,
    ) -> TCResult<()> {
        for service in self.state().items(txn_id).await? {
            Box::pin(service.state().recover(&mut transaction)).await?;
        }

        Ok(())
    }
}

impl<T> Cluster<Dir<T>>
where
    T: Send + Sync + 'static,
{
    pub(crate) fn load<F, Fut>(
        txn_id: TxnId,
        storage: txfs::Dir<TxnId, ApplicationBlock>,
        path: pathlink::PathBuf,
        root_name: &'static str,
        protocol: Arc<crate::ProtocolAuthority>,
        gateway: Arc<dyn crate::replication::ClusterGateway>,
        load_item: F,
    ) -> Pin<Box<dyn Future<Output = TCResult<Arc<Self>>> + Send>>
    where
        F: Fn(TxnId, txfs::Dir<TxnId, ApplicationBlock>) -> Fut + Clone + Send + Sync + 'static,
        Fut: Future<Output = TCResult<T>> + Send + 'static,
    {
        Box::pin(async move {
            let entries = storage
                .iter(txn_id)
                .await?
                .map(|(name, entry)| ((*name).clone(), (*entry).clone()))
                .collect::<Vec<_>>();
            let mut members = Vec::new();
            for (name, entry) in entries {
                let txfs::DirEntry::Dir(child) = entry else {
                    return Err(TCError::bad_request(format!(
                        "application files appear before a version at {path}/{name}",
                    )));
                };
                let child_path = path.clone().append(name.clone());
                let member = if Version::parse(name.as_str()).is_ok() {
                    if child_path.len() < 4 {
                        return Err(TCError::bad_request(
                            "an application version requires a publisher and resource path",
                        ));
                    }
                    let identity = pathlink::Link::from(child_path);
                    crate::uri::validate_identity(&identity, root_name)?;
                    let item = load_item(txn_id, txfs::Dir::load_owned(child).await?).await?;
                    DirEntry::Item(Cluster::new(
                        identity.path().clone(),
                        item,
                        Arc::clone(&protocol),
                        Arc::clone(&gateway),
                    ))
                } else {
                    if crate::uri::reserved_segment(&name) {
                        return Err(TCError::bad_request("reserved application storage segment"));
                    }

                    DirEntry::Dir(
                        Self::load(
                            txn_id,
                            txfs::Dir::load_owned(child).await?,
                            child_path,
                            root_name,
                            Arc::clone(&protocol),
                            Arc::clone(&gateway),
                            load_item.clone(),
                        )
                        .await?,
                    )
                };

                members.push((name, member));
            }

            Ok(Cluster::new(
                path,
                Dir::from_committed(storage, members),
                protocol,
                gateway,
            ))
        })
    }
}

pub(crate) enum DirEntry<T> {
    Dir(Arc<Cluster<Dir<T>>>),
    Item(Arc<Cluster<T>>),
}

impl<T: Send + Sync + 'static> Cluster<Dir<T>> {
    pub(super) async fn lookup_exact(
        self: Arc<Self>,
        txn: &crate::TxnHandle,
        path: &[PathSegment],
        missing: impl FnOnce() -> TCError,
    ) -> TCResult<DirEntry<T>> {
        match self.lookup(txn, path).await? {
            ([], entry) => Ok(entry),
            _ => Err(missing()),
        }
    }

    pub(crate) async fn decide_exact(
        self: Arc<Self>,
        txn: &crate::TxnHandle,
        path: &[PathSegment],
        outcome: crate::TransactionOutcome,
    ) -> TCResult<()>
    where
        T: Transact,
    {
        let entry = self
            .lookup_exact(txn, path, || {
                TCError::conflict("transaction decision requires an exact resource")
            })
            .await?;

        with_cluster!(entry, cluster => cluster.decide(txn, outcome).await)
    }

    pub(crate) async fn exact_hash(
        self: Arc<Self>,
        txn: &crate::TxnHandle,
        path: &[PathSegment],
    ) -> TCResult<[u8; 32]>
    where
        T: Resource,
    {
        let entry = self
            .lookup_exact(txn, path, || TCError::not_found("bootstrap resource"))
            .await?;

        with_cluster!(entry, cluster => cluster
            .with_txn(txn, |cluster, txn| async move { cluster.state().hash(&txn).await })
            .await)
    }

    pub(crate) async fn lookup_item(
        self: Arc<Self>,
        txn: &crate::TxnHandle,
        path: &[PathSegment],
    ) -> TCResult<Option<Arc<Cluster<T>>>> {
        match self.lookup(txn, path).await? {
            ([], DirEntry::Item(cluster)) => Ok(Some(cluster)),
            ([], DirEntry::Dir(_)) => Err(TCError::conflict("application path is not an item")),
            _ => Ok(None),
        }
    }
}

impl<T> Clone for DirEntry<T> {
    fn clone(&self) -> Self {
        with_cluster!(self, cluster, wrap => wrap(Arc::clone(cluster)))
    }
}

impl<T> fmt::Debug for DirEntry<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        with_cluster!(self, cluster => cluster.fmt(f))
    }
}

impl<T> Transact for DirEntry<T>
where
    T: Send + Sync + Transact + 'static,
{
    #[expect(
        clippy::manual_async_fn,
        reason = "explicit Send breaks recursive directory future inference"
    )]
    fn commit(&self, txn_id: TxnId) -> impl Future<Output = TCResult<()>> + Send {
        async move {
            with_cluster!(self, cluster => {
                if cluster.reserved_by_parent(&txn_id) {
                    // Only a reserved directory recurses into its children.
                    Box::pin(cluster.commit(txn_id)).await?;
                }
            });

            Ok(())
        }
    }

    #[expect(
        clippy::manual_async_fn,
        reason = "explicit Send breaks recursive directory future inference"
    )]
    fn rollback(&self, txn_id: &TxnId) -> impl Future<Output = TCResult<()>> + Send {
        async move {
            with_cluster!(self, cluster => {
                if cluster.reserved_by_parent(txn_id) {
                    Box::pin(cluster.rollback(txn_id)).await?;
                }
            });

            Ok(())
        }
    }

    fn finalize(&self, cutoff: &TxnId) -> impl Future<Output = TCResult<()>> + Send {
        Box::pin(async move { with_cluster!(self, cluster => cluster.finalize(cutoff).await) })
    }
}

pub(crate) struct Dir<T> {
    storage: txfs::Dir<TxnId, ApplicationBlock>,
    members: txn_lock::map::TxnMapLock<TxnId, Id, DirEntry<T>>,
}

impl<T> fmt::Debug for Dir<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("recursive application directory")
    }
}

impl<T> Dir<T> {
    fn from_committed(
        storage: txfs::Dir<TxnId, ApplicationBlock>,
        members: impl IntoIterator<Item = (Id, DirEntry<T>)>,
    ) -> Self {
        Self {
            storage,
            members: txn_lock::map::TxnMapLock::from_committed(members),
        }
    }
}

impl<T> Dir<T>
where
    T: Send + Sync + 'static,
{
    pub(crate) async fn items(&self, txn_id: TxnId) -> TCResult<Vec<Arc<Cluster<T>>>> {
        let mut items = Vec::new();
        self.visit_items(txn_id, &mut |item| {
            items.push(Arc::clone(item));
            Ok(())
        })
        .await?;

        Ok(items)
    }

    pub(crate) fn visit_items<'a>(
        &'a self,
        txn_id: TxnId,
        visit: &'a mut (impl FnMut(&Arc<Cluster<T>>) -> TCResult<()> + Send),
    ) -> Pin<Box<dyn Future<Output = TCResult<()>> + Send + 'a>> {
        Box::pin(async move {
            let entries = self.members.iter(txn_id).await.map_err(TCError::from)?;
            for (_, entry) in entries {
                match &*entry {
                    DirEntry::Dir(dir) => dir.state().visit_items(txn_id, visit).await?,
                    DirEntry::Item(item) => visit(item)?,
                }
            }

            Ok(())
        })
    }

    pub(super) async fn entries(&self, txn_id: TxnId) -> TCResult<Map<bool>> {
        Ok(self
            .members
            .iter(txn_id)
            .await
            .map_err(TCError::from)?
            .map(|(name, entry)| ((*name).clone(), matches!(&*entry, DirEntry::Dir(_))))
            .collect())
    }

    async fn entry(&self, txn_id: TxnId, name: &Id) -> TCResult<Option<DirEntry<T>>> {
        self.members
            .get(txn_id, name)
            .await
            .map_err(TCError::from)
            .map(|entry| entry.map(|entry| entry.clone()))
    }

    async fn create_storage(
        &self,
        txn_id: TxnId,
        name: &Id,
    ) -> TCResult<txfs::Dir<TxnId, ApplicationBlock>> {
        let storage = self.storage.create_dir(txn_id, name.clone()).await?;
        Ok(txfs::Dir::load_owned(storage).await?)
    }

    async fn create(&self, txn_id: TxnId, name: Id, value: DirEntry<T>) -> TCResult<()> {
        use txn_lock::map::Entry;

        match self
            .members
            .entry(txn_id, name)
            .await
            .map_err(TCError::from)?
        {
            Entry::Vacant(entry) => {
                entry.insert(value)?;
                Ok(())
            }
            Entry::Occupied(_) => Err(TCError::conflict(
                "an application entry already occupies this path",
            )),
        }
    }

    // Cut the highest branch containing just this item. Descendants still
    // belong to the original tree and need no individual storage deletions.
    async fn remove(txn_id: TxnId, mut ancestors: Vec<(Arc<Cluster<Self>>, &Id)>) -> TCResult<()> {
        let (mut parent, mut name) = ancestors.pop().expect("resolved an application item");
        while let Some(ancestor) = ancestors.pop() {
            if parent.state.members.len(txn_id).await? != 1 {
                break;
            }

            (parent, name) = ancestor;
        }

        parent
            .state
            .members
            .remove(txn_id, name)
            .await?
            .ok_or_else(|| TCError::not_found(name.to_string()))?;

        if !parent.state.storage.delete(txn_id, name.clone()).await? {
            return Err(TCError::internal("missing application storage"));
        }

        Ok(())
    }
}

impl<T> Cluster<Dir<T>>
where
    T: Send + Sync + 'static,
{
    pub(super) async fn lookup<'a>(
        self: Arc<Self>,
        txn: &crate::TxnHandle,
        path: &'a [PathSegment],
    ) -> TCResult<(&'a [PathSegment], DirEntry<T>)> {
        self.walk(txn, path, |_, _| {}).await
    }

    async fn walk<'a>(
        mut self: Arc<Self>,
        txn: &crate::TxnHandle,
        mut path: &'a [PathSegment],
        mut visit: impl FnMut(Arc<Self>, &'a Id),
    ) -> TCResult<(&'a [PathSegment], DirEntry<T>)> {
        loop {
            let Some((segment, suffix)) = path.split_first() else {
                return Ok((path, DirEntry::Dir(self)));
            };

            if segment.as_str() == REPLICAS {
                return Ok((path, DirEntry::Dir(self)));
            }

            let entry = self.state.entry(txn.id(), segment).await?;
            match entry {
                Some(DirEntry::Dir(dir)) => {
                    visit(self, segment);
                    self = dir;
                    path = suffix;
                }
                Some(DirEntry::Item(item)) => {
                    visit(self, segment);
                    return Ok((suffix, DirEntry::Item(item)));
                }
                None => {
                    return Ok((path, DirEntry::Dir(self)));
                }
            }
        }
    }

    pub(crate) async fn install_definition(
        self: &Arc<Self>,
        txn: &crate::TxnHandle,
        key: Scalar,
        value: State,
    ) -> TCResult<()>
    where
        T: DirItem,
    {
        let crate::Definition(identity, definition) = crate::Definition::try_from((key, value))?;
        Arc::clone(self)
            .install(txn, &identity, || {
                T::parse_definition(&identity, definition)
            })
            .await
    }

    pub(crate) async fn install(
        self: Arc<Self>,
        txn: &crate::TxnHandle,
        identity: &pathlink::Link,
        analyze: impl FnOnce() -> TCResult<T::Definition> + Send,
    ) -> TCResult<()>
    where
        T: DirItem,
    {
        let kind = self.path()[0].as_str();
        let path = crate::uri::validate_identity(identity, kind)?;

        if !txn.may_mutate(identity, self.path()) {
            return Err(TCError::unauthorized(format!(
                "unauthorized {kind} install"
            )));
        }

        let mut edit = txn.edit_membership()?;
        let input = analyze()?;
        let mut ancestors = Vec::new();
        match self
            .clone()
            .walk(txn, path, |dir, name| ancestors.push((dir, name)))
            .await?
        {
            ([], DirEntry::Item(cluster)) => {
                if cluster.state().matches(&input) {
                    Ok(())
                } else {
                    Err(TCError::conflict(format!(
                        "immutable application version {identity} has conflicting content"
                    )))
                }
            }
            (_, DirEntry::Item(_)) => Err(TCError::conflict(
                "an application item blocks this immutable identity",
            )),
            (unmatched, DirEntry::Dir(cluster)) => {
                if unmatched.is_empty() {
                    return Err(TCError::conflict(
                        "a directory already occupies this immutable identity",
                    ));
                }

                self.check_structure(txn, &ancestors, &cluster).await?;
                T::validate_install(txn, &input).await?;
                let peers = self.replication_peers(txn).await?;
                let replication = (!peers.is_empty()).then(|| T::replication(identity, &input));
                cluster.create_item(txn, unmatched, identity, input).await?;

                if let Some((key, value)) = replication {
                    self.replicate(
                        txn,
                        &mut edit,
                        &peers,
                        &self.path().clone().into(),
                        key,
                        Some(value),
                    )
                    .await?;
                }

                Ok(())
            }
        }
    }

    async fn reserve_descendants(&self, txn: &crate::TxnHandle) -> TCResult<()> {
        let txn_id = txn.id();

        // Every subsequent insertion reserves new descendants before publication.
        txn.reserve_descendants(|| async {
            let mut pending = vec![self.state.members.clone()];
            while let Some(directory) = pending.pop() {
                let entries = directory.iter(txn_id).await?;
                for (_, entry) in entries {
                    with_cluster!(&*entry, child => child.reserve_structure(txn_id)?);
                    if let DirEntry::Dir(child) = &*entry {
                        pending.push(child.state.members.clone());
                    }
                }
            }

            Ok(())
        })
        .await
    }

    // Check only the path resolved under this edit's permit. The namespace
    // reservation is reusable, but replica membership can change between edits.
    async fn check_structure<U>(
        &self,
        txn: &crate::TxnHandle,
        ancestors: &[(Arc<Self>, &Id)],
        target: &Cluster<U>,
    ) -> TCResult<()> {
        self.reserve_descendants(txn).await?;
        if ancestors.is_empty() {
            return Ok(());
        }

        let txn_id = txn.id();
        let identities = self.replica_identities(txn_id).await?;
        let check = |actual| {
            if actual == identities {
                Ok(())
            } else {
                Err(TCError::conflict(
                    "structural mutation requires matching namespace replica sets",
                ))
            }
        };

        for (ancestor, _) in &ancestors[1..] {
            check(ancestor.replica_identities(txn_id).await?)?;
        }

        check(target.replica_identities(txn_id).await?)
    }

    // Lookup has already consumed the existing prefix of this validated identity.
    // Create each missing directory once, reserving it before publication.
    async fn create_item(
        mut self: Arc<Self>,
        txn: &crate::TxnHandle,
        path: &[Id],
        identity: &pathlink::Link,
        definition: T::Definition,
    ) -> TCResult<()>
    where
        T: DirItem,
    {
        let Some((version, parents)) = path.split_last() else {
            return Err(TCError::bad_request("an application item requires a name"));
        };

        for name in parents {
            let storage = self.state.create_storage(txn.id(), name).await?;
            let child = self
                .new_child(txn.id(), name, Dir::from_committed(storage, []))
                .await?;

            self.state
                .create(txn.id(), name.clone(), DirEntry::Dir(Arc::clone(&child)))
                .await?;

            self = child;
        }

        let storage = self.state.create_storage(txn.id(), version).await?;
        let item = T::create(txn, storage, identity.clone(), definition).await?;
        let child = self.new_child(txn.id(), version, item).await?;
        self.state
            .create(txn.id(), version.clone(), DirEntry::Item(child))
            .await
    }
}

impl<T> Cluster<Dir<T>>
where
    T: DirItem,
{
    pub(crate) fn dispatch<'a, Namespace>(
        self: Arc<Self>,
        txn: &'a crate::TxnHandle,
        target: &'a pathlink::Link,
        method: tc_ir::Method,
        body: Option<crate::State>,
        namespace: &'a Namespace,
    ) -> impl Future<Output = TCResult<crate::State>> + Send + 'a
    where
        Namespace: Sync + 'a,
        for<'handler> &'handler Namespace: Handler<'handler, crate::State>,
    {
        // Keep the three concrete directory dispatch frames out of the kernel's
        // recursive application polling frame on ordinary worker stacks.
        Box::pin(async move {
            let segments = target.path().get(1..).unwrap_or_default();
            match self.clone().lookup(txn, segments).await? {
                (unmatched, DirEntry::Dir(cluster)) => {
                    if !unmatched.is_empty() && !super::is_replica_route(unmatched) {
                        return Err(TCError::not_found(target));
                    }

                    let apply = |cluster: Arc<Self>, txn: crate::TxnHandle| async move {
                        let handler = if segments.is_empty() && method == tc_ir::Method::Put {
                            Box::new(namespace) as Box<dyn Handler<'_, crate::State>>
                        } else {
                            Self::route_directory(&cluster, unmatched)
                                .ok_or_else(|| TCError::not_found(target))?
                        };

                        crate::kernel::invoke_handler(handler, &txn, method, body).await
                    };

                    cluster
                        .dispatch_with_txn(txn, method, unmatched, apply)
                        .await
                }
                (suffix, DirEntry::Item(cluster)) => {
                    if method == tc_ir::Method::Delete && suffix.is_empty() {
                        txn.check_write()?;
                        if !body.as_ref().is_some_and(State::is_none) {
                            return Err(TCError::bad_request(
                                "application deletion requires explicit null",
                            ));
                        }

                        if !txn.may_mutate(cluster.state().identity(), self.path()) {
                            return Err(TCError::unauthorized("unauthorized application deletion"));
                        }

                        return self
                            .with_txn(txn, |root, txn| async move {
                                // Routing selected the namespace. Resolve the current item
                                // again under exclusive admission before pruning its branch.
                                let mut edit = txn.edit_membership()?;
                                let mut ancestors = Vec::new();
                                let ([], DirEntry::Item(item)) = root
                                    .clone()
                                    .walk(&txn, segments, |dir, name| ancestors.push((dir, name)))
                                    .await?
                                else {
                                    return Err(TCError::not_found(target));
                                };

                                if !Arc::ptr_eq(&item, &cluster) {
                                    return Err(TCError::conflict(
                                        "application changed during deletion",
                                    ));
                                }

                                root.check_structure(&txn, &ancestors, &item).await?;
                                cluster.state().validate_delete(root.state(), &txn).await?;
                                let peers = root.replication_peers(&txn).await?;

                                Dir::remove(txn.id(), ancestors).await?;

                                root.replicate(
                                    &txn,
                                    &mut edit,
                                    &peers,
                                    cluster.state().identity(),
                                    Scalar::default(),
                                    None,
                                )
                                .await?;

                                Ok(crate::State::default())
                            })
                            .await;
                    }

                    cluster.invoke(txn, target, suffix, method, body).await
                }
            }
        })
    }

    fn route_directory<'a>(
        cluster: &'a Self,
        path: &[PathSegment],
    ) -> Option<Box<dyn Handler<'a, crate::State> + 'a>> {
        if super::is_replica_route(path) {
            cluster.replica_handler(path)
        } else {
            cluster.state().route(path)
        }
    }
}

impl<T> Transact for Dir<T>
where
    T: Send + Sync + Transact + 'static,
{
    async fn commit(&self, txn_id: TxnId) -> TCResult<()> {
        self.storage.commit(txn_id).await.map_err(TCError::from)?;
        let (members, _) = self.members.read_and_commit(txn_id).await?;
        for member in members.values() {
            member.commit(txn_id).await?;
        }
        Ok(())
    }

    async fn rollback(&self, txn_id: &TxnId) -> TCResult<()> {
        // A removed directory can itself have pending edits. Roll back both
        // the restored tree and unpublished owners before reclaiming storage.
        let (restored, discarded) = self.members.read_and_rollback(*txn_id).await?;
        for member in restored.values() {
            member.rollback(txn_id).await?;
        }

        if let Some(changes) = discarded {
            for member in changes.into_values().flatten() {
                member.rollback(txn_id).await?;
            }
        }

        self.storage.rollback(*txn_id).await.map_err(TCError::from)
    }

    async fn finalize(&self, cutoff: &TxnId) -> TCResult<()> {
        if let Some(members) = self.members.read_and_finalize(*cutoff)? {
            for member in members.values() {
                member.finalize(cutoff).await?;
            }
        }

        self.storage.finalize(*cutoff).await.map_err(TCError::from)
    }
}

impl<'a, T> Handler<'a, crate::State> for &'a Dir<T>
where
    T: Send + Sync + 'static,
{
    fn get<'txn>(self: Box<Self>) -> Option<tc_ir::GetHandler<'a, 'txn, crate::State>>
    where
        'txn: 'a,
    {
        Some(Box::new(move |txn, _key| {
            Box::pin(async move { self.entries(txn.id()).await.map(crate::State::from) })
        }))
    }
}

impl<T> Route<crate::State> for Dir<T>
where
    T: Send + Sync + 'static,
{
    fn route<'a>(
        &'a self,
        path: &[PathSegment],
    ) -> Option<Box<dyn Handler<'a, crate::State> + 'a>> {
        path.is_empty()
            .then(|| Box::new(self) as Box<dyn Handler<'a, crate::State>>)
    }
}

impl<T> Resource for Dir<T>
where
    T: Send + Sync + 'static,
{
    async fn reserve_membership(cluster: &Cluster<Self>, txn: &crate::TxnHandle) -> TCResult<()> {
        cluster.reserve_descendants(txn).await
    }

    async fn hash(&self, txn: &crate::TxnHandle) -> TCResult<[u8; 32]> {
        Ok(directory_digest(&self.entries(txn.id()).await?))
    }
}

pub(super) fn directory_digest(entries: &Map<bool>) -> [u8; 32] {
    use async_hash::{Hash, SequenceHash, Sha256};

    let mut digest = SequenceHash::<Sha256>::default();
    for (name, is_dir) in entries {
        digest.update_hash(&Hash::<Sha256>::hash((name, *is_dir)));
    }

    digest.finish().into()
}

#[cfg(test)]
#[path = "../../tests/support/cluster_dir.rs"]
mod tests;
