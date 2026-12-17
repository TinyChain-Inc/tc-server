use std::{collections::BTreeSet, sync::Arc};

use pathlink::PathSegment;
use safecast::TryCastFrom;
use tc_error::{TCError, TCResult};
use tc_ir::{DeleteHandler, GetHandler, Handler, PutHandler, Scalar, Transact, TxnId};

use super::{Cluster, Resource, participation::Membership};

struct ReplicaHandler<'a, T> {
    cluster: &'a Cluster<T>,
    endpoint: Option<String>,
}

impl<T> Cluster<T> {
    fn leads(&self, txn: &crate::TxnHandle) -> bool {
        txn.led_by(&self.path, self.protocol.host(), self.protocol.actor_id())
    }

    #[cfg(any(feature = "http-client", test))]
    pub(super) async fn replicas(
        &self,
        txn_id: TxnId,
    ) -> TCResult<Vec<crate::replication::Replica>> {
        Ok(self
            .replicas
            .read(txn_id)
            .await?
            .values()
            .cloned()
            .collect())
    }

    async fn replica_endpoints(&self, txn_id: TxnId) -> TCResult<BTreeSet<String>> {
        Ok(self.replicas.read(txn_id).await?.keys().cloned().collect())
    }

    // Endpoint and voting identity are both unique across the same membership version.
    pub(super) async fn add_replica(
        &self,
        txn: &crate::TxnHandle,
        replica: crate::replication::Replica,
    ) -> TCResult<()> {
        let mut members = self.replicas.write(txn.id()).await?;
        if let Some(existing) = members.get(replica.endpoint()) {
            return if existing == &replica {
                Ok(())
            } else {
                Err(TCError::conflict("replica endpoint has another identity"))
            };
        }

        let key = replica.verifying_key().to_bytes();
        if self.protocol.actor_id() == replica.actor_id()
            || self.protocol.verifying_key().to_bytes() == key
            || members.values().any(|peer| {
                peer.actor_id() == replica.actor_id() || peer.verifying_key().to_bytes() == key
            })
        {
            return Err(TCError::conflict("duplicate replica identity"));
        }

        txn.register_peer_identity(&replica)?;
        members.insert(replica.endpoint().to_owned(), replica);
        Ok(())
    }

    pub(super) async fn replica_identities(
        &self,
        txn_id: TxnId,
    ) -> TCResult<BTreeSet<(pathlink::Link, String, Vec<u8>)>> {
        let key = self.protocol.verifying_key();
        let mut identities = BTreeSet::from([(
            self.protocol.host().clone(),
            self.protocol.actor_id().to_owned(),
            key.to_bytes(),
        )]);

        for replica in self.replicas.read(txn_id).await?.values() {
            identities.insert((
                replica.host().clone(),
                replica.actor_id().to_owned(),
                replica.verifying_key().to_bytes(),
            ));
        }

        Ok(identities)
    }

    pub(crate) async fn replication_peers(
        &self,
        txn: &crate::TxnHandle,
    ) -> TCResult<BTreeSet<String>> {
        if self.leads(txn) {
            self.replica_endpoints(txn.id()).await
        } else {
            Ok(BTreeSet::new())
        }
    }

    pub(crate) async fn replicate(
        &self,
        txn: &crate::TxnHandle,
        membership: &mut Membership<'_>,
        peers: &BTreeSet<String>,
        target: &pathlink::Link,
        key: Scalar,
        value: Option<crate::State>,
    ) -> TCResult<()> {
        if peers.is_empty() {
            return Ok(());
        }

        let failed = crate::replication::forward_write(
            peers,
            peers.len().div_ceil(2),
            txn,
            target,
            key,
            value,
            self.gateway.as_ref(),
        )
        .await?;

        if failed.is_empty() {
            return Ok(());
        }

        membership.exclusive()?;
        self.replicas
            .write(txn.id())
            .await?
            .retain(|endpoint, _| !failed.contains(endpoint.as_str()));

        let delivered: BTreeSet<_> = peers
            .iter()
            .filter(|endpoint| !failed.contains(endpoint.as_str()))
            .cloned()
            .collect();

        let target = replicas_link(&self.path);
        for endpoint in failed {
            crate::replication::forward_write(
                &delivered,
                delivered.len(),
                txn,
                &target,
                Scalar::from(tc_value::Value::from(endpoint)),
                None,
                self.gateway.as_ref(),
            )
            .await?;
        }

        Ok(())
    }

    async fn replicate_membership(
        &self,
        txn: &crate::TxnHandle,
        membership: &mut Membership<'_>,
        mut peers: BTreeSet<String>,
        endpoint: &str,
        value: Option<crate::State>,
    ) -> TCResult<()> {
        // A peer does not retain its own identity as a remote replica.
        peers.remove(endpoint);

        if peers.is_empty() {
            return Ok(());
        }

        let target = replicas_link(&self.path);
        let key = Scalar::from(tc_value::Value::from(endpoint.to_string()));
        self.replicate(txn, membership, &peers, &target, key, value)
            .await
    }

    pub(crate) async fn decide(
        self: &Arc<Self>,
        txn: &crate::TxnHandle,
        outcome: crate::txn::TransactionOutcome,
    ) -> TCResult<()>
    where
        T: Transact + 'static,
    {
        let participant = self.participate(txn, Some(outcome)).await?;
        let dependencies = participant.seal()?;
        let leads = participant.led_by(self.protocol.host(), self.protocol.actor_id());

        if !leads && txn.owns_invocation() {
            // Bootstrap may own the invocation on a joining replica while the
            // established resource leader remains on the seed host.
            let leader = self
                .replicas
                .read(txn.id())
                .await?
                .values()
                .find_map(|replica| {
                    participant
                        .led_by(replica.host(), replica.actor_id())
                        .then(|| replica.endpoint().to_owned())
                })
                .ok_or_else(|| TCError::conflict("resource leader has no replica endpoint"))?;

            self.gateway
                .deliver(&leader, txn, &self.path, outcome)
                .await?;
        }

        if leads {
            // Only the destination knows its retained leader. A valid signature
            // for another actor or resource cannot suppress delivery here.
            if participant.visited(txn, &self.path) {
                return Ok(());
            }

            let peers = self.replica_endpoints(txn.id()).await?;
            if !peers.is_empty() || !dependencies.is_empty() {
                let branch = &txn.decision_branch(&self.path, outcome)?;
                crate::replication::deliver_all(&dependencies, |target| async move {
                    if let Some(host) = target.host() {
                        let peer = crate::replication::normalize_peer(&host.to_string())?;
                        self.gateway
                            .deliver(&peer, branch, target.path(), outcome)
                            .await
                    } else {
                        branch.decide_local(target, outcome).await
                    }
                })
                .await?;

                crate::replication::deliver_all(&peers, |peer| async move {
                    self.gateway
                        .deliver(peer, branch, &self.path, outcome)
                        .await
                })
                .await?;
            }
        }

        txn.apply_local(Arc::clone(self), outcome).await
    }
}

impl<T: Resource> Cluster<T> {
    async fn checked_membership<R>(
        &self,
        txn: &crate::TxnHandle,
        input: impl FnOnce() -> TCResult<(R, [u8; 32])> + Send,
    ) -> TCResult<(R, [u8; 32])>
    where
        R: Send,
    {
        if !txn.may_mutate(&replicas_link(self.path()), self.path()) {
            return Err(TCError::unauthorized(
                "unauthorized replica membership mutation",
            ));
        }

        let (replicas, expected_hash) = input()?;
        T::reserve_membership(self, txn).await?;
        if self.state.hash(txn).await? != expected_hash {
            return Err(TCError::conflict(
                "replica state hash does not match this resource",
            ));
        }

        Ok((replicas, expected_hash))
    }

    #[cfg(feature = "http-client")]
    pub(super) async fn announce_replicas(
        &self,
        txn: &crate::TxnHandle,
        known: Vec<crate::replication::Replica>,
        hash: [u8; 32],
    ) -> TCResult<()> {
        let mut edit = txn.edit_membership()?;
        let (known, hash) = self.checked_membership(txn, || Ok((known, hash))).await?;
        if !self.leads(txn) || !self.replicas.read(txn.id()).await?.values().eq(&known) {
            return Err(TCError::conflict("membership changed before convergence"));
        }

        for replica in known {
            // An earlier delivery may have evicted a later member. Convergence
            // only advertises current records and never registers a peer.
            let peers = {
                let members = self.replicas.read(txn.id()).await?;
                if members.get(replica.endpoint()) != Some(&replica) {
                    continue;
                }

                members.keys().cloned().collect()
            };

            self.replicate_membership(
                txn,
                &mut edit,
                peers,
                replica.endpoint(),
                Some(replica.put_state(hash)),
            )
            .await?;
        }

        Ok(())
    }

    pub(super) async fn put_replicas<R>(
        &self,
        txn: &crate::TxnHandle,
        input: impl FnOnce() -> TCResult<(R, [u8; 32])> + Send,
    ) -> TCResult<()>
    where
        R: IntoIterator<Item = crate::replication::Replica, IntoIter: Send> + Send,
    {
        let mut edit = txn.edit_membership()?;
        let (replicas, expected_hash) = self.checked_membership(txn, input).await?;

        // Only membership changes within this batch. Re-evaluate the voting set
        // after every addition or eviction, without hashing the payload again.
        for replica in replicas {
            let peers = self.replication_peers(txn).await?;
            self.add_replica(txn, replica.clone()).await?;
            if !peers.is_empty() {
                self.replicate_membership(
                    txn,
                    &mut edit,
                    peers,
                    replica.endpoint(),
                    Some(replica.put_state(expected_hash)),
                )
                .await?;
            }
        }

        Ok(())
    }

    pub(super) fn replica_handler<'a>(
        &'a self,
        path: &[PathSegment],
    ) -> Option<Box<dyn Handler<'a, crate::State> + 'a>> {
        (path.len() <= 2).then(|| {
            Box::new(ReplicaHandler {
                cluster: self,
                endpoint: path.get(1).map(|segment| segment.as_str().to_string()),
            }) as Box<dyn Handler<'a, crate::State>>
        })
    }
}

impl<'a, T> Handler<'a, crate::State> for ReplicaHandler<'a, T>
where
    T: Resource,
{
    fn get<'txn>(self: Box<Self>) -> Option<GetHandler<'a, 'txn, crate::State>>
    where
        'txn: 'a,
    {
        Some(Box::new(move |txn, key| {
            Box::pin(async move {
                let endpoint = replica_key(self.endpoint.as_deref(), key)?;
                match endpoint {
                    Some(endpoint) => self
                        .cluster
                        .replicas
                        .read(txn.id())
                        .await?
                        .get(&endpoint)
                        .map(crate::State::from)
                        .ok_or_else(|| TCError::not_found(endpoint)),
                    None => Ok(crate::State::Tuple(
                        self.cluster
                            .replicas
                            .read(txn.id())
                            .await?
                            .values()
                            .map(crate::State::from)
                            .collect(),
                    )),
                }
            })
        }))
    }

    fn put<'txn>(self: Box<Self>) -> Option<PutHandler<'a, 'txn, crate::State>>
    where
        'txn: 'a,
    {
        Some(Box::new(move |txn, key, value| {
            Box::pin(async move {
                self.cluster
                    .put_replicas(txn, || {
                        if self.endpoint.is_some() {
                            return Err(TCError::bad_request(
                                "replica PUT must target the replicas collection",
                            ));
                        }

                        let endpoint = replica_key(None, key)?.ok_or_else(|| {
                            TCError::bad_request("replica PUT requires an endpoint key")
                        })?;

                        let (replica, expected_hash) =
                            crate::replication::Replica::from_put(endpoint, value)?;

                        Ok(([replica], expected_hash))
                    })
                    .await
            })
        }))
    }

    fn delete<'txn>(self: Box<Self>) -> Option<DeleteHandler<'a, 'txn, crate::State>>
    where
        'txn: 'a,
    {
        Some(Box::new(move |txn, key| {
            Box::pin(async move {
                if !txn.may_mutate(&replicas_link(self.cluster.path()), self.cluster.path()) {
                    return Err(TCError::unauthorized(
                        "unauthorized replica membership mutation",
                    ));
                }

                let endpoint = replica_key(self.endpoint.as_deref(), key)?
                    .ok_or_else(|| TCError::bad_request("replica DELETE requires an endpoint"))?;

                let mut edit = txn.edit_membership()?;
                if self
                    .cluster
                    .replicas
                    .read(txn.id())
                    .await?
                    .get(&endpoint)
                    .is_none()
                {
                    return Ok(());
                }

                T::reserve_membership(self.cluster, txn).await?;

                let peers = self.cluster.replication_peers(txn).await?;
                self.cluster
                    .replicas
                    .write(txn.id())
                    .await?
                    .remove(&endpoint);

                self.cluster
                    .replicate_membership(txn, &mut edit, peers, &endpoint, None)
                    .await
            })
        }))
    }
}

fn replica_key(path: Option<&str>, key: Scalar) -> TCResult<Option<String>> {
    let from_path = path.map(crate::replication::normalize_peer).transpose()?;
    let from_key = match tc_value::Value::opt_cast_from(key) {
        Some(tc_value::Value::None) => None,
        Some(tc_value::Value::String(endpoint)) => {
            Some(crate::replication::normalize_peer(&endpoint)?)
        }
        _ => {
            return Err(TCError::bad_request(
                "replica key must be an endpoint string",
            ));
        }
    };

    match (from_path, from_key) {
        (Some(path), Some(key)) if path != key => {
            Err(TCError::bad_request("conflicting replica keys"))
        }
        (path, key) => Ok(path.or(key)),
    }
}

pub(super) fn replicas_link(path: &pathlink::PathBuf) -> pathlink::Link {
    pathlink::Link::from(
        path.clone().append(
            super::REPLICAS
                .parse::<pathlink::PathSegment>()
                .expect("reserved replica segment"),
        ),
    )
}

#[cfg(test)]
#[path = "../../tests/support/integrity.rs"]
mod integrity_tests;
