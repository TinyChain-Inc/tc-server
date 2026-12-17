use std::{
    collections::{BTreeSet, VecDeque},
    sync::Arc,
};

use tc_error::{TCError, TCResult};
use tc_ir::{Map, Scalar};
use tokio::sync::OwnedSemaphorePermit;
use tokio_util::task::task_tracker::TaskTrackerToken;

use super::{Cluster, Dir, DirItem, dir::DirEntry, replicas::replicas_link};
use crate::{auth::SignedToken, replication::Replica};

/// One bounded attempt, retained through publication and cancellation cleanup.
pub(crate) struct Bootstrap {
    kernel: crate::Kernel,
    seed: String,
    identity: Replica,
    _slot: OwnedSemaphorePermit,
    _request: TaskTrackerToken,
}

impl Bootstrap {
    pub(crate) fn new(
        kernel: crate::Kernel,
        seed: &str,
        identity: Replica,
        slot: OwnedSemaphorePermit,
        request: TaskTrackerToken,
    ) -> Self {
        Self {
            kernel,
            seed: seed.to_owned(),
            identity,
            _slot: slot,
            _request: request,
        }
    }

    async fn probe(
        self: &Arc<Self>,
        seed: &str,
        resource: &pathlink::Link,
        expected: Option<&Replica>,
    ) -> TCResult<(crate::TxnHandle, BootstrapSession)> {
        let (txn, owner) = self.kernel.bootstrap_txn(self).await?;
        self.exchange(&txn, owner, seed, resource, expected).await
    }

    async fn exchange(
        &self,
        txn: &crate::TxnHandle,
        owner: Arc<SignedToken>,
        seed: &str,
        resource: &pathlink::Link,
        expected: Option<&Replica>,
    ) -> TCResult<(crate::TxnHandle, BootstrapSession)> {
        let (replica, auth, state_hash) = self
            .kernel
            .bootstrap_child(seed, txn, resource, &self.identity, &owner)
            .await?;

        if expected.is_some_and(|expected| expected != &replica) {
            return Err(TCError::conflict("bootstrap peer identity changed"));
        }

        let token = Arc::clone(auth.signed().expect("verified bootstrap token"));
        let txn = txn.adopt_claims(&replica, Some(resource.path()), auth)?;
        Ok((
            txn,
            BootstrapSession {
                owner,
                token,
                replica,
                state_hash,
            },
        ))
    }
}

pub(crate) struct BootstrapSession {
    // Descendants use the original owner proof without the parent's leadership.
    owner: Arc<SignedToken>,
    token: Arc<SignedToken>,
    replica: Replica,
    state_hash: [u8; 32],
}

impl BootstrapSession {
    #[cfg(test)]
    pub(crate) fn with_hash(self, state_hash: [u8; 32]) -> Self {
        Self { state_hash, ..self }
    }

    pub(crate) fn token(&self) -> &str {
        self.token.jwt()
    }

    pub(crate) fn state_hash(&self) -> [u8; 32] {
        self.state_hash
    }
}

impl<T: DirItem> DirEntry<T> {
    pub(crate) async fn synchronize(
        &self,
        txn: &crate::TxnHandle,
        seed: &str,
        session: &BootstrapSession,
    ) -> TCResult<()> {
        match self {
            Self::Item(cluster) => cluster.state().synchronize(txn, seed, session).await,
            Self::Dir(_) => Ok(()),
        }
    }
}

impl<T: DirItem> Cluster<Dir<T>> {
    pub(crate) async fn bootstrap_resource<
        R: Send + 'static,
        F: Future<Output = TCResult<R>> + Send + 'static,
    >(
        self: &Arc<Self>,
        attempt: &Arc<Bootstrap>,
        resource: &pathlink::Link,
        installation: Option<pathlink::Label>,
        apply: impl FnOnce(crate::TxnHandle, BootstrapSession, DirEntry<T>, Vec<Replica>, usize) -> F
        + Send
        + 'static,
    ) -> TCResult<R> {
        // Each preflight ends before the next identity is allocated.
        let replicas = replicas_link(resource.path());
        let (expected, peers) = {
            let (txn, session) = attempt.probe(&attempt.seed, resource, None).await?;
            let peers = seed_replicas(&attempt.seed, session.token(), &txn, &replicas).await?;
            (session, peers)
        };

        for peer in &peers {
            if peer.host() == attempt.identity.host()
                && peer.actor_id() == attempt.identity.actor_id()
            {
                continue;
            }

            let (_, observed) = attempt.probe(peer.endpoint(), resource, Some(peer)).await?;
            if observed.state_hash() != expected.state_hash() {
                return Err(TCError::conflict(
                    "bootstrap peers have inconsistent identities or state",
                ));
            }
        }

        let (txn, session) = attempt
            .probe(&attempt.seed, resource, Some(&expected.replica))
            .await?;

        let current = seed_replicas(&attempt.seed, session.token(), &txn, &replicas).await?;
        if current != peers || session.state_hash() != expected.state_hash() {
            return Err(TCError::conflict(
                "replica membership or state changed during bootstrap",
            ));
        }

        // Reserve one definition before staging anything. The copy installs
        // sequentially, so the same lease covers the whole namespace decision.
        let (limit, bytes) = attempt
            .kernel
            .admit_body(installation, None, txn.deadline())
            .await?;

        let suffix = resource
            .path()
            .strip_prefix(self.path().as_ref())
            .ok_or_else(|| TCError::not_found("bootstrap resource"))?;

        let entry = txn
            .deadline()
            .run(
                self.clone()
                    .lookup_exact(&txn, suffix, || TCError::not_found("bootstrap resource")),
            )
            .await?;

        // Publish the authenticated seed to this transaction before it can deliver
        // a decision. No suspension between staging and handing work to the host.
        txn.deadline()
            .run(async {
                with_cluster!(&entry, cluster => cluster.add_replica(&txn, session.replica.clone()).await)
            })
            .await?;

        let (result, _, _) = attempt
            .kernel
            .run_mutation(txn, (Arc::clone(attempt), bytes), move |work| async move {
                with_cluster!(entry, cluster, wrap => cluster
                    .with_txn(&work, |cluster, txn| apply(txn, session, wrap(cluster), current, limit))
                    .await)
            })
            .await?;

        Ok(result)
    }

    pub(crate) async fn bootstrap(
        self: &Arc<Self>,
        attempt: &Arc<Bootstrap>,
    ) -> TCResult<BTreeSet<String>> {
        let root = pathlink::Link::from(self.path().clone());
        let installation = crate::uri::installation_root(crate::Method::Put, &root);
        let directory = self.clone();
        let source = Arc::clone(attempt);
        let resources = self
            .bootstrap_resource(
                attempt,
                &root,
                installation,
                move |txn, session, _, _, limit| async move {
                    seed_tree(&directory, &source, session, &txn, limit).await
                },
            )
            .await?;

        let mut peers = BTreeSet::new();
        for resource in resources {
            peers.extend(self.join(attempt, &resource).await?);
        }

        Ok(peers)
    }

    async fn join(
        self: &Arc<Self>,
        attempt: &Arc<Bootstrap>,
        resource: &pathlink::Link,
    ) -> TCResult<BTreeSet<String>> {
        let replicas = replicas_link(resource.path());
        let gateway = Arc::clone(&self.gateway);
        let source = Arc::clone(attempt);
        let target = replicas.clone();
        let (peers, known, hash) = self
            .bootstrap_resource(
                attempt,
                resource,
                None,
                move |txn, session, entry, mut learned, _| async move {
                    let attempt = source;
                    let replicas = target;
                    // Keep native restoration out of the recursive bootstrap polling frame.
                    Box::pin(entry.synchronize(&txn, &attempt.seed, &session)).await?;

                    learned.push(session.replica.clone());
                    let membership = txn
                        .branch()
                        .grant_claim(crate::Claim::new(replicas.clone(), umask::USER_WRITE))?;

                    learned.retain(|peer| {
                        peer.host() != attempt.identity.host()
                            || peer.actor_id() != attempt.identity.actor_id()
                    });

                    let peers = learned
                        .iter()
                        .map(|peer| peer.endpoint().to_owned())
                        .collect();

                    with_cluster!(&entry, cluster => cluster
                    .put_replicas(&membership, || Ok((learned, session.state_hash())))
                    .await?);

                    {
                        let _permit = txn.admit_outbound().await?;
                        gateway
                            .write(
                                session.replica.endpoint(),
                                session.token(),
                                &txn,
                                &replicas,
                                Scalar::from(tc_value::Value::from(
                                    attempt.identity.endpoint().to_owned(),
                                )),
                                Some(attempt.identity.put_state(session.state_hash())),
                            )
                            .await?;
                    }

                    let known = with_cluster!(entry, cluster => cluster.replicas(txn.id()).await?);

                    Ok((peers, known, session.state_hash()))
                },
            )
            .await?;

        // All peers recognize the joining host. The fresh local owner leads
        // convergence and signs its own decision, without a participant branch.
        let (txn, _) = attempt.kernel.bootstrap_txn(attempt).await?;
        let txn = txn.grant_claim(crate::Claim::new(replicas, umask::USER_WRITE))?;
        let root = self.clone();
        let suffix = resource.path()[self.path().len()..].to_vec();
        attempt
            .kernel
            .run_mutation(txn, Arc::clone(attempt), move |work| async move {
                let entry = root
                    .lookup_exact(&work, &suffix, || TCError::not_found("bootstrap resource"))
                    .await?;

                with_cluster!(entry, cluster => cluster.with_txn(&work, |cluster, txn| async move {
                    cluster.announce_replicas(&txn, known, hash).await
                }).await)
            })
            .await?;

        Ok(peers)
    }
}

async fn seed_tree<T: DirItem>(
    root: &Arc<Cluster<Dir<T>>>,
    attempt: &Bootstrap,
    session: BootstrapSession,
    txn: &crate::TxnHandle,
    definition_limit: usize,
) -> TCResult<Vec<pathlink::Link>> {
    let Bootstrap { kernel, seed, .. } = attempt;
    let namespace = pathlink::Link::from(root.path().clone());
    let mut directories = VecDeque::from([(namespace.clone(), session)]);

    let mut resources = Vec::new();
    let mut items = Vec::new();
    while let Some((directory, session)) = directories.pop_front() {
        resources.push(directory.clone());
        let entries = crate::replication::read_seed::<Map<bool>>(
            seed,
            session.token(),
            txn,
            &directory,
            (),
            txn.request_body_limit(),
        )
        .await?;

        if super::dir::directory_digest(&entries) != session.state_hash {
            return Err(TCError::conflict(
                "seed directory differs from its authenticated digest",
            ));
        }

        match root
            .clone()
            .lookup(txn, &directory.path()[root.path().len()..])
            .await?
        {
            ([], DirEntry::Dir(cluster)) => {
                for (name, is_directory) in cluster.state().entries(txn.id()).await? {
                    if entries.get(&name) != Some(&is_directory) {
                        return Err(TCError::conflict(
                            "seed directory does not contain the local resource tree",
                        ));
                    }
                }
            }
            (_, DirEntry::Dir(_)) => {}
            (_, DirEntry::Item(_)) => {
                return Err(TCError::conflict(
                    "seed directory conflicts with a local application",
                ));
            }
        }

        for (name, is_directory) in entries.into_iter().rev() {
            let child: pathlink::Link = directory.path().clone().append(name).into();
            // Existing descendants remain under the namespace decision.
            let (branch, child_session) = attempt
                .exchange(
                    &txn.branch(),
                    Arc::clone(&session.owner),
                    seed,
                    &child,
                    Some(&session.replica),
                )
                .await?;

            match root
                .clone()
                .lookup(txn, &child.path()[root.path().len()..])
                .await?
            {
                ([], entry) if matches!(entry, DirEntry::Dir(_)) == is_directory => {
                    with_cluster!(entry, cluster => {
                        cluster.reserve_structure(txn.id())?;
                        cluster.add_replica(&branch, child_session.replica.clone()).await?;
                    });
                }
                ([_, ..], DirEntry::Dir(_)) => {}
                _ => {
                    return Err(TCError::conflict(
                        "seed resource conflicts with the local namespace",
                    ));
                }
            }

            if is_directory {
                directories.push_back((child, child_session));
            } else {
                let state = crate::replication::read_seed::<tc_ir::Scalar>(
                    seed,
                    child_session.token(),
                    txn,
                    &child,
                    (),
                    definition_limit,
                )
                .await?;

                kernel
                    .install_seed_item(txn, &namespace, child.clone(), state)
                    .await?;

                let item = root
                    .clone()
                    .lookup_item(txn, &child.path()[root.path().len()..])
                    .await?
                    .ok_or_else(|| {
                        TCError::conflict("seed installation did not create the expected identity")
                    })?;

                if item
                    .state()
                    .immutable_digest()
                    .is_some_and(|hash| hash != child_session.state_hash)
                {
                    return Err(TCError::conflict(
                        "seed definition differs from its authenticated digest",
                    ));
                }

                items.push(child);
            }
        }
    }

    resources.extend(items);
    Ok(resources)
}

pub(crate) async fn seed_replicas(
    seed: &str,
    token: &str,
    txn: &crate::TxnHandle,
    target: &pathlink::Link,
) -> TCResult<Vec<Replica>> {
    let mut replicas = crate::replication::read_seed::<Vec<Replica>>(
        seed,
        token,
        txn,
        target,
        (),
        crate::replication::MAX_PEER_RESPONSE_BYTES,
    )
    .await?;

    replicas.sort_unstable_by(|left, right| left.endpoint().cmp(right.endpoint()));
    let mut actors = BTreeSet::new();
    let mut keys = BTreeSet::new();
    if replicas.iter().any(|peer| {
        !actors.insert(peer.actor_id()) || !keys.insert(peer.verifying_key().to_bytes())
    }) || replicas
        .windows(2)
        .any(|pair| pair[0].endpoint() == pair[1].endpoint())
    {
        return Err(TCError::bad_gateway("seed returned a duplicate replica"));
    }

    Ok(replicas)
}
