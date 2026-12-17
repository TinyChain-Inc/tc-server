use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use pathlink::{Link, PathBuf, PathLabel, label, path_label};
use safecast::TryCastFrom;
use tc_error::{ErrorKind, TCError, TCResult};
use tc_ir::{IdRef, Map, OpDef, OpRef, Scalar, Subject, TCRef};
use tc_value::Value;
use tokio::sync::{mpsc, oneshot};

use super::{
    bind, complete, executable_service, execute, open_at_with_gateway, service_txn, stage_service,
};
use crate::{
    BoundRequest, Kernel, Method, State, TxnHandle,
    cluster::{Cluster, Resource},
    kernel::request::KernelTarget,
    txn::TransactionOutcome,
};

const A: PathLabel = path_label(&["service", "test", "a", "1.0.0"]);

const B: PathLabel = path_label(&["service", "test", "b", "1.0.0"]);

const C: PathLabel = path_label(&["service", "test", "c", "1.0.0"]);

const D: PathLabel = path_label(&["service", "test", "d", "1.0.0"]);

const APPEND: PathLabel = path_label(&["append"]);

const PURE: PathLabel = path_label(&["pure_post"]);

type PausedWrite = (TxnHandle, oneshot::Sender<TCResult<()>>);

#[derive(Default)]
struct Gateway {
    writes: Mutex<Vec<PathBuf>>,
    decisions: Mutex<Vec<PathBuf>>,
    pause: Mutex<Option<mpsc::Sender<PausedWrite>>>,
    fail: Mutex<Option<PathBuf>>,
}

crate::test_gateway::delegate_rpc!(crate, Gateway, crate::LocalGateway);

#[async_trait]
impl crate::replication::ClusterGateway for Gateway {
    async fn write(
        &self,
        _peer: &str,
        _token: &str,
        txn: &TxnHandle,
        target: &Link,
        _key: Scalar,
        value: Option<State>,
    ) -> TCResult<()> {
        self.writes.lock().unwrap().push(target.path().clone());
        if value.is_none() {
            return Ok(());
        }

        let pause = self.pause.lock().unwrap().clone();
        if let Some(pause) = pause {
            let (release, resumed) = oneshot::channel();
            pause.send((txn.clone(), release)).await.unwrap();
            resumed.await.unwrap()?;
        }

        Ok(())
    }

    async fn decide_resource(
        &self,
        _peer: &str,
        _token: &str,
        _txn: &TxnHandle,
        resource: &PathBuf,
        _outcome: TransactionOutcome,
    ) -> TCResult<()> {
        self.decisions.lock().unwrap().push(resource.clone());
        let mut fail = self.fail.lock().unwrap();
        if fail.as_ref() == Some(resource) {
            fail.take();
            Err(TCError::bad_gateway("injected decision failure"))
        } else {
            Ok(())
        }
    }
}

async fn install(
    kernel: &Kernel,
    identity: Link,
    definition: Scalar,
) -> Arc<Cluster<crate::service::Service>> {
    let txn = service_txn(kernel, &identity).await;
    stage_service(kernel, &txn, identity.clone(), definition).await;
    complete(txn, TransactionOutcome::Commit).await;

    register(kernel, identity, "http://replica.invalid").await
}

async fn register(
    kernel: &Kernel,
    identity: Link,
    endpoint: &str,
) -> Arc<Cluster<crate::service::Service>> {
    let join = service_txn(kernel, &identity).await.with_claims(vec![
        crate::Claim::new(identity.clone(), umask::Mode::all()),
        crate::Claim::new(
            identity.clone().append(label("replicas")),
            umask::USER_WRITE,
        ),
    ]);

    let cluster = kernel
        .test_services()
        .lookup_item(&join, &identity.path()[1..])
        .await
        .unwrap()
        .unwrap();

    let peer = crate::replication::test_replica(&join.id().to_string());
    let replica = crate::replication::Replica::new(
        endpoint.to_owned(),
        peer.host().clone(),
        peer.actor_id().to_owned(),
        peer.verifying_key().clone(),
    )
    .unwrap();

    let hash = cluster.state().hash(&join).await.unwrap();
    execute(
        kernel,
        Method::Put,
        &identity
            .path()
            .clone()
            .append(label("replicas"))
            .to_string(),
        Some(State::Tuple(vec![
            Value::from(replica.endpoint().to_owned()).into(),
            replica.put_state(hash),
        ])),
        join.clone(),
    )
    .await
    .unwrap();

    complete(join, TransactionOutcome::Commit).await;

    cluster
}

async fn request(kernel: &Kernel, txn: &TxnHandle, method: Method, target: Link) -> BoundRequest {
    let permit = kernel.admit_projection(txn.deadline()).await.unwrap();

    BoundRequest::new(
        kernel.clone(),
        method,
        KernelTarget::Application(target),
        txn.clone(),
        permit,
    )
}

#[test]
fn namespace_edits_exclude_overlapping_writes_until_replication_or_cancellation() {
    crate::test_runtime::run(|| async {
        let gateway = Arc::new(Gateway::default());
        let kernel = open_at_with_gateway(
            crate::txn::test_path("namespace-edits"),
            Duration::from_secs(60),
            false,
            gateway.clone(),
        )
        .await
        .unwrap();

        let identity = Link::from(A);
        let txn = bind(&kernel).await.with_claims(vec![
            crate::Claim::new(identity.clone(), umask::Mode::all()),
            crate::Claim::new("/service/replicas".parse().unwrap(), umask::USER_WRITE),
        ]);

        let root = kernel.test_services();
        let replica = crate::replication::test_replica("namespace");
        let hash = root.state().hash(&txn).await.unwrap();
        execute(
            &kernel,
            Method::Put,
            "/service/replicas",
            Some(State::Tuple(vec![
                Value::from(replica.endpoint().to_owned()).into(),
                replica.put_state(hash),
            ])),
            txn.clone(),
        )
        .await
        .unwrap();

        let (pause, mut paused) = mpsc::channel(1);
        *gateway.pause.lock().unwrap() = Some(pause);
        let delete = || {
            execute(
                &kernel,
                Method::Delete,
                "/service/test/a/1.0.0",
                Some(State::default()),
                txn.clone(),
            )
        };

        {
            let install = stage_service(&kernel, &txn, identity, Scalar::Map(Map::new()));
            tokio::pin!(install);
            let _pending = tokio::select! {
                paused = paused.recv() => paused.unwrap(),
                _ = &mut install => panic!("installation did not replicate"),
            };

            let result = tokio::time::timeout(Duration::from_secs(1), delete())
                .await
                .unwrap();

            assert_eq!(result.err().unwrap().code(), ErrorKind::Conflict);
        }

        delete().await.unwrap();
        complete(txn, TransactionOutcome::Rollback).await;
    });
}

#[test]
fn local_mutation_precedes_replica_work_and_invalid_work_is_not_forwarded() {
    crate::test_runtime::run(|| async {
        let gateway = Arc::new(Gateway::default());
        let kernel = open_at_with_gateway(
            crate::txn::test_path("local-first"),
            Duration::from_secs(60),
            false,
            gateway.clone(),
        )
        .await
        .unwrap();

        let identity = Link::from(A);
        install(&kernel, identity.clone(), executable_service(false)).await;
        gateway.writes.lock().unwrap().clear();
        gateway.decisions.lock().unwrap().clear();

        let invalid = service_txn(&kernel, &identity).await;
        let target = identity.clone().append(label("insert"));
        let bound = request(&kernel, &invalid, Method::Put, target.clone()).await;
        let error = bound
            .execute_state(Some(State::Tuple(vec![
                Value::from(1_u64).into(),
                Value::Tuple(vec![7_u64.into()]).into(),
            ])))
            .await
            .map(|_| ())
            .expect_err("malformed mutation");

        assert_eq!(error.code(), ErrorKind::BadRequest);
        assert!(gateway.writes.lock().unwrap().is_empty());

        let txn = service_txn(&kernel, &identity).await;
        let bound = request(&kernel, &txn, Method::Put, target).await;
        let (pause, mut paused) = mpsc::channel(1);
        *gateway.pause.lock().unwrap() = Some(pause);
        {
            let write = bound.execute_state(Some(State::Tuple(vec![
                Value::None.into(),
                Value::Tuple(vec![7_u64.into()]).into(),
            ])));

            let mut write = std::pin::pin!(write);
            let (forwarded, release) = tokio::time::timeout(Duration::from_secs(3), async {
                tokio::select! {
                    paused = paused.recv() => paused.unwrap(),
                    result = &mut write => panic!("write returned before its fanout: {:?}", result.map(|response| response.is_some())),
                }
            })
            .await
            .expect("write must reach replica fanout");

            let count = execute(
                &kernel,
                Method::Get,
                &identity.path().clone().append(label("count")).to_string(),
                None,
                forwarded,
            )
            .await
            .unwrap();

            assert_eq!(Value::opt_cast_from(count).unwrap(), Value::from(1_u64));
            assert!(!txn.is_locked());
            release.send(Ok(())).unwrap();
            tokio::time::timeout(Duration::from_secs(3), write)
                .await
                .expect("write completion")
                .unwrap();
        }

        assert!(txn.is_locked(), "commit precedes result projection");
        assert_eq!(gateway.writes.lock().unwrap().len(), 1);
        kernel.shutdown().await;
    });
}

#[test]
fn parallel_chain_writes_share_votes_but_cannot_evict_during_delivery() {
    crate::test_runtime::run(|| async {
        let gateway = Arc::new(Gateway::default());
        let kernel = open_at_with_gateway(
            crate::txn::test_path("shared-votes"),
            Duration::from_secs(60),
            false,
            gateway.clone(),
        )
        .await
        .unwrap();

        let identity = Link::from(A);
        let Scalar::Map(mut attrs) = executable_service(false) else {
            unreachable!()
        };

        let data = attrs.get("data").unwrap().clone();
        attrs.insert("other".parse().unwrap(), data);

        install(&kernel, identity.clone(), Scalar::Map(attrs)).await;
        let cluster = register(&kernel, identity.clone(), "http://second.invalid").await;
        let (pause, mut paused) = mpsc::channel(2);
        *gateway.pause.lock().unwrap() = Some(pause);

        for fail in [true, false] {
            let txn = service_txn(&kernel, &identity).await;
            let write = |path| {
                execute(
                    &kernel,
                    Method::Put,
                    path,
                    Some(State::Tuple(vec![
                        Value::None.into(),
                        Value::Tuple(vec![7_u64.into()]).into(),
                    ])),
                    txn.clone(),
                )
            };

            let mut first = std::pin::pin!(write("/service/test/a/1.0.0/data"));
            let mut second = std::pin::pin!(write("/service/test/a/1.0.0/other"));
            let mut releases = Vec::new();

            for write in [&mut first, &mut second] {
                for _ in 0..2 {
                    tokio::select! {
                        paused = paused.recv() => releases.push(paused.unwrap().1),
                        result = &mut *write => panic!("expected overlapping delivery: {:?}", result.err()),
                    }
                }
            }

            let mut releases = releases.into_iter();
            releases
                .next()
                .unwrap()
                .send(if fail {
                    Err(TCError::bad_gateway("unreachable peer"))
                } else {
                    Ok(())
                })
                .unwrap();

            releases.next().unwrap().send(Ok(())).unwrap();
            let result = first.await;

            if fail {
                assert_eq!(result.err().unwrap().code(), ErrorKind::Conflict);
            } else {
                result.unwrap();
            }

            assert_eq!(cluster.replication_peers(&txn).await.unwrap().len(), 2);

            for release in releases {
                release.send(Ok(())).unwrap();
            }

            second.await.unwrap();
            let outcome = if fail {
                TransactionOutcome::Rollback
            } else {
                TransactionOutcome::Commit
            };

            complete(txn.clone(), outcome).await;

            let read = service_txn(&kernel, &identity).await;
            for name in ["data", "other"] {
                let count = execute(
                    &kernel,
                    Method::Get,
                    &format!("{identity}/{name}/count"),
                    None,
                    read.clone(),
                )
                .await
                .unwrap();

                assert_eq!(
                    Value::opt_cast_from(count).unwrap(),
                    Value::from(u64::from(!fail))
                );
            }
        }

        kernel.shutdown().await;
    });
}

#[test]
fn cyclic_and_shared_dependencies_keep_complete_retry_obligations() {
    crate::test_runtime::run(|| async {
        let gateway = Arc::new(Gateway::default());
        let kernel = open_at_with_gateway(
            crate::txn::test_path("decision-topology"),
            Duration::from_secs(60),
            false,
            gateway.clone(),
        )
        .await
        .unwrap();

        let mut clusters = BTreeMap::new();
        for identity in [A, B, C, D] {
            let identity = Link::from(identity);
            let cluster = install(&kernel, identity.clone(), Scalar::Map(Map::new())).await;
            clusters.insert(identity, cluster);
        }

        for (edges, expected) in [
            (vec![(A, B), (B, A)], vec![(A, 1), (B, 1)]),
            (
                vec![(A, B), (A, C), (B, D), (C, D)],
                vec![(A, 1), (B, 1), (C, 1), (D, 2)],
            ),
        ] {
            let txn = bind(&kernel).await;
            // Only the outer call claims the coordinator. Dependent resources
            // establish their own leadership on independent signed branches.
            let (_, call) = clusters[&Link::from(A)].enter(&txn).await.unwrap();
            drop(call);
            for identity in [B, C, D] {
                let (_, call) = clusters[&Link::from(identity)]
                    .enter(&txn.branch())
                    .await
                    .unwrap();

                drop(call);
            }

            for (source, target) in &edges {
                let (branch, call) = clusters[&Link::from(*source)]
                    .enter(&txn.branch())
                    .await
                    .unwrap();

                branch.test_record_dependency(&Link::from(*target)).unwrap();
                drop(call);
            }

            txn.lock_coordinator(TransactionOutcome::Commit).unwrap();

            let root = &clusters[&Link::from(A)];
            gateway.decisions.lock().unwrap().clear();
            *gateway.fail.lock().unwrap() = Some(PathBuf::from(B));
            let error = tokio::time::timeout(
                Duration::from_secs(3),
                root.decide(&txn, TransactionOutcome::Commit),
            )
            .await
            .expect("cyclic decisions must terminate")
            .unwrap_err();

            assert_eq!(error.code(), ErrorKind::BadGateway);
            eprintln!(
                "decision deliveries before injected failure: {:?}",
                gateway.decisions.lock().unwrap()
            );

            gateway.decisions.lock().unwrap().clear();
            tokio::time::timeout(
                Duration::from_secs(3),
                root.decide(&txn, TransactionOutcome::Commit),
            )
            .await
            .expect("retry must terminate")
            .unwrap();

            let mut actual = BTreeMap::new();
            for resource in gateway.decisions.lock().unwrap().iter() {
                *actual.entry(resource.clone()).or_insert(0) += 1;
            }

            let expected = expected
                .into_iter()
                .map(|(path, count)| (PathBuf::from(path), count))
                .collect();

            eprintln!("decision deliveries after retry: {actual:?}");
            assert_eq!(actual, expected, "retry must retain every dependency edge");
        }

        kernel.shutdown().await;
    });
}

#[test]
fn decisions_reject_active_resource_work_before_delivery() {
    crate::test_runtime::run(|| async {
        let gateway = Arc::new(Gateway::default());
        let kernel = open_at_with_gateway(
            crate::txn::test_path("active-resource-decision"),
            Duration::from_secs(60),
            false,
            gateway.clone(),
        )
        .await
        .unwrap();

        let cluster = install(&kernel, A.into(), Scalar::Map(Map::new())).await;
        gateway.decisions.lock().unwrap().clear();

        let txn = bind(&kernel).await;
        let (_, call) = cluster.enter(&txn).await.unwrap();
        txn.lock_coordinator(TransactionOutcome::Commit).unwrap();

        // Reject malformed decisions before reading the body or sealing the resource.
        for (method, input) in [(Method::Get, None), (Method::Put, Some(()))] {
            let error = request(&kernel, &txn, method, A.into())
                .await
                .execute::<_, ()>(
                    async move |_| Ok(input.map(|body| (body, None))),
                    async |_, _, _, _| panic!("unexpected input read"),
                )
                .await
                .err()
                .expect("invalid signed decision");

            assert_eq!(error.code(), ErrorKind::Conflict);
        }

        let error = cluster
            .decide(&txn, TransactionOutcome::Commit)
            .await
            .unwrap_err();

        assert_eq!(error.code(), ErrorKind::Conflict);
        assert!(gateway.decisions.lock().unwrap().is_empty());

        drop(call);
        cluster
            .decide(&txn, TransactionOutcome::Commit)
            .await
            .unwrap();

        assert_eq!(*gateway.decisions.lock().unwrap(), [PathBuf::from(A)]);

        // A ready execution at the deadline must never commit. Wait for the
        // worker to release admission even if the caller already timed out.
        let txn = bind(&kernel).await;
        cluster.claim(&txn).await.unwrap();
        let expired = txn
            .clone()
            .restrict_deadline(crate::Deadline::after(Duration::ZERO));

        let (admission, released) = oneshot::channel::<()>();
        let error = kernel
            .run_mutation(expired, admission, |_| std::future::ready(Ok(())))
            .await
            .expect_err("deadline exceeded");

        assert_eq!(error.code(), ErrorKind::Unavailable);
        tokio::time::timeout(Duration::from_secs(3), released)
            .await
            .unwrap()
            .unwrap_err();

        txn.resource_authority(cluster.path(), Some(TransactionOutcome::Rollback))
            .unwrap();

        kernel.shutdown().await;
    });
}

#[test]
fn newly_claimed_leadership_does_not_authorize_a_participant_install() {
    crate::test_runtime::run(|| async {
        let gateway = Arc::new(Gateway::default());
        let kernel = open_at_with_gateway(
            crate::txn::test_path("participant-install-authority"),
            Duration::from_secs(60),
            false,
            gateway.clone(),
        )
        .await
        .unwrap();

        let owner = bind(&kernel).await;
        kernel.test_services().claim(&owner).await.unwrap();
        let participant = owner.branch();
        let bound = request(
            &kernel,
            &participant,
            Method::Put,
            super::SERVICE_ROOT.into(),
        )
        .await;

        let error = bound
            .execute_state(Some(State::Tuple(vec![
                Value::Link(A.into()).into(),
                Scalar::Map(Map::new()).into(),
            ])))
            .await
            .map(|_| ())
            .expect_err("participant cannot install");

        assert_eq!(error.code(), ErrorKind::Unauthorized);
        assert!(!owner.is_locked(), "participants do not select decisions");
        assert!(
            kernel
                .test_services()
                .state()
                .items(owner.id())
                .await
                .unwrap()
                .is_empty()
        );

        assert!(gateway.writes.lock().unwrap().is_empty());
        assert!(gateway.decisions.lock().unwrap().is_empty());

        complete(owner, TransactionOutcome::Rollback).await;
        kernel.shutdown().await;
    });
}

#[test]
fn forged_dependency_ancestry_cannot_skip_its_owning_resource() {
    crate::test_runtime::run(|| async {
        let gateway = Arc::new(Gateway::default());
        let kernel = open_at_with_gateway(
            crate::txn::test_path("forged-decision-ancestor"),
            Duration::from_secs(60),
            false,
            gateway.clone(),
        )
        .await
        .unwrap();

        let a = install(&kernel, A.into(), Scalar::Map(Map::new())).await;
        let b = install(&kernel, B.into(), Scalar::Map(Map::new())).await;
        gateway.decisions.lock().unwrap().clear();

        let txn = bind(&kernel).await;
        let (source, call) = a.enter(&txn).await.unwrap();
        source.test_record_dependency(&B.into()).unwrap();
        drop(call);
        let (_, call) = b.enter(&txn.branch()).await.unwrap();
        drop(call);
        txn.lock_coordinator(TransactionOutcome::Commit).unwrap();

        // B's leadership was established on its own branch. The root token does
        // not carry it, so an unrelated signer can claim B only as an ancestor;
        // B must authenticate that claim against its retained resource owner.
        let authority = kernel.txn_server.protocol_authority();
        let impostor = crate::ProtocolAuthority::new(
            authority.host().clone(),
            crate::auth::Actor::new("unrelated-ancestor".into(), rjwt::AlgKind::Falcon512).unwrap(),
        );

        let context = kernel.inner.verify_bearer(txn.test_bearer()).await.unwrap();

        let signed = impostor
            .extend(
                (**context.signed().unwrap()).clone(),
                BTreeMap::from([(PathBuf::from(B), u32::from(umask::USER_WRITE))]),
                std::time::SystemTime::now(),
            )
            .unwrap();

        let context = context.with_signed(signed);
        let forged = kernel
            .test_bind(Some(txn.id()), Some(&context))
            .await
            .unwrap();

        let error = a
            .decide(&forged, TransactionOutcome::Commit)
            .await
            .unwrap_err();

        assert_eq!(error.code(), ErrorKind::Unauthorized);
        assert!(gateway.decisions.lock().unwrap().is_empty());

        // Rejection neither applies the parent nor erases its obligation to B.
        a.decide(&txn, TransactionOutcome::Commit).await.unwrap();
        assert_eq!(
            *gateway.decisions.lock().unwrap(),
            [PathBuf::from(B), PathBuf::from(A)]
        );

        kernel.shutdown().await;
    });
}

#[test]
fn get_allows_pure_post_but_rejects_its_nested_write() {
    crate::test_runtime::run(|| async {
        let gateway = Arc::new(Gateway::default());
        let kernel = open_at_with_gateway(
            crate::txn::test_path("get-post-effects"),
            Duration::from_secs(60),
            false,
            gateway.clone(),
        )
        .await
        .unwrap();

        let identity = Link::from(A);
        let Scalar::Map(mut definition) = executable_service(false) else {
            unreachable!()
        };

        definition.insert(
            "pure_post".parse().unwrap(),
            Scalar::Op(OpDef::Post(vec![(
                "result".parse().unwrap(),
                Value::from(7_u64).into(),
            )])),
        );

        for (method, path, args) in [
            ("read_pure", PURE, Map::new()),
            (
                "read_write",
                APPEND,
                Map::from_iter([
                    ("key".parse().unwrap(), Value::None.into()),
                    (
                        "value".parse().unwrap(),
                        Value::Tuple(vec![7_u64.into()]).into(),
                    ),
                ]),
            ),
        ] {
            definition.insert(
                method.parse().unwrap(),
                Scalar::Op(OpDef::Get((
                    "key".parse().unwrap(),
                    vec![(
                        "result".parse().unwrap(),
                        TCRef::Op(OpRef::Post((
                            Subject::Ref(IdRef::new("self".parse().unwrap()), path.into()),
                            args,
                        )))
                        .into(),
                    )],
                ))),
            );
        }

        install(&kernel, identity.clone(), Scalar::Map(definition)).await;
        gateway.writes.lock().unwrap().clear();
        gateway.decisions.lock().unwrap().clear();
        for (member, writes) in [("read_pure", false), ("read_write", true)] {
            let txn = service_txn(&kernel, &identity).await;
            let bound = request(
                &kernel,
                &txn,
                Method::Get,
                identity.clone().append(label(member)),
            )
            .await;

            let result = bound.execute_state(None).await;
            if writes {
                let error = result.map(|_| ()).expect_err("GET cannot mutate");
                assert_eq!(error.code(), ErrorKind::Unauthorized);
                assert!(error.message().contains("GET execution cannot mutate"));
            } else {
                assert_scalar(result.unwrap().unwrap(), Scalar::from(7_u64)).await;
            }

            assert!(
                !txn.is_locked(),
                "GET must not select an automatic decision"
            );

            assert!(gateway.writes.lock().unwrap().is_empty());
            complete(txn, TransactionOutcome::Rollback).await;
        }

        // Pure POST still selects its owner's decision before its value is projected.
        let txn = service_txn(&kernel, &identity).await;
        let bound = request(
            &kernel,
            &txn,
            Method::Post,
            identity.append(label("pure_post")),
        )
        .await;

        let result = bound
            .execute_state(Some(State::Map(Map::new())))
            .await
            .unwrap()
            .unwrap();

        assert!(txn.is_locked());
        assert_scalar(result, Scalar::from(7_u64)).await;
        kernel.shutdown().await;
    });
}

async fn assert_scalar(response: crate::BoundResponse, expected: Scalar) {
    response
        .into_native()
        .project::<_, ()>(|node| {
            assert_eq!(node.scalar(), Some(&expected));
            Ok(())
        })
        .await
        .unwrap()
        .unwrap()
}
