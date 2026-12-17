use std::sync::Arc;
use std::time::Duration;

use futures::{StreamExt, TryStreamExt};
use tc_collection::{
    Collection, StorageContext, collection::CollectionSchema, tensor::TensorSchema,
};
use tokio::sync::Notify;

use super::*;
use crate::txn::TransactionOutcome;

#[test]
fn replica_put_requires_a_canonical_digest() {
    let replica = crate::replication::test_replica("peer");

    let digest = [0xab; 32];
    let crate::State::Tuple(mut fields) = replica.put_state(digest) else {
        panic!("expected replica fields");
    };

    let (normalized, decoded) = crate::replication::Replica::from_put(
        "HTTP://REPLICA.INVALID:80/".to_string(),
        crate::State::Tuple(fields.clone()),
    )
    .unwrap();

    assert_eq!(normalized, replica);
    assert_eq!(decoded, digest);

    assert!(
        crate::replication::Replica::from_put(
            "https://example.com/extra".to_string(),
            crate::State::Tuple(fields.clone()),
        )
        .is_err()
    );

    fields[4] = tc_value::Value::from("AB".repeat(32)).into();
    let error = crate::replication::Replica::from_put(
        replica.endpoint().to_owned(),
        crate::State::Tuple(fields),
    )
    .unwrap_err();

    assert_eq!(error.code(), tc_error::ErrorKind::BadRequest);
}

#[cfg(feature = "http-client")]
#[tokio::test]
async fn convergence_cannot_restore_a_removed_or_evicted_peer() {
    struct Gateway;

    crate::test_gateway::delegate_rpc!(crate, Gateway, crate::LocalGateway);

    #[async_trait::async_trait]
    impl crate::replication::ClusterGateway for Gateway {
        async fn write(
            &self,
            peer: &str,
            _: &str,
            _: &crate::TxnHandle,
            _: &pathlink::Link,
            key: Scalar,
            value: Option<crate::State>,
        ) -> TCResult<()> {
            if value.is_none() {
                assert_eq!(replica_key(None, key)?.as_deref(), Some("http://z.invalid"));
                return Ok(());
            }

            assert_ne!(replica_key(None, key)?.as_deref(), Some("http://z.invalid"));
            if peer == "http://z.invalid" {
                Err(TCError::bad_gateway(peer))
            } else {
                Ok(())
            }
        }

        async fn decide_resource(
            &self,
            _: &str,
            _: &str,
            _: &crate::TxnHandle,
            _: &pathlink::PathBuf,
            _: TransactionOutcome,
        ) -> TCResult<()> {
            unreachable!()
        }
    }

    let kernel = crate::kernel::open_at_with_gateway(
        crate::txn::test_path("convergence"),
        Duration::from_secs(3),
        false,
        Arc::new(Gateway),
    )
    .await
    .unwrap();

    let root = kernel.test_libraries();
    let txn = kernel.test_txn().await.with_claims(vec![crate::Claim::new(
        replicas_link(root.path()),
        umask::USER_WRITE,
    )]);

    let (txn, call) = root.enter(&txn).await.unwrap();
    let hash = root.state().hash(&txn).await.unwrap();
    for name in ["a", "b", "z"] {
        let peer = crate::replication::test_replica(name);
        let replica = crate::replication::Replica::new(
            format!("http://{name}.invalid"),
            peer.host().clone(),
            name.to_owned(),
            peer.verifying_key().clone(),
        )
        .unwrap();

        root.add_replica(&txn, replica).await.unwrap();
    }

    let original = root.replicas(txn.id()).await.unwrap();
    root.announce_replicas(&txn, original.clone(), hash)
        .await
        .unwrap();

    assert_eq!(root.replicas(txn.id()).await.unwrap(), original[..2]);

    let error = root
        .announce_replicas(&txn, original, hash)
        .await
        .unwrap_err();

    assert_eq!(error.code(), tc_error::ErrorKind::Conflict);
    drop(call);
    root.rollback(&txn.id()).await.unwrap();
    drop(txn);
    kernel.shutdown().await;
}

#[derive(Clone)]
struct Application {
    release: Option<Arc<Notify>>,
    entered: Arc<Notify>,
    finish_at: Option<crate::Deadline>,
}

impl Application {
    async fn apply(&self) -> TCResult<()> {
        self.entered.notify_one();
        if let Some(deadline) = self.finish_at {
            // Simulate a synchronous storage call completing late in a single poll.
            std::thread::sleep(deadline.remaining());
            Ok(())
        } else if let Some(release) = &self.release {
            release.notified().await;
            Ok(())
        } else {
            Err(TCError::internal("injected local application failure")
                .consume("injected retained cause"))
        }
    }
}

impl Transact for Application {
    async fn commit(&self, _: TxnId) -> TCResult<()> {
        self.apply().await
    }

    async fn rollback(&self, _: &TxnId) -> TCResult<()> {
        self.apply().await
    }

    async fn finalize(&self, _: &TxnId) -> TCResult<()> {
        Ok(())
    }
}

#[tokio::test]
async fn started_local_commit_holds_admission_after_delivery_stops() {
    for fail_sibling in [true, false] {
        let kernel = crate::txn::test_kernel("decision-drain").await;
        let root = kernel.test_libraries();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let cluster = Cluster::new(
            root.path.clone(),
            Application {
                entered: entered.clone(),
                release: Some(release.clone()),
                finish_at: None,
            },
            root.protocol.clone(),
            root.gateway.clone(),
        );

        let txn = kernel.test_txn().await;
        cluster.claim(&txn).await.unwrap();
        txn.lock_coordinator(TransactionOutcome::Commit).unwrap();
        let admission = kernel.admit_projection(txn.deadline()).await.unwrap();
        let (held, mut dropped) = tokio::sync::oneshot::channel::<()>();
        let txn = txn.restrict_deadline(crate::Deadline::after(Duration::from_millis(250)));
        let result = kernel
            .run_mutation(txn, (held, admission), move |txn| async move {
                let deliveries = BTreeSet::from([false, true]);
                let (cluster, txn, entered) = (&cluster, &txn, &entered);
                crate::replication::deliver_all(&deliveries, |sibling| async move {
                    if !sibling {
                        return cluster.decide(txn, TransactionOutcome::Commit).await;
                    }

                    entered.notified().await;
                    if fail_sibling {
                        Err(TCError::bad_gateway("sibling failed"))
                    } else {
                        std::future::pending().await
                    }
                })
                .await
            })
            .await;

        let error = result.err().expect("delivery failed");
        assert_eq!(
            error.code(),
            if fail_sibling {
                tc_error::ErrorKind::BadGateway
            } else {
                tc_error::ErrorKind::Unavailable
            }
        );

        let mut shutdown = std::pin::pin!(kernel.shutdown());
        assert!(futures::poll!(&mut shutdown).is_pending());
        assert!(futures::poll!(&mut dropped).is_pending());
        release.notify_one();
        shutdown.await;
        dropped.await.unwrap_err();
    }
}

#[tokio::test]
async fn a_failed_replica_decision_drops_pending_delivery_before_applying_locally() {
    use tokio::sync::oneshot;

    #[derive(Clone)]
    struct ObserveCommit(Arc<Notify>);

    impl Transact for ObserveCommit {
        async fn commit(&self, _: TxnId) -> TCResult<()> {
            self.0.notify_one();
            Ok(())
        }

        async fn rollback(&self, _: &TxnId) -> TCResult<()> {
            Ok(())
        }

        async fn finalize(&self, _: &TxnId) -> TCResult<()> {
            Ok(())
        }
    }

    struct Gateway {
        started: Notify,
        pending: parking_lot::Mutex<Option<oneshot::Sender<()>>>,
    }

    #[async_trait::async_trait]
    impl crate::replication::ClusterGateway for Gateway {
        async fn write(
            &self,
            _: &str,
            _: &str,
            _: &crate::TxnHandle,
            _: &pathlink::Link,
            _: Scalar,
            _: Option<crate::State>,
        ) -> TCResult<()> {
            panic!("expected a decision")
        }

        async fn decide_resource(
            &self,
            peer: &str,
            _: &str,
            _: &crate::TxnHandle,
            _: &pathlink::PathBuf,
            _: TransactionOutcome,
        ) -> TCResult<()> {
            if peer == "http://a-pending.invalid" {
                let _pending = self.pending.lock().take().unwrap();
                self.started.notify_one();
                std::future::pending().await
            } else {
                self.started.notified().await;
                Err(TCError::bad_gateway("injected replica decision failure"))
            }
        }
    }

    let mut limits = crate::HostLimits::default();
    limits.execution.outbound_requests = 2;
    let kernel = crate::txn::test_kernel_with_limits(
        "failed-replica-decision",
        crate::txn::test_workspace("failed-replica-decision"),
        limits,
    )
    .await;

    let txn = kernel.test_txn().await;
    let original = kernel.test_libraries();
    let entered = Arc::new(Notify::new());
    let (pending, cancelled) = oneshot::channel();
    let gateway = Arc::new(Gateway {
        started: Notify::new(),
        pending: parking_lot::Mutex::new(Some(pending)),
    });

    let replicas = ["http://a-pending.invalid", "http://b-failed.invalid"].map(|endpoint| {
        let key = original.protocol.verifying_key();
        (
            endpoint.into(),
            crate::replication::Replica::new(
                endpoint.into(),
                original.protocol.host().clone(),
                original.protocol.actor_id().into(),
                key,
            )
            .unwrap(),
        )
    });

    let cluster = Cluster::with_replicas(
        original.path.clone(),
        ObserveCommit(Arc::clone(&entered)),
        Arc::clone(&original.protocol),
        gateway.clone(),
        replicas.into(),
    );

    let ordinary = [
        txn.admit_outbound().await.unwrap(),
        txn.admit_outbound().await.unwrap(),
    ];

    cluster.claim(&txn).await.unwrap();
    txn.lock_coordinator(TransactionOutcome::Commit).unwrap();

    let mut decision = Box::pin(cluster.decide(&txn, TransactionOutcome::Commit));
    assert!(futures::poll!(&mut decision).is_pending());
    assert!(gateway.pending.lock().is_none());
    drop(ordinary);

    let error = tokio::time::timeout(Duration::from_secs(2), decision)
        .await
        .expect("decision must return while another send is pending")
        .unwrap_err();

    assert_eq!(error.code(), tc_error::ErrorKind::BadGateway);
    assert!(cancelled.await.is_err());
    assert!(futures::FutureExt::now_or_never(entered.notified()).is_none());
}

#[test]
fn local_integrity_failures_terminate_before_reuse() {
    const CHILD: &str = "TC_LOCAL_INTEGRITY_CASE";
    if let Ok(case) = std::env::var(CHILD) {
        crate::test_runtime::run(move || async move {
            let kernel = crate::txn::test_kernel("local-integrity").await;
            let txn = kernel.test_txn().await;
            if case.starts_with("storage") {
                let dir = txn.create_dir().await.unwrap();
                let schema = TensorSchema::new(
                    tc_value::NumberType::Float(number_general::FloatType::F64),
                    vec![4].into(),
                    None,
                )
                .unwrap();

                let collection = Collection::<crate::TxnHandle>::create(
                    dir.clone(),
                    CollectionSchema::Tensor(schema),
                )
                .await
                .unwrap();

                let Collection::Tensor(tensor) = collection else {
                    unreachable!()
                };

                let base = dir.read().await.get_dir("base").cloned().unwrap();
                let blocks = base.read().await.get_dir("blocks").cloned().unwrap();
                let block = blocks.read().await.get_file("0").cloned().unwrap();
                // A real persisted payload, not a request validation error.
                *block.write::<Vec<f64>>().await.unwrap() = vec![0.0];
                block.sync_all().await.unwrap();
                #[cfg(feature = "http-server")]
                if case == "storage-http" {
                    use tc_value::class::NativeClass;

                    let target = tc_value::ValueType::None.path().to_string();
                    let request = kernel
                        .begin_request(tc_ir::Method::Get, &target, None)
                        .await
                        .unwrap();

                    let state = crate::State::from(tc_collection::Collection::Tensor(tensor));
                    let response = crate::http::request_response(
                        Some(request.into_response(state)),
                        crate::http_body::Format::Json,
                    )
                    .await
                    .unwrap();

                    hyper::body::to_bytes(response.into_body()).await.unwrap();
                    panic!("HTTP corruption was returned without host termination");
                }

                if case == "storage-read" {
                    let error = tensor.read_value(txn.id(), &[0]).await.unwrap_err();
                    assert!(error.requires_recovery());
                    txn.storage_error(error);
                } else {
                    let state = crate::State::from(tc_collection::Collection::Tensor(tensor));
                    let view = txn.view(state, txn.deadline()).await.unwrap();
                    let mut encoded = destream_json::encode(view).unwrap().boxed();
                    while encoded.try_next().await.unwrap().is_some() {}
                }

                panic!("corruption was returned without host termination");
            }

            let finish_at = (case == "rollback-ready-timeout")
                .then(|| crate::Deadline::after(Duration::from_millis(250)));

            let original = kernel.test_libraries();
            let entered = Arc::new(Notify::new());
            let cluster = Cluster::new(
                original.path.clone(),
                Application {
                    release: (!case.ends_with("error")).then(|| Arc::new(Notify::new())),
                    entered: entered.clone(),
                    finish_at,
                },
                original.protocol.clone(),
                original.gateway.clone(),
            );

            let outcome = if case.starts_with("commit") {
                TransactionOutcome::Commit
            } else {
                TransactionOutcome::Rollback
            };

            cluster.claim(&txn).await.unwrap();
            txn.lock_coordinator(outcome).unwrap();
            let txn = match finish_at {
                Some(deadline) => txn.restrict_deadline(deadline),
                None => txn,
            };

            if case.ends_with("interrupt") {
                // Tear down the runtime while the host-owned application is pending.
                tokio::select! {
                    _ = entered.notified() => return,
                    _ = cluster.decide(&txn, outcome) => panic!("application did not block"),
                }
            }

            let _ = cluster.decide(&txn, outcome).await;

            panic!("uncertain application did not terminate");
        });

        return;
    }

    for case in [
        "commit-error",
        "rollback-error",
        "commit-timeout",
        "rollback-timeout",
        "rollback-ready-timeout",
        "commit-interrupt",
        "storage-read",
        "storage-lazy",
        #[cfg(feature = "http-server")]
        "storage-http",
    ] {
        let mut child = crate::test_subprocess::command(
            "cluster::replicas::integrity_tests::local_integrity_failures_terminate_before_reuse",
            None,
        )
        .env(CHILD, case)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();

        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while child.try_wait().unwrap().is_none() {
            if std::time::Instant::now() >= deadline {
                child.kill().unwrap();
                let output = child.wait_with_output().unwrap();
                panic!("integrity child timed out: {output:?}");
            }

            // Poll process completion; the timeout is a failure bound, not coordination.
            std::thread::sleep(Duration::from_millis(10));
        }

        let output = child.wait_with_output().unwrap();
        crate::test_subprocess::assert_aborted(output.status, (case, &output));

        let diagnostic = String::from_utf8_lossy(&output.stderr);
        assert!(
            diagnostic.contains("transaction recovery required"),
            "{case}: {diagnostic}"
        );

        assert!(
            diagnostic.contains(if case.starts_with("storage") {
                "live storage integrity failure"
            } else if case.ends_with("interrupt") {
                "local transaction application interrupted"
            } else if case.ends_with("timeout") {
                "local transaction application failed"
            } else {
                "injected local application failure"
            }),
            "{case}: {diagnostic}"
        );

        if case.ends_with("error") {
            assert!(
                diagnostic.contains("injected retained cause"),
                "{case}: {diagnostic}"
            );
        }
    }
}

#[tokio::test]
async fn ordinary_and_remote_errors_do_not_require_host_recovery() {
    let kernel = crate::txn::test_kernel("ordinary-integrity-errors").await;
    let txn = kernel.test_txn().await;
    for error in [
        TCError::bad_request("invalid input"),
        TCError::conflict("active calls"),
        TCError::from(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "malformed request",
        )),
    ] {
        assert!(!txn.storage_error(error).requires_recovery());
    }

    let encoded = destream_json::encode(TCError::recovery_required("remote corruption")).unwrap();
    let remote: TCError = destream_json::try_decode((), encoded).await.unwrap();
    assert!(!txn.storage_error(remote).requires_recovery());
    assert!(txn.check_active().is_ok());
    drop(txn);
    kernel.shutdown().await;
}
