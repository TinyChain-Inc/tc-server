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
    let replica = crate::replication::Replica {
        endpoint: "http://localhost".into(),
        host: "/host".into(),
        actor_id: "replica".into(),
        algorithm: rjwt::AlgKind::Falcon512,
        public_key_b64: "key".into(),
    };

    let digest = [0xab; 32];
    let crate::State::Tuple(mut fields) = replica_put_state(&replica, digest) else {
        panic!("expected replica fields");
    };

    assert_eq!(
        replica_value(crate::State::Tuple(fields.clone()))
            .unwrap()
            .4,
        digest
    );

    fields[4] = tc_value::Value::from("AB".repeat(32)).into();
    let error = replica_value(crate::State::Tuple(fields)).unwrap_err();
    assert_eq!(error.code(), tc_error::ErrorKind::BadRequest);
}

#[derive(Clone)]
struct Application {
    block: bool,
    entered: Arc<Notify>,
}

impl Application {
    async fn apply(&self) -> TCResult<()> {
        self.entered.notify_one();
        if self.block {
            std::future::pending().await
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
        async fn put(
            &self,
            _: &str,
            _: &str,
            _: &crate::TxnHandle,
            _: &pathlink::Link,
            _: Scalar,
            _: crate::State,
        ) -> TCResult<()> {
            panic!("expected a decision")
        }

        async fn delete(
            &self,
            _: &str,
            _: &str,
            _: &crate::TxnHandle,
            _: &pathlink::Link,
            _: Scalar,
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
            if peer == "http://pending.invalid" {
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

    let replicas = ["http://pending.invalid", "http://failed.invalid"].map(|endpoint| {
        let key = original.protocol.verifying_key();
        (
            endpoint.into(),
            crate::replication::Replica {
                endpoint: endpoint.into(),
                host: original.protocol.host().to_string(),
                actor_id: original.protocol.actor_id().into(),
                algorithm: key.alg(),
                public_key_b64: base64::engine::general_purpose::STANDARD.encode(key.to_bytes()),
            },
        )
    });

    let cluster = Cluster::with_replicas(
        original.path.clone(),
        ObserveCommit(Arc::clone(&entered)),
        Arc::clone(&original.protocol),
        gateway.clone(),
        replicas,
    );

    cluster.claim(&txn).await.unwrap();
    txn.lock_coordinator(TransactionOutcome::Commit, false)
        .unwrap();

    let ordinary = [
        txn.admit_outbound().await.unwrap(),
        txn.admit_outbound().await.unwrap(),
    ];

    let mut decision = Box::pin(cluster.decide(&txn, TransactionOutcome::Commit));
    assert!(futures::poll!(&mut decision).is_pending());
    assert!(gateway.pending.lock().is_some());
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
                let dir = txn.subcontext_unique().context().await.unwrap();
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
                        .begin_request(tc_ir::Method::Get, &target, true, None)
                        .await
                        .unwrap();

                    let state = crate::State::from(tc_collection::Collection::Tensor(tensor));
                    let response = crate::http::native_state_response(
                        state,
                        *request,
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

            let original = kernel.test_libraries();
            let entered = Arc::new(Notify::new());
            let cluster = Cluster::new(
                original.path.clone(),
                Application {
                    block: case.ends_with("cancel"),
                    entered: entered.clone(),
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
            txn.lock_coordinator(outcome, false).unwrap();
            let mut decision = Box::pin(cluster.decide(&txn, outcome));
            if case.ends_with("cancel") {
                tokio::select! {
                    _ = entered.notified() => {},
                    result = &mut decision => panic!("application did not block: {result:?}"),
                }

                drop(decision);
            } else {
                let _ = decision.await;
            }

            panic!("uncertain application did not terminate");
        });

        return;
    }

    for case in [
        "commit-error",
        "rollback-error",
        "commit-cancel",
        "rollback-cancel",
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
            } else if case.ends_with("cancel") {
                "local transaction application interrupted"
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
