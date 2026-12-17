use tc_collection::StorageContext;
use tc_ir::{Cond, Map, OpDef, Scalar, TCRef};
use tc_state::OpExecutor;
use tc_value::Value;

use super::*;
use crate::State;

impl TxnHandle {
    pub(crate) fn restrict_deadline(mut self, deadline: crate::Deadline) -> Self {
        self.deadline = crate::Deadline::at(self.deadline.instant().min(deadline.instant()));
        self
    }

    pub(in crate::txn) fn test_authority(&self) -> Option<Arc<Authority>> {
        self.protocol_claims.lock().clone()
    }

    pub(crate) fn has_claims(&self) -> bool {
        self.protocol_claims.lock().is_some()
    }

    pub(crate) fn test_bearer(&self) -> String {
        self.token().expect("claimed transaction").jwt().to_owned()
    }

    pub(crate) fn with_claims(&self, claims: Vec<Claim>) -> Self {
        let mut txn = self.clone();
        txn.auth_context = Some(Arc::new(
            claims
                .into_iter()
                .fold(AuthContext::new("test"), |context, claim| {
                    context.with_claim("test".into(), "test".into(), claim)
                }),
        ));

        txn
    }

    pub(in crate::txn) fn with_signed_token(&self, token: SignedToken) -> tc_error::TCResult<Self> {
        let claims = Authority::verified(self.id, Arc::new(token))?;
        let mut txn = self.clone();
        txn.read_only |= claims.read_only;
        *txn.protocol_claims.lock() = Some(Arc::new(claims));
        Ok(txn)
    }

    pub(crate) fn lock_for_test(&self) -> tc_error::TCResult<Self> {
        self.clone().grant(
            crate::uri::transaction_path(self.id).into(),
            umask::USER_WRITE,
        )
    }

    pub(crate) fn test_record_dependency(&self, target: &Link) -> TCResult<()> {
        self.record_dependency(target)
    }

    // Protocol tests need a signed decision before delivering it to individual replicas.
    pub(crate) fn lock_coordinator(
        &self,
        outcome: crate::TransactionOutcome,
    ) -> TCResult<Option<pathlink::PathBuf>> {
        self.select_coordinator(outcome)
    }
}

async fn txn(name: &str) -> TxnHandle {
    let mut limits = crate::HostLimits {
        transaction_ttl: std::time::Duration::from_secs(60),
        ..Default::default()
    };

    limits.execution.parallel_graph_ops = 1;
    crate::txn::test_kernel_with_limits(name, crate::txn::test_workspace(name), limits)
        .await
        .test_txn()
        .await
}

fn op() -> OpDef {
    OpDef::Post(vec![("result".parse().unwrap(), Scalar::from(1_u64))])
}

fn nested(depth: usize) -> OpDef {
    let mut nested = op();
    for level in 1..depth {
        nested = OpDef::Post(vec![(
            format!("provider_{level}").parse().unwrap(),
            Scalar::from(TCRef::Cond(Box::new(Cond::new(
                TCRef::Id("$condition".parse().unwrap()),
                Scalar::Op(nested),
                Scalar::default(),
            )))),
        )]);
    }

    nested
}

fn args(marker: Arc<[u8]>) -> State {
    State::Map(Map::from_iter([
        (
            "keepalive".parse().unwrap(),
            State::from(Value::Bytes(marker)),
        ),
        ("condition".parse().unwrap(), State::from(Value::from(true))),
    ]))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_nested_execution_admits_sixty_four_and_rejects_sixty_five() {
    tokio::spawn(async {
        for depth in [64, 65] {
            let txn = txn(&format!("driver-depth-{depth}")).await;
            let marker: Arc<[u8]> = vec![1; 16].into();
            let result = txn
                .execute_op(nested(depth), args(Arc::clone(&marker)), None)
                .await;

            if depth == 64 {
                let state = result.unwrap();
                assert!(matches!(&state, State::Scalar(Scalar::Value(value))
                        if matches!(&value, Value::Number(number) if *number == 1_u64.into())));
            } else {
                let error = result.unwrap_err();
                assert_eq!(error.code(), tc_error::ErrorKind::Unavailable);
                assert!(error.to_string().contains("nesting"));
            }

            assert_eq!(Arc::strong_count(&marker), 1);
            drop(txn.admit_graph_op().await.unwrap());
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_releases_waiting_queued_and_active_invocations() {
    tokio::spawn(async {
        let mut txn = txn("driver-cancellation").await;
        let permit = txn.admit_graph_op().await.unwrap();
        for stage in 0..3 {
            let (sender, mut requests) = mpsc::channel(1);
            txn.execution = Some(sender.downgrade());
            if stage == 0 {
                let (response, _result) = oneshot::channel();
                sender
                    .send(Invocation {
                        txn: txn.clone(),
                        definition: op(),
                        args: State::Map(Map::new()),
                        subject: None,
                        response,
                    })
                    .await
                    .unwrap();
            }

            let marker: Arc<[u8]> = vec![7; 16].into();
            let mut caller = Box::pin(txn.execute_op(op(), args(Arc::clone(&marker)), None));
            for _ in 0..4 {
                assert!(futures::poll!(&mut caller).is_pending());
            }

            assert_eq!(requests.len(), 1);
            if stage == 2 {
                let request = requests.recv().await.unwrap();
                let mut active = Box::pin(run_invocation(request));
                assert!(futures::poll!(&mut active).is_pending());
                drop(caller);
                assert!(matches!(
                    futures::poll!(&mut active),
                    std::task::Poll::Ready(None)
                ));

                drop(active);
            } else {
                drop(caller);
                let request = requests.recv().await.unwrap();
                assert!(request.response.is_closed());
                let mut queued = Box::pin(run_invocation(request));
                assert!(matches!(
                    futures::poll!(&mut queued),
                    std::task::Poll::Ready(None)
                ));

                drop(queued);
            }

            assert_eq!(Arc::strong_count(&marker), 1);
            drop(sender);
            drop(requests);
        }

        let mut expired = txn.clone();
        expired.deadline = crate::Deadline::after(std::time::Duration::ZERO);
        let (response, result) = oneshot::channel();
        run_invocation(Invocation {
            txn: expired,
            definition: op(),
            args: State::Map(Map::new()),
            subject: None,
            response,
        })
        .await;

        let error = result.await.unwrap().unwrap_err();
        assert!(error.to_string().contains("deadline"));
        drop(permit);
        drop(txn.admit_graph_op().await.unwrap());
        let error = txn
            .execute_op(op(), State::Map(Map::new()), None)
            .await
            .unwrap_err();

        assert_eq!(error.code(), tc_error::ErrorKind::Unavailable);
        assert!(error.to_string().contains("cancelled"));
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_the_process_releases_nested_frames_and_graph_admission() {
    tokio::spawn(async {
        let txn = txn("driver-process-drop").await;
        let marker: Arc<[u8]> = vec![9; 16].into();
        let initial = txn.execution_budget.load(Ordering::Acquire);
        let mut process = Box::pin(txn.execute_op(nested(64), args(Arc::clone(&marker)), None));

        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            futures::future::poll_fn(|cx| {
                assert!(std::future::Future::poll(process.as_mut(), cx).is_pending());
                if initial - txn.execution_budget.load(Ordering::Acquire) >= 16 {
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            }),
        )
        .await
        .unwrap();

        assert!(initial - txn.execution_budget.load(Ordering::Acquire) >= 16);
        drop(process);
        assert_eq!(Arc::strong_count(&marker), 1);
        drop(txn.admit_graph_op().await.unwrap());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn unpublished_recovery_returns_integrity_errors_without_terminating() {
    let active = txn("recovery-error-policy").await;
    let config = crate::txn::TxnConfig::new(
        Arc::new(active.server.protocol_authority().clone()),
        active.server.workspace().clone(),
        active.server.resources().clone(),
    );

    let server = crate::txn::TxnServer::load(config).await.unwrap();

    let recovery = server
        .bind_recovery(active.id(), active.kernel.clone())
        .unwrap();

    let error = recovery.storage_error(TCError::recovery_required("unpublished stored corruption"));
    assert!(error.requires_recovery());
    assert!(!server.is_ready());
    assert!(
        active
            .server
            .bind_recovery(active.id(), active.kernel.clone())
            .is_err()
    );
}

#[tokio::test]
async fn projection_preserves_fixed_expiry_for_retained_results() {
    let mut txn = txn("retained-projection").await;
    txn.deadline = crate::Deadline::at(tokio::time::Instant::now());
    assert!(txn.deadline.check().is_err());
    let error = txn
        .view(State::default(), txn.deadline)
        .await
        .err()
        .unwrap();

    assert_eq!(error.code(), tc_error::ErrorKind::Unavailable);
    let view = txn
        .view(State::from(Value::from(7_u64)), txn.expiry_deadline())
        .await
        .unwrap();

    assert!(matches!(
        view,
        tc_state::StateView::Scalar(Scalar::Value(Value::Number(_)))
    ));

    txn.expires = tokio::time::Instant::now();
    let error = txn
        .view(State::default(), txn.expiry_deadline())
        .await
        .err()
        .unwrap();

    assert_eq!(error.code(), tc_error::ErrorKind::Conflict);
}

async fn empty_tree(txn: &TxnHandle) -> Box<tc_collection::btree::BTree<TxnHandle>> {
    use tc_collection::{
        Collection,
        btree::{BTreeColumnSchema, BTreeSchema},
        collection::CollectionSchema,
    };

    let dir = txn.create_dir().await.unwrap();
    let schema = BTreeSchema::try_from(vec![BTreeColumnSchema {
        name: "id".into(),
        dtype: tc_value::ValueType::Number(tc_value::NumberType::Number),
    }])
    .unwrap();

    let Collection::BTree(tree) =
        Collection::<TxnHandle>::create(dir, CollectionSchema::BTree(schema))
            .await
            .unwrap()
    else {
        unreachable!()
    };

    tree
}

async fn stream_rows(
    response: &crate::kernel::NativeResponse,
) -> TCResult<(
    crate::kernel::ResponseDeadline,
    futures::stream::BoxStream<'static, TCResult<Value>>,
)> {
    response
        .stream(|view, _| match view {
            tc_state::StateView::Collection(tc_collection::CollectionView::BTree(view)) => {
                Ok(view.into_parts().1)
            }
            _ => panic!("expected a BTree view"),
        })
        .await
}

#[tokio::test]
async fn cancelled_view_hands_admission_to_a_waiting_cursor() {
    use futures::TryStreamExt;
    use tc_collection::Collection;
    use tc_ir::Transact;

    let name = "cancelled-initial-view";
    let mut limits = crate::HostLimits::default();
    limits.ingress.in_flight_requests = 1;
    let kernel =
        crate::txn::test_kernel_with_limits(name, crate::txn::test_workspace(name), limits).await;

    let writer = kernel.test_txn().await;
    let deadline = crate::Deadline::after(std::time::Duration::from_secs(1));
    let request = kernel
        .begin_request_at(deadline, crate::Method::Get, "/state", None)
        .await
        .unwrap();

    let expiry = request.txn().expiry_deadline().instant();
    let tree = empty_tree(request.txn()).await;
    tree.insert_row(&writer, vec![Value::from(1_u64)])
        .await
        .unwrap();

    let result = request
        .into_response(State::from(Collection::BTree(tree.clone())))
        .into_native();

    let mut waiting = std::pin::pin!(stream_rows(&result));
    let mut reopen = std::pin::pin!(stream_rows(&result));
    {
        let mut initial = std::pin::pin!(stream_rows(&result));
        assert!(futures::poll!(&mut initial).is_pending());
        assert!(futures::poll!(&mut waiting).is_pending());
    }

    assert!(futures::poll!(&mut waiting).is_pending());
    assert!(futures::poll!(&mut reopen).is_pending());
    tree.rollback(&writer.id()).await.unwrap();
    let (_, rows) = waiting.await.unwrap();
    assert!(futures::poll!(&mut reopen).is_pending());
    tokio::time::sleep_until(deadline.instant()).await;
    drop(rows);
    let (reused, mut rows) = reopen.await.unwrap();
    assert_eq!(reused.instant(), expiry);
    kernel.deadline().wait(kernel.shutdown()).await.unwrap();
    assert_eq!(
        rows.try_next().await.unwrap_err().code(),
        tc_error::ErrorKind::Unavailable
    );

    assert!(rows.try_next().await.unwrap().is_none());

    assert_eq!(
        result.inspect(|_| Ok(())).unwrap_err().code(),
        tc_error::ErrorKind::Unavailable,
    );
}

#[tokio::test]
async fn sibling_view_waits_for_initial_projection_failure() {
    use tc_collection::Collection;
    use tc_ir::Transact;

    let name = "sibling-projection";
    let mut limits = crate::HostLimits::default();
    limits.ingress.in_flight_requests = 2;
    let kernel =
        crate::txn::test_kernel_with_limits(name, crate::txn::test_workspace(name), limits).await;

    let writer = kernel.test_txn().await;
    let blocked = empty_tree(&writer).await;
    let ready = empty_tree(&writer).await;
    blocked
        .insert_row(&writer, vec![Value::from(1_u64)])
        .await
        .unwrap();

    let deadline = crate::Deadline::after(std::time::Duration::from_millis(500));
    let request = kernel
        .begin_request_at(deadline, crate::Method::Get, "/state", None)
        .await
        .unwrap();

    let response = request
        .into_response(State::Tuple(vec![
            State::from(Collection::BTree(blocked.clone())),
            State::from(Collection::BTree(ready)),
        ]))
        .into_native();

    let (blocked_response, ready_response) = response
        .project::<_, ()>(|root| {
            let mut children = root.into_elements().ok().unwrap();
            let mut child = || children.next().unwrap().retain().unwrap();
            Ok((child(), child()))
        })
        .await
        .unwrap()
        .unwrap();

    let mut first = std::pin::pin!(stream_rows(&blocked_response));
    let mut sibling = std::pin::pin!(stream_rows(&ready_response));
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut sibling).is_pending());

    // An unrelated request can still use the spare slot while both aliases wait.
    drop(kernel.admit_projection(deadline).await.unwrap());
    let failure = first.await.err().unwrap();
    assert_eq!(failure.code(), tc_error::ErrorKind::Unavailable);
    assert_eq!(sibling.await.err().unwrap().code(), failure.code());
    blocked.rollback(&writer.id()).await.unwrap();
    kernel.deadline().wait(kernel.shutdown()).await.unwrap();
}

#[tokio::test]
async fn abandoned_view_releases_admission_and_transaction_activity() {
    use std::time::Duration;

    use tc_collection::Collection;
    use tc_ir::Transact;

    for (shutdown, at_capacity, name) in [
        (false, false, "view-expiry"),
        (false, true, "view-admission-expiry"),
        (true, false, "view-shutdown"),
    ] {
        let mut limits = crate::HostLimits::default();
        limits.ingress.in_flight_requests = 1;
        let kernel =
            crate::txn::test_kernel_with_limits(name, crate::txn::test_workspace(name), limits)
                .await;

        let writer = kernel.test_txn().await;
        let tree = empty_tree(&writer).await;
        tree.insert_row(&writer, vec![Value::from(1_u64)])
            .await
            .unwrap();

        let deadline = crate::Deadline::after(Duration::from_millis(500));
        let request = kernel
            .begin_request_at(deadline, crate::Method::Get, "/state", None)
            .await
            .unwrap();

        let id = request.txn().id();
        let result = request
            .into_response(State::from(Collection::BTree(tree.clone())))
            .into_native();

        let other = if at_capacity {
            Some(kernel.admit_projection(kernel.deadline()).await.unwrap())
        } else {
            None
        };

        let mut opening = std::pin::pin!(stream_rows(&result));
        assert!(futures::poll!(&mut opening).is_pending());

        if shutdown {
            kernel.deadline().wait(kernel.shutdown()).await.unwrap();
            tree.rollback(&writer.id()).await.unwrap();
        } else {
            if let Some(other) = other {
                tokio::time::sleep_until(deadline.instant()).await;
                drop(other);
            }

            // The selected read remains unpolled through request expiry.
            drop(kernel.admit_projection(kernel.deadline()).await.unwrap());
            tree.rollback(&writer.id()).await.unwrap();
            drop(writer);
            let retry = kernel.test_txn().await;
            retry
                .deadline()
                .run(tree.insert_row(&retry, vec![Value::from(1_u64)]))
                .await
                .unwrap();

            tree.rollback(&retry.id()).await.unwrap();
            drop(retry);
            crate::Deadline::after(Duration::from_secs(1))
                .wait(crate::txn::server::tests::expire_services(&kernel))
                .await
                .unwrap();

            assert!(!kernel.test_txn_server().contains(&id));
        }

        assert_eq!(
            opening.await.err().unwrap().code(),
            tc_error::ErrorKind::Unavailable
        );

        kernel.shutdown().await;
    }
}

#[tokio::test]
async fn projection_rechecks_expiry_after_storage_acquisition() {
    use tc_collection::Collection;
    use tc_ir::Transact;

    let kernel = crate::txn::test_kernel("blocked-projection").await;
    let writer = kernel.test_txn().await;
    let mut txn = kernel.test_txn().await;
    let tree = empty_tree(&txn).await;

    tree.insert_row(&writer, vec![Value::from(1_u64)])
        .await
        .unwrap();

    let state = State::from(Collection::BTree(tree.clone()));
    txn.expires = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
    let error = {
        let mut projection = std::pin::pin!(txn.view(state, txn.deadline));
        assert!(futures::poll!(&mut projection).is_pending());
        // Cross the fixed expiry while the earlier write excludes observation.
        tokio::time::sleep_until(txn.expires).await;
        tree.rollback(&writer.id()).await.unwrap();
        projection.await.err().unwrap()
    };

    assert_eq!(error.code(), tc_error::ErrorKind::Conflict);
    let retry = kernel.test_txn().await;
    retry
        .deadline()
        .run(tree.insert_row(&retry, vec![Value::from(1_u64)]))
        .await
        .expect("failed projection must release its read reservation");
}
