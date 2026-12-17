use super::*;

impl TxnServer {
    // With a read guard on the frontier, the next reader queues behind
    // the publisher as soon as it has requested exclusive access.
    async fn wait_for_publication(&self) {
        self.resources()
            .deadline()
            .wait(async {
                loop {
                    let read = self.workspace().hold_allocation_frontier();
                    tokio::pin!(read);
                    if futures::poll!(read).is_pending() {
                        break;
                    }

                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
    }

    async fn allocate(&self) -> TCResult<TxnId> {
        let (id, _) = self
            .allocate_request(self.resources().deadline(), None, &Arc::new(()))
            .await?;

        self.observe(id)?;
        self.state.notify.notify_one();
        Ok(id)
    }

    fn observe(&self, id: TxnId) -> TCResult<()> {
        let mut inner = self.state.inner.lock();
        if inner.latest_finalized.is_none_or(|cutoff| id > cutoff) {
            inner.admit(id, self.cutoff_instant(id))?;
        }

        Ok(())
    }

    pub(crate) fn test_decision_bearer(&self, txn: &TxnHandle) -> String {
        txn.lock_for_test()
            .expect("lock test transaction")
            .test_bearer()
    }

    pub(crate) fn contains(&self, txn_id: &TxnId) -> bool {
        self.state.inner.lock().active.contains_key(txn_id)
    }
}

#[tokio::test]
async fn activity_does_not_extend_the_identity_derived_expiry() {
    let kernel = super::super::test_kernel_with(
        "fixed-expiry",
        Duration::from_millis(40),
        super::super::test_workspace("fixed-expiry"),
    )
    .await;
    let server = kernel.test_txn_server();
    let txn = kernel.test_txn().await;
    let first = server.state.inner.lock().active[&txn.id()].cutoff;
    tokio::time::sleep(Duration::from_millis(5)).await;
    server.observe(txn.id()).unwrap();
    assert_eq!(server.state.inner.lock().active[&txn.id()].cutoff, first);
    let cloned = txn.clone();
    assert!(txn.deadline().instant() <= first);
    tokio::time::sleep_until(first).await;
    assert!(txn.check_active().is_err());
    assert!(cloned.check_active().is_err());
    let error = tc_collection::StorageContext::create_dir(&cloned)
        .await
        .expect_err("expired capability cannot allocate storage");

    assert_eq!(error.code(), tc_error::ErrorKind::Conflict);

    assert!(
        server
            .workspace()
            .transaction_ids()
            .await
            .unwrap()
            .is_empty()
    );

    assert!(
        server.contains(&txn.id()),
        "live expired ownership remains tracked"
    );

    drop(txn);
    drop(cloned);
    kernel.shutdown().await;
}

#[tokio::test]
async fn concurrent_allocation_persists_the_latest_identity() {
    let kernel = super::super::test_kernel("concurrent-allocation").await;
    let txns = futures::future::join_all((0..32).map(|_| kernel.test_txn())).await;
    let ids: std::collections::BTreeSet<_> = txns.iter().map(TxnHandle::id).collect();
    assert_eq!(ids.len(), txns.len());
    let latest = *ids.last().unwrap();
    let server = kernel.test_txn_server();
    let config = server.state.config.clone();
    let workspace = config.workspace().clone();
    let (_, last_allocated) = workspace.frontiers().await.expect("durable host frontier");
    assert_eq!(last_allocated, Some(latest));
    assert!(workspace.transaction_ids().await.unwrap().is_empty());
    let restarted = TxnServer::load(config.clone()).await.unwrap();

    let next = restarted.allocate_bootstrap().await.unwrap();
    assert!(next > latest);
    assert_eq!(workspace.frontiers().await.unwrap().1, Some(next));

    // A clock regression must never issue an identity that peers would reject.
    let future = next.timestamp().as_nanos() + Duration::from_secs(60).as_nanos() as u64;
    for floor in [
        TxnId::from_parts(NetworkTime::from_nanos(future), 0),
        TxnId::from_parts(NetworkTime::from_nanos(u64::MAX), u16::MAX),
    ] {
        workspace.write_last_allocated(floor).await.unwrap();
        let server = TxnServer::load(config.clone()).await.unwrap();

        let error = server.allocate_bootstrap().await.unwrap_err();
        assert_eq!(error.code(), tc_error::ErrorKind::Unavailable);
        assert_eq!(workspace.frontiers().await.unwrap().1, Some(floor));
    }
}

#[tokio::test]
async fn cancelled_allocation_publishes_only_after_entering_and_drains_in_progress_work() {
    let kernel = super::super::test_kernel("cancelled-allocation").await;
    let server = kernel.test_txn_server();
    let workspace = server.workspace();
    let before = workspace.frontiers().await.unwrap().1.unwrap();
    let request = || kernel.begin_request(crate::Method::Get, "/state", None);

    let mut waiting = Box::pin(request());
    assert!(futures::poll!(&mut waiting).is_pending());
    drop(waiting);
    tokio::task::yield_now().await;
    assert_eq!(workspace.frontiers().await.unwrap().1, Some(before));

    let guard = workspace.hold_allocation_frontier().await;
    let mut publishing = Box::pin(request());
    assert!(futures::poll!(&mut publishing).is_pending());
    server.wait_for_publication().await;
    drop(publishing);

    let mut shutdown = Box::pin(kernel.shutdown());
    assert!(futures::poll!(&mut shutdown).is_pending());
    drop(guard);
    shutdown.await;

    let published = workspace.frontiers().await.unwrap().1.unwrap();
    assert!(published > before);
    assert!(!server.contains(&published));
}

#[tokio::test]
async fn allocation_pressure_preserves_cutoff_backoff() {
    let kernel = super::super::test_kernel("frontier-pressure").await;
    let path = super::super::test_path("frontier-pressure");
    let storage = crate::HostStorage::new(&crate::HostLimits::default().storage);
    let initial = isolated_server(&kernel, storage.workspace(&path).unwrap()).await;
    initial.finish_recovery().await.unwrap();
    let floor = initial.allocate().await.unwrap();
    drop(initial);
    drop(storage);

    let storage = crate::HostStorage::new(&crate::StorageLimits {
        minimum_free_disk_bytes: u64::MAX,
        ..crate::HostLimits::default().storage
    });

    let server = isolated_server(&kernel, storage.workspace(path).unwrap()).await;
    server.finish_recovery().await.unwrap();
    server.observe(floor).unwrap();

    let guard = server.workspace().hold_allocation_frontier().await;
    let isolated = kernel.with_test_txn_server(server.clone());
    let mut allocations = Box::pin(futures::future::join_all(
        (0..3).map(|_| isolated.test_bind(None, None)),
    ));

    assert!(futures::poll!(&mut allocations).is_pending());
    server.wait_for_publication().await;
    server.defer(floor, "injected cleanup failure", "fixture");
    drop(guard);

    for result in allocations.await {
        let error = result.expect_err("storage pressure rejects the whole group");
        assert!(error.pressure().is_some());
    }

    assert!(!server.is_ready());

    assert_eq!(server.workspace().frontiers().await.unwrap().1, Some(floor));
}

async fn isolated_server(kernel: &crate::Kernel, workspace: crate::Workspace) -> TxnServer {
    let config = TxnConfig::new(
        Arc::new(kernel.test_txn_server().protocol_authority().clone()),
        workspace,
        crate::HostResources::new(crate::HostLimits {
            transaction_ttl: Duration::from_secs(60),
            ..kernel.resources().limits().clone()
        })
        .unwrap(),
    );

    TxnServer::load(config).await.unwrap()
}

fn owner_context(server: &TxnServer, id: TxnId) -> AuthContext {
    let authority = server.protocol_authority();
    let token = crate::auth::Token::new(
        authority.host().clone(),
        SystemTime::now(),
        Duration::from_secs(60),
        authority.actor_id().to_owned(),
        crate::auth::wire_claim(crate::Claim::new(
            crate::uri::transaction_path(id).into(),
            umask::USER_EXEC,
        )),
    )
    .unwrap();

    AuthContext::new(authority.actor_id()).with_signed(authority.sign(token).unwrap())
}

#[tokio::test]
async fn decisions_retain_identities_until_cutoff_without_blocking_admission() {
    let kernel = super::super::test_kernel("retained-identities").await;
    let server =
        isolated_server(&kernel, super::super::test_workspace("retained-identities")).await;

    let isolated = kernel.with_test_txn_server(server.clone());
    server.finish_recovery().await.unwrap();
    let committed = isolated.test_bind(None, None).await.unwrap();
    let first = committed.id();
    kernel.test_libraries().claim(&committed).await.unwrap();
    committed
        .coordinate(TransactionOutcome::Commit)
        .await
        .unwrap();

    drop(committed);

    let (one, two) = tokio::join!(server.allocate(), server.allocate());
    let second = one.unwrap();
    let third = two.unwrap();
    assert_ne!(second, third);
    let rolled_back = isolated.test_seed_txn(second).unwrap();
    kernel.test_libraries().claim(&rolled_back).await.unwrap();
    rolled_back
        .coordinate(TransactionOutcome::Rollback)
        .await
        .unwrap();

    drop(rolled_back);
    assert_eq!(server.state.inner.lock().active.len(), 3);
    assert!(server.contains(&first));
    assert!(server.contains(&second));

    let context = owner_context(&server, first);
    let duplicate = isolated
        .test_bind(Some(first), Some(&context))
        .await
        .unwrap();

    assert_eq!(duplicate.id(), first);
    drop(duplicate);
    assert_eq!(server.state.inner.lock().active.len(), 3);
    let unseen = kernel.test_txn().await.id();
    let missing_auth = isolated.test_bind(Some(unseen), None).await.err().unwrap();
    assert_eq!(missing_auth.code(), tc_error::ErrorKind::Unauthorized);
    assert!(!server.contains(&unseen));
    let context = owner_context(&server, unseen);
    let participant = isolated
        .test_bind(Some(unseen), Some(&context))
        .await
        .unwrap();

    assert_eq!(participant.id(), unseen);
    drop(participant);
    drop(isolated.test_seed_txn(unseen).unwrap());
    assert_eq!(server.state.inner.lock().active.len(), 4);

    // The same deferral path used after frontier/workspace cleanup errors keeps
    // every retained identity and withdraws readiness until cleanup can finish.
    server.defer(
        first,
        "injected cleanup failure",
        TCError::internal("fixture"),
    );

    assert_eq!(server.state.inner.lock().active.len(), 4);
    assert!(isolated.test_bind(None, None).await.is_err());

    server
        .expire_due(Instant::now() + Duration::from_secs(120), &|_| {
            std::future::ready(Ok(()))
        })
        .await;

    assert!(!server.contains(&first));
    assert!(!server.contains(&second));
    assert!(server.state.inner.lock().active.is_empty());
    assert!(isolated.test_bind(None, None).await.is_ok());
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let future = now + Duration::from_secs(5);
    let id =
        TxnId::from_parts(NetworkTime::from_nanos(future.as_nanos() as u64), 0).with_trace([1; 32]);

    assert!(
        isolated
            .begin_request(crate::Method::Get, &format!("/host?txn_id={id}"), None)
            .await
            .is_err()
    );

    kernel.shutdown().await;
}

#[tokio::test]
async fn configured_lifetime_allows_older_continuations() {
    let kernel = super::super::test_kernel("older-continuation").await;
    let server = isolated_server(&kernel, super::super::test_workspace("older-continuation")).await;
    server.finish_recovery().await.unwrap();
    let isolated = kernel.with_test_txn_server(server.clone());
    let old = (SystemTime::now() - Duration::from_secs(4))
        .duration_since(UNIX_EPOCH)
        .unwrap();

    let id =
        TxnId::from_parts(NetworkTime::from_nanos(old.as_nanos() as u64), 0).with_trace([1; 32]);

    let auth = owner_context(&server, id);
    let txn = isolated.test_bind(Some(id), Some(&auth)).await.unwrap();
    assert_eq!(txn.id(), id);
    let request = isolated
        .begin_request(crate::Method::Get, &format!("/host?txn_id={id}"), None)
        .await
        .unwrap();

    assert_eq!(request.txn().id(), id);
}

#[tokio::test]
async fn only_signed_rollback_can_bind_after_work_expires() {
    let kernel = super::super::test_kernel("rollback-window").await;
    let server = isolated_server(&kernel, super::super::test_workspace("rollback-window")).await;
    server.finish_recovery().await.unwrap();
    let kernel = kernel.with_test_txn_server(server.clone());
    let now = SystemTime::now();
    let seconds = now.duration_since(UNIX_EPOCH).unwrap().as_secs() - 61;
    let stamp = Duration::from_secs(seconds) + Duration::from_millis(500);
    let id =
        TxnId::from_parts(NetworkTime::from_nanos(stamp.as_nanos() as u64), 0).with_trace([1; 32]);

    let cutoff = UNIX_EPOCH + stamp + Duration::from_secs(63);
    let signer = server.protocol_authority();
    let transaction: pathlink::Link = crate::uri::transaction_path(id).into();
    let grants = |path, mode| crate::auth::wire_claim(crate::Claim::new(path, mode));
    let owner = signer
        .sign_until(
            server.bearer_expiry(id),
            grants(transaction.clone(), umask::USER_EXEC),
        )
        .unwrap();

    assert_eq!(owner.expires(), cutoff + Duration::from_millis(500));
    let leader = signer
        .extend(
            owner,
            grants("/lib".parse().unwrap(), umask::USER_EXEC),
            now,
        )
        .unwrap();

    let target = format!("/lib?txn_id={id}");
    let unlocked = kernel
        .begin_request(crate::Method::Get, &target, Some(leader.jwt().to_owned()))
        .await;

    assert_eq!(
        unlocked.err().unwrap().code(),
        tc_error::ErrorKind::Conflict
    );

    let commit = signer
        .extend(
            leader.clone(),
            grants(transaction.clone(), umask::USER_WRITE),
            now,
        )
        .unwrap();

    let committed = kernel
        .begin_request(crate::Method::Put, &target, Some(commit.into_jwt()))
        .await;

    assert_eq!(
        committed.err().unwrap().code(),
        tc_error::ErrorKind::Conflict
    );

    let rollback = signer
        .extend(
            leader,
            grants(transaction, umask::USER_READ | umask::USER_WRITE),
            now,
        )
        .unwrap();

    let request = kernel
        .begin_request(
            crate::Method::Delete,
            &target,
            Some(rollback.jwt().to_owned()),
        )
        .await
        .unwrap();

    assert!(request.txn().check_active().is_err());
    assert!(request.execute_state(None).await.unwrap().is_none());

    // The bearer can still be cryptographically valid at the exact cutoff.
    server
        .state
        .inner
        .lock()
        .active
        .get_mut(&id)
        .unwrap()
        .cutoff = Instant::now();

    let late = kernel
        .begin_request(crate::Method::Delete, &target, Some(rollback.into_jwt()))
        .await;

    assert_eq!(late.err().unwrap().code(), tc_error::ErrorKind::Conflict);
    kernel.shutdown().await;
}

#[tokio::test]
async fn startup_restores_transactions_and_live_admission_resumes_before_cleanup() {
    let kernel = super::super::test_kernel("recovery-admission").await;
    let workspace = super::super::test_workspace("recovery-admission");
    let original = isolated_server(&kernel, workspace.clone()).await;
    original.finish_recovery().await.unwrap();
    let first = original.allocate().await.unwrap();
    let second = original.allocate().await.unwrap();
    for id in [first, second] {
        workspace
            .create_dir(id)
            .await
            .unwrap()
            .sync_all()
            .await
            .unwrap();
    }

    drop(original);

    let server = isolated_server(&kernel, workspace).await;
    let isolated = kernel.with_test_txn_server(server.clone());
    assert_eq!(server.state.inner.lock().active.len(), 2);
    let bootstrap = server.allocate_bootstrap().await.unwrap();
    let recovered = isolated.test_recovery_txn(second).unwrap();
    assert_eq!(recovered.id(), second);
    drop(recovered);

    // A WAL-only identity need not have left an old transaction workspace.
    let wal_only = kernel.test_txn().await.id();
    let recovered = isolated.test_recovery_txn(wal_only).unwrap();
    drop(recovered);
    assert_eq!(server.state.inner.lock().active.len(), 4);
    assert!(isolated.test_bind(None, None).await.is_err());
    assert!(server.state.worker.lock().await.is_none());

    server.finish_recovery().await.unwrap();
    assert!(server.allocate_bootstrap().await.is_err());
    drop(isolated.test_bind(None, None).await.unwrap());
    assert!(server.contains(&first));
    assert!(server.contains(&second));

    for _ in 0..4 {
        server
            .expire_due(Instant::now() + Duration::from_secs(120), &|_| {
                std::future::ready(Ok(()))
            })
            .await;
    }

    assert!(!server.contains(&bootstrap));
    assert!(server.state.inner.lock().active.is_empty());
    assert!(server.allocate().await.is_ok());
    kernel.shutdown().await;
}

#[test]
fn finalizer_failure_terminates_process() {
    const CHILD: &str = "TC_FINALIZER_FATAL_CASE";
    if let Ok(case) = std::env::var(CHILD) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        runtime.block_on(async {
            let kernel = super::super::test_kernel("fatal-finalizer").await;
            let txn = kernel.test_txn().await;
            let config = kernel.test_txn_server().state.config.clone();
            // Use an independent server so the kernel's normal expiry worker
            // cannot consume the injected worker's active transactions.
            let server = TxnServer::load(config.clone()).await.unwrap();

            server.finish_recovery().await.unwrap();
            server.observe(txn.id()).unwrap();
            // Bootstrap may leave an earlier active identity; the worker always
            // finalizes the oldest one first.
            for active in server.state.inner.lock().active.values_mut() {
                active.cutoff = Instant::now();
            }

            server.start_expiry(&tokio::runtime::Handle::current(), move |_| {
                let panic = case == "panic";
                async move {
                    if panic {
                        panic!("injected finalizer panic");
                    }

                    Err(TCError::internal("injected materialization failure"))
                }
            });

            tokio::time::sleep(Duration::from_secs(2)).await;
            panic!("finalizer did not terminate the host");
        });

        return;
    }

    for case in ["error", "panic"] {
        let output = crate::test_subprocess::command(
            "txn::server::tests::finalizer_failure_terminates_process",
            None,
        )
        .env(CHILD, case)
        .output()
        .unwrap();

        crate::test_subprocess::assert_aborted(output.status, (case, &output));
    }
}

#[tokio::test]
async fn participant_admission_during_allocation_preserves_both_identities() {
    let kernel = super::super::test_kernel("allocation-admission-race").await;
    let workspace = super::super::test_workspace("allocation-admission-race");
    let server = isolated_server(&kernel, workspace.clone()).await;
    let isolated = kernel.with_test_txn_server(server.clone());
    server.finish_recovery().await.unwrap();
    let participant = kernel.test_txn().await.id();

    let allocation = server.allocate();
    tokio::pin!(allocation);
    assert!(futures::poll!(&mut allocation).is_pending());
    drop(isolated.test_seed_txn(participant).unwrap());
    let allocated = allocation.await.unwrap();
    assert!(allocated > participant);

    assert_eq!(
        server
            .state
            .inner
            .lock()
            .active
            .keys()
            .copied()
            .collect::<Vec<_>>(),
        vec![participant, allocated]
    );

    assert_eq!(workspace.frontiers().await.unwrap().1, Some(allocated));

    server
        .expire_due(Instant::now() + Duration::from_secs(120), &|_| {
            std::future::ready(Ok(()))
        })
        .await;

    assert!(server.allocate().await.unwrap() > allocated);
    kernel.shutdown().await;
}

// Drive the real expiry/fatal boundary with the selected Kernel's Service tree.
pub(crate) async fn expire_services(kernel: &crate::Kernel) {
    use tc_ir::Transact;

    let server = kernel.test_txn_server();
    for active in server.state.inner.lock().active.values_mut() {
        active.cutoff = Instant::now();
    }

    let attempts = server.state.inner.lock().active.len();
    for _ in 0..attempts {
        let services = kernel.test_services();
        server
            .expire_due(Instant::now(), &move |cutoff| {
                let services = services.clone();
                async move { services.finalize(&cutoff).await }
            })
            .await;
    }

    assert!(server.state.inner.lock().active.is_empty());
}

#[tokio::test]
async fn shutdown_joins_active_finalization_after_cancelled_waiter() {
    let kernel = super::super::test_kernel("drain-finalizer").await;
    let config = kernel.test_txn_server().state.config.clone();
    let server = TxnServer::load(config.clone()).await.unwrap();

    server.finish_recovery().await.unwrap();
    let txn = server.allocate().await.unwrap();
    for active in server.state.inner.lock().active.values_mut() {
        active.cutoff = Instant::now();
    }

    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let finished = Arc::new(AtomicBool::new(false));
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let subject = kernel.test_services().clone();
    server.start_expiry(&tokio::runtime::Handle::current(), {
        let entered = entered.clone();
        let release = release.clone();
        let finished = finished.clone();
        let calls = calls.clone();
        move |cutoff| {
            let entered = entered.clone();
            let release = release.clone();
            let finished = finished.clone();
            let calls = calls.clone();
            let subject = subject.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                entered.notify_one();
                release.notified().await;
                use tc_ir::Transact;

                subject.finalize(&cutoff).await?;
                finished.store(true, Ordering::SeqCst);
                Ok(())
            }
        }
    });

    entered.notified().await;
    {
        let shutdown = server.stop_expiry();
        tokio::pin!(shutdown);
        assert!(futures::poll!(&mut shutdown).is_pending());
        assert!(!finished.load(Ordering::SeqCst));
    }

    release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(server.stop_expiry(), server.stop_expiry());
    })
    .await
    .unwrap();

    assert!(finished.load(Ordering::SeqCst));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(
        server
            .state
            .inner
            .lock()
            .latest_finalized
            .is_some_and(|id| id <= txn)
    );

    kernel.shutdown().await;
}

#[tokio::test]
async fn expiry_waits_for_clones_and_closes_binding() {
    let kernel = super::super::test_kernel("retained-expiry").await;
    let server = kernel.test_txn_server();
    let first = kernel.test_txn().await;
    let first_id = first.id();
    let older = TxnId::from_parts(
        NetworkTime::from_nanos(first_id.timestamp().as_nanos() - 1),
        0,
    )
    .with_trace([1; 32]);

    let first_clone = first.clone();
    let second_id = kernel.test_txn().await.id();
    let tracker = server.state.inner.lock().active[&first_id].calls.clone();
    // Remove only tokenless bootstrap entries so this probe starts at its subject.
    server.state.inner.lock().active.retain(|id, active| {
        assert!(*id >= first_id || active.calls.is_empty());
        *id >= first_id
    });

    let applied = std::sync::Mutex::new(Vec::new());
    let finalize = |id| {
        let unseen = TxnId::from_parts(older.timestamp(), 1).with_trace([1; 32]);
        assert!(kernel.test_seed_txn(unseen).is_err());
        applied.lock().unwrap().push(id);
        std::future::ready(Ok(()))
    };

    {
        // Advance the expiry observation deterministically, without changing the clock.
        let expiry = server.expire_due(Instant::now() + Duration::from_secs(60), &finalize);
        tokio::pin!(expiry);
        assert!(futures::poll!(&mut expiry).is_pending());
        assert!(tracker.is_closed());
        assert!(applied.lock().unwrap().is_empty());
        let target = format!("{}?txn_id={first_id}", crate::uri::HOST_ROOT);
        let error = kernel
            .begin_request(tc_ir::Method::Get, &target, None)
            .await
            .err()
            .expect("closed transaction rejects binding");

        assert_eq!(error.code(), tc_error::ErrorKind::Conflict);
        let older_call = kernel.test_seed_txn(older).unwrap();
        drop(first);
        assert!(futures::poll!(&mut expiry).is_pending());
        drop(first_clone);
        tokio::time::timeout(Duration::from_secs(5), expiry)
            .await
            .unwrap();

        assert!(applied.lock().unwrap().is_empty());
        drop(older_call);
    }

    assert!(tracker.is_empty());
    server
        .expire_due(Instant::now() + Duration::from_secs(60), &finalize)
        .await;

    server.observe(first_id).unwrap();
    assert!(
        !server.contains(&first_id),
        "late observation cannot reopen a finalized identity"
    );

    assert_eq!(*applied.lock().unwrap(), vec![second_id]);
    server
        .expire_due(Instant::now() + Duration::from_secs(60), &finalize)
        .await;

    assert_eq!(*applied.lock().unwrap(), vec![second_id]);
    kernel.shutdown().await;
}

#[tokio::test]
async fn expiry_batches_quiescent_prefix_and_respects_active_and_unexpired_barriers() {
    use tc_collection::{
        Collection, CollectionView, StorageContext, collection::CollectionSchema,
        tensor::TensorSchema,
    };
    use tc_state::StateView;

    let mut limits = crate::HostLimits::default();
    limits.ingress.in_flight_requests = 2;
    let kernel = super::super::test_kernel_with_limits(
        "batched-expiry",
        super::super::test_workspace("batched-expiry"),
        limits,
    )
    .await;

    let server = isolated_server(&kernel, super::super::test_workspace("batched-expiry")).await;
    server.finish_recovery().await.unwrap();
    let isolated = kernel.with_test_txn_server(server.clone());
    let deadline = crate::Deadline::after(Duration::from_secs(2));
    let request = isolated
        .begin_request_at(deadline, crate::Method::Get, "/state", None)
        .await
        .unwrap();

    let first = request.txn().id();
    let dir = request.txn().create_dir().await.unwrap();
    let schema = TensorSchema::new(
        tc_value::NumberType::Float(number_general::FloatType::F64),
        vec![2].into(),
        None,
    )
    .unwrap();

    let Collection::Tensor(tensor) =
        Collection::<TxnHandle>::create(dir, CollectionSchema::Tensor(schema))
            .await
            .unwrap()
    else {
        unreachable!()
    };

    let computed = crate::State::from(Collection::from(tensor.abs(first).await.unwrap()));
    let root = request
        .into_response(crate::State::Tuple(vec![computed]))
        .into_native();

    let child = root
        .project::<_, ()>(|node| {
            Ok(node
                .into_elements()
                .ok()
                .unwrap()
                .next()
                .unwrap()
                .retain()
                .unwrap())
        })
        .await
        .unwrap()
        .unwrap();

    let (_, mut reader) = child
        .stream(|view, deadline| {
            let StateView::Collection(CollectionView::Tensor(view)) = view else {
                panic!("expected a Tensor view");
            };

            Ok(view.into_elements(move || deadline.check()).into_elements())
        })
        .await
        .unwrap();

    let request = isolated
        .begin_request_at(deadline, crate::Method::Get, "/state", None)
        .await
        .unwrap();

    let second = request.txn().id();
    let second_expiry = request.txn().expiry_deadline();
    let bytes: Arc<[u8]> = Arc::new([7]);
    let weak = Arc::downgrade(&bytes);
    let unprojected = request
        .into_response(crate::State::from(tc_value::Value::Bytes(bytes)))
        .into_native();

    let full = isolated.admit_projection(deadline).await.unwrap();
    let read = || unprojected.project::<_, ()>(|_| Ok(()));
    let mut capacity_waiter = std::pin::pin!(read());
    assert!(futures::poll!(&mut capacity_waiter).is_pending());
    let mut sibling_waiter = std::pin::pin!(read());
    assert!(futures::poll!(&mut sibling_waiter).is_pending());
    // A parked capacity waiter may already have a semaphore reservation.
    drop(full);

    let middle = server.allocate().await.unwrap();
    let last = server.allocate().await.unwrap();
    let active = isolated.test_seed_txn(middle).unwrap();
    let now = Instant::now() + Duration::from_secs(120);
    let applied = std::sync::Mutex::new(Vec::new());
    let finalize = |cutoff| {
        for (_, entry) in server.state.inner.lock().active.range(..=cutoff) {
            assert!(entry.calls.is_closed());
            assert!(entry.calls.is_empty());
        }

        applied.lock().unwrap().push(cutoff);
        std::future::ready(Ok(()))
    };

    // Release idle results while an earlier capability blocks canonical finalization.
    let held = isolated.test_seed_txn(first).unwrap();
    let mut expiry = std::pin::pin!(server.expire_due(now, &finalize));
    assert!(futures::poll!(&mut expiry).is_pending());

    assert_eq!(
        unprojected
            .inspect(|node| {
                assert!(node.collection_schema()?.is_none());
                server.expire_results_at(deadline.instant());
                Ok(())
            })
            .unwrap_err()
            .code(),
        tc_error::ErrorKind::Unavailable
    );

    assert!(weak.upgrade().is_none());
    let first_slot = isolated.admit_projection(deadline).await.unwrap();
    let second_slot = isolated.admit_projection(deadline).await.unwrap();
    drop((first_slot, second_slot));
    assert!(
        child
            .inspect(|node| node.collection_schema().map(|schema| schema.is_some()))
            .unwrap()
    );

    assert!(server.expire_results_at(second_expiry.instant()).is_none());
    assert!(futures::poll!(&mut expiry).is_pending());
    assert!(applied.lock().unwrap().is_empty());
    assert!(
        matches!(futures::StreamExt::next(&mut reader).await, Some(Err(error)) if error.code() == tc_error::ErrorKind::Conflict)
    );

    for response in [&root, &child] {
        assert_eq!(
            response.inspect(|_| Ok(())).unwrap_err().code(),
            tc_error::ErrorKind::Conflict
        );
    }

    drop(held);
    isolated.deadline().wait(expiry).await.unwrap();
    assert_eq!(*applied.lock().unwrap(), vec![second]);
    assert!(!server.contains(&first));
    assert!(!server.contains(&second));
    for error in [
        capacity_waiter.await.unwrap_err(),
        sibling_waiter.await.unwrap_err(),
    ] {
        assert_eq!(error.code(), tc_error::ErrorKind::Unavailable);
    }

    assert!(server.contains(&middle));
    assert!(server.contains(&last));
    assert!(isolated.test_seed_txn(first).is_err());
    drop(active);

    server
        .state
        .inner
        .lock()
        .active
        .get_mut(&last)
        .unwrap()
        .cutoff = now + Duration::from_secs(60);

    server.expire_due(now, &finalize).await;
    assert_eq!(*applied.lock().unwrap(), vec![second, middle]);
    assert!(server.contains(&last));
    server.expire_due(now, &finalize).await;
    assert_eq!(*applied.lock().unwrap(), vec![second, middle]);
    server
        .expire_due(now + Duration::from_secs(60), &finalize)
        .await;

    assert_eq!(*applied.lock().unwrap(), vec![second, middle, last]);
    assert!(server.state.inner.lock().active.is_empty());
    kernel.shutdown().await;
}

#[tokio::test]
async fn batched_cleanup_backoff_is_owned_by_the_oldest_retained_identity() {
    let kernel = super::super::test_kernel("batched-backoff").await;
    let server = isolated_server(&kernel, super::super::test_workspace("batched-backoff")).await;
    let isolated = kernel.with_test_txn_server(server.clone());
    server.finish_recovery().await.unwrap();
    let first = server.allocate().await.unwrap();
    let last = server.allocate().await.unwrap();
    let now = Instant::now();
    for active in server.state.inner.lock().active.values_mut() {
        active.cutoff = now;
        active.calls.close();
    }

    server.defer(last, "injected batched cleanup failure", "fixture");
    assert!(server.state.inner.lock().active[&first].retry.is_some());
    assert!(server.state.inner.lock().active[&last].retry.is_none());
    let applied = std::sync::Mutex::new(Vec::new());
    let finalize = |cutoff| {
        applied.lock().unwrap().push(cutoff);
        std::future::ready(Ok(()))
    };

    server.expire_due(now, &finalize).await;
    assert!(applied.lock().unwrap().is_empty());
    assert!(!server.is_ready());
    assert!(isolated.test_bind(None, None).await.is_err());
    server
        .expire_due(now + Duration::from_secs(2), &finalize)
        .await;

    assert_eq!(*applied.lock().unwrap(), vec![last]);
    assert!(server.is_ready());
    assert!(server.state.inner.lock().active.is_empty());
    kernel.shutdown().await;
}

#[tokio::test]
async fn shutdown_interrupts_retained_capability_wait() {
    let kernel = super::super::test_kernel("retained-shutdown").await;
    let txn = kernel.test_txn().await;
    let server = kernel.test_txn_server();
    let tracker = server.state.inner.lock().active[&txn.id()].calls.clone();
    server.state.inner.lock().active.retain(|id, active| {
        assert!(*id >= txn.id() || active.calls.is_empty());
        *id >= txn.id()
    });

    let finalize = |_| async { panic!("retained capability must prevent materialization") };
    let expiry = server.expire_due(Instant::now() + Duration::from_secs(60), &finalize);
    tokio::pin!(expiry);
    assert!(futures::poll!(&mut expiry).is_pending());
    tokio::time::timeout(Duration::from_secs(5), kernel.shutdown())
        .await
        .unwrap();

    expiry.await;
    assert!(!tracker.is_empty());
    assert!(server.contains(&txn.id()));
    drop(txn);
    assert!(tracker.is_empty());
}
