use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::FutureExt;
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use tc_error::{TCError, TCResult};
use tc_ir::{NetworkTime, TxnId};
use tokio::time::Instant;

use super::handle::ClaimContext;
use super::{TxnConfig, TxnHandle};
use crate::auth::{AuthContext, TokenVerifier};

const CLOCK_SKEW_GRACE: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransactionOutcome {
    Commit,
    Rollback,
}

impl TransactionOutcome {
    pub(crate) fn from_method(method: tc_ir::Method) -> Option<Self> {
        match method {
            tc_ir::Method::Put => Some(Self::Commit),
            tc_ir::Method::Delete => Some(Self::Rollback),
            _ => None,
        }
    }

    pub(crate) fn method(self) -> tc_ir::Method {
        match self {
            Self::Commit => tc_ir::Method::Put,
            Self::Rollback => tc_ir::Method::Delete,
        }
    }

    pub(crate) fn commits(self) -> bool {
        self == Self::Commit
    }
}

#[derive(Clone)]
pub(crate) struct TxnServer {
    state: Arc<TxnState>,
}

struct TxnState {
    config: TxnConfig,
    allocation: Arc<tokio::sync::Mutex<()>>,
    inner: Mutex<Inner>,
    notify: tokio::sync::Notify,
    published: AtomicBool,
    verifier: Arc<dyn TokenVerifier>,
    stop: tokio_util::sync::CancellationToken,
    worker: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

struct Inner {
    active: BTreeMap<TxnId, Active>,
    finalizing: Option<TxnId>,
    latest_finalized: Option<TxnId>,
    last_allocated: Option<TxnId>,
}

impl Inner {
    fn check_cutoff(&self, id: TxnId) -> TCResult<()> {
        let cutoff = self.latest_finalized.max(self.finalizing);
        if cutoff.is_some_and(|cutoff| id <= cutoff) {
            return Err(TCError::conflict("transaction is finalizing or finalized"));
        }

        Ok(())
    }
}

struct Active {
    calls: tokio_util::task::TaskTracker,
    expires: Instant,
    retry: Option<Instant>,
}

impl TxnServer {
    pub(crate) fn resources(&self) -> &crate::HostResources {
        self.state.config.resources()
    }

    pub(super) fn workspace(&self) -> &crate::Workspace {
        self.state.config.workspace()
    }

    pub(super) fn bearer_expiry(&self, id: TxnId) -> SystemTime {
        let cutoff = self.cutoff_time(id);
        UNIX_EPOCH + Duration::from_secs(cutoff.as_secs() + u64::from(cutoff.subsec_nanos() != 0))
    }

    pub(crate) fn protocol_authority(&self) -> &crate::ProtocolAuthority {
        self.state.config.protocol()
    }

    pub(crate) fn verifier(&self) -> &Arc<dyn TokenVerifier> {
        &self.state.verifier
    }

    pub(crate) async fn load(
        config: TxnConfig,
        verifier: Arc<dyn TokenVerifier>,
    ) -> TCResult<Self> {
        let server = Self {
            state: Arc::new(TxnState {
                config,
                allocation: Arc::new(tokio::sync::Mutex::new(())),
                inner: Mutex::new(Inner {
                    active: BTreeMap::new(),
                    finalizing: None,
                    latest_finalized: None,
                    last_allocated: None,
                }),
                notify: tokio::sync::Notify::new(),
                published: AtomicBool::new(false),
                verifier,
                stop: tokio_util::sync::CancellationToken::new(),
                worker: tokio::sync::Mutex::new(None),
            }),
        };

        server.restore_frontier().await?;
        Ok(server)
    }

    pub(crate) fn bind_existing(
        &self,
        id: TxnId,
        token: Option<&AuthContext>,
        kernel: Arc<crate::kernel::KernelInner>,
    ) -> TCResult<TxnHandle> {
        self.check_ready()?;
        self.check_inbound(id)?;
        let auth = token.ok_or_else(|| TCError::unauthorized("missing transaction authority"))?;
        let signed = auth
            .signed()
            .ok_or_else(|| TCError::unauthorized("missing signed transaction authority"))?;

        let (claims, snapshot) = ClaimContext::verified(id, Arc::clone(signed))
            .map_err(|_| TCError::unauthorized("invalid transaction authority"))?;

        self.handle(
            id,
            false,
            Some((auth, snapshot.read_only, claims)),
            kernel,
            false,
        )
    }

    pub(crate) async fn bind_new<A: Send + 'static>(
        &self,
        token: Option<AuthContext>,
        kernel: Arc<crate::kernel::KernelInner>,
        deadline: crate::Deadline,
        admission: A,
    ) -> TCResult<(TxnHandle, A)> {
        self.check_ready()?;
        let allocation = deadline
            .wait(Arc::clone(&self.state.allocation).lock_owned())
            .await?;

        deadline.check()?;
        self.check_ready()?;

        let id = self.next_id();
        let read_only = token
            .as_ref()
            .and_then(AuthContext::signed)
            .map(|signed| super::protocol_snapshot(id, signed))
            .transpose()?
            .is_some_and(|claims| claims.read_only);

        deadline.check()?;

        let server = self.clone();
        // Publication holds admission through completion even if the caller times out.
        let publish = tokio::spawn(async move {
            let _allocation = allocation;
            server.publish_id(id).await?;
            Ok::<_, TCError>(admission)
        });

        let admission = match deadline.wait(publish).await? {
            Ok(result) => result?,
            Err(error) => {
                self.fatal_recovery(format!("allocation publication task failed: {error}"))
            }
        };

        deadline.check()?;
        let context = token
            .as_ref()
            .map(|auth| (auth, read_only, ClaimContext::default()));

        let txn = self.handle(id, true, context, kernel, false)?;
        Ok((txn, admission))
    }

    fn check_ready(&self) -> TCResult<()> {
        self.is_ready()
            .then_some(())
            .ok_or_else(storage_unavailable)
    }

    pub(crate) fn bind_seed(
        &self,
        txn_id: TxnId,
        kernel: Arc<crate::kernel::KernelInner>,
    ) -> TCResult<TxnHandle> {
        self.check_ready()?;
        self.check_inbound(txn_id)?;
        self.handle(txn_id, false, None, kernel, false)
    }

    /// Only startup recovery of validated Chain records may bind expired IDs.
    /// This capability never crosses the request authentication boundary.
    pub(crate) fn bind_recovery(
        &self,
        txn_id: TxnId,
        kernel: Arc<crate::kernel::KernelInner>,
    ) -> TCResult<TxnHandle> {
        use tc_collection::StorageContext;

        if self.state.published.load(Ordering::Acquire) {
            return Err(TCError::conflict("recovery requires an unpublished host"));
        }

        let mut txn = self.handle(txn_id, false, None, kernel, true)?;
        // Startup replay is an unpublished inspection/recovery capability, not
        // ordinary host execution. Its errors must prevent publication.
        txn.recovering = true;
        Ok(txn.subcontext_unique())
    }

    pub(crate) async fn finish_recovery(&self) -> TCResult<()> {
        self.workspace().sync_control_root().await?;
        let cutoff = self.state.inner.lock().latest_finalized;
        if let Some(cutoff) = cutoff {
            self.state.config.workspace().remove_through(cutoff).await?;
        }

        self.state.published.store(true, Ordering::Release);
        self.state.notify.notify_one();
        Ok(())
    }

    fn handle(
        &self,
        id: TxnId,
        autocommit: bool,
        context: Option<(&AuthContext, bool, ClaimContext)>,
        kernel: Arc<crate::kernel::KernelInner>,
        recovering: bool,
    ) -> TCResult<TxnHandle> {
        let rollback = context
            .as_ref()
            .is_some_and(|(_, _, claims)| claims.is_rollback());

        let (expires, cutoff, activity) = {
            let mut inner = self.state.inner.lock();
            if !recovering && !self.ready(&inner) {
                return Err(storage_unavailable());
            }

            let cutoff = inner
                .active
                .get(&id)
                .map_or_else(|| self.expiry(id), |active| active.expires);

            let expires = if recovering {
                self.resources().deadline().instant()
            } else {
                cutoff - CLOCK_SKEW_GRACE
            };

            if !recovering && (if rollback { cutoff } else { expires }) <= Instant::now() {
                return Err(TCError::conflict("transaction has expired"));
            }

            let active = self.admit(&mut inner, id)?;
            if active.calls.is_closed() {
                return Err(TCError::conflict("transaction has expired"));
            }

            (expires, cutoff, active.calls.token())
        };

        self.state.notify.notify_one();
        Ok(TxnHandle::new(
            id,
            self.clone(),
            kernel,
            context,
            autocommit,
            (expires, cutoff),
            activity,
        ))
    }

    fn admit<'a>(&self, inner: &'a mut Inner, id: TxnId) -> TCResult<&'a mut Active> {
        inner.check_cutoff(id)?;

        Ok(inner.active.entry(id).or_insert_with(|| Active {
            calls: tokio_util::task::TaskTracker::new(),
            expires: self.expiry(id),
            retry: None,
        }))
    }

    #[cfg(test)]
    pub(crate) async fn allocate(&self) -> TCResult<TxnId> {
        self.allocate_ownerless().await
    }

    /// Allocate the ordinary read transaction used by unpublished kernel construction.
    pub(crate) async fn allocate_bootstrap(&self) -> TCResult<TxnId> {
        if self.state.published.load(Ordering::Acquire) {
            return Err(TCError::conflict("bootstrap requires an unpublished host"));
        }

        self.allocate_ownerless().await
    }

    async fn allocate_ownerless(&self) -> TCResult<TxnId> {
        let _allocation = self.state.allocation.lock().await;
        let id = self.next_id();
        self.publish_id(id).await?;
        self.admit(&mut self.state.inner.lock(), id)?;
        self.state.notify.notify_one();
        Ok(id)
    }

    fn next_id(&self) -> TxnId {
        let inner = self.state.inner.lock();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64;

        let floor = inner
            .last_allocated
            .max(inner.latest_finalized)
            .max(inner.finalizing);

        let (timestamp, nonce) = match floor {
            Some(floor) if now <= floor.timestamp().as_nanos() => {
                if floor.nonce() == u16::MAX {
                    (floor.timestamp().as_nanos().saturating_add(1), 0)
                } else {
                    (floor.timestamp().as_nanos(), floor.nonce() + 1)
                }
            }
            _ => (now, 0),
        };

        let timestamp = NetworkTime::from_nanos(timestamp);
        TxnId::from_parts(timestamp, nonce).with_trace(compute_trace(
            self.state.config.protocol().actor_id(),
            timestamp,
            nonce,
        ))
    }

    async fn publish_id(&self, id: TxnId) -> TCResult<()> {
        if let Err(error) = self.state.config.workspace().write_last_allocated(id).await {
            if error.requires_recovery() && self.state.published.load(Ordering::Acquire) {
                self.fatal_recovery(format!(
                    "transaction frontier publication failed: {error}; causes: {:?}",
                    error.causes()
                ));
            }

            return Err(error);
        }

        self.state.inner.lock().last_allocated = Some(id);
        Ok(())
    }

    pub(crate) fn start_expiry<F, Fut>(&self, runtime: &tokio::runtime::Handle, finalize: F)
    where
        F: Fn(TxnId) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = TCResult<()>> + Send + 'static,
    {
        let mut worker = self
            .state
            .worker
            .try_lock()
            .expect("expiry starts before shutdown");

        assert!(worker.is_none(), "expiry starts once");
        let server = self.clone();
        *worker = Some(runtime.spawn(async move {
            if std::panic::AssertUnwindSafe(server.run_expiry(finalize))
                .catch_unwind()
                .await
                .is_err()
            {
                server.fatal_recovery("canonical recovery required: finalizer worker panicked");
            }
        }));
    }

    pub(crate) async fn stop_expiry(&self) {
        self.state.stop.cancel();
        let mut worker = self.state.worker.lock().await;
        if let Some(task) = worker.as_mut() {
            // Borrow the handle until completion: cancelling this waiter must not
            // detach a worker which another shutdown caller still needs to join.
            if let Err(error) = task.await {
                self.fatal_recovery(format!(
                    "canonical recovery required: finalizer worker failed: {error}"
                ));
            }

            *worker = None;
        }
    }

    async fn run_expiry<F, Fut>(&self, finalize: F)
    where
        F: Fn(TxnId) -> Fut + Send + Sync,
        Fut: std::future::Future<Output = TCResult<()>> + Send,
    {
        loop {
            match self.next_expiry() {
                Some(deadline) => tokio::select! {
                    biased;
                    _ = self.state.stop.cancelled() => return,
                    _ = tokio::time::sleep_until(deadline) => self.expire_due(Instant::now(), &finalize).await,
                    _ = self.state.notify.notified() => {}
                },
                None => tokio::select! {
                    biased;
                    _ = self.state.stop.cancelled() => return,
                    _ = self.state.notify.notified() => {}
                },
            }
        }
    }

    fn next_expiry(&self) -> Option<Instant> {
        self.state
            .inner
            .lock()
            .active
            .first_key_value()
            .map(|(_, active)| active.retry.unwrap_or(active.expires))
    }

    async fn expire_due<F, Fut>(&self, now: Instant, finalize: &F)
    where
        F: Fn(TxnId) -> Fut,
        Fut: std::future::Future<Output = TCResult<()>>,
    {
        let due = {
            let inner = self.state.inner.lock();
            inner.active.first_key_value().and_then(|(id, active)| {
                if active.retry.unwrap_or(active.expires) > now {
                    return None;
                }

                // Binding and closure share this mutex. Existing capability clones
                // retain tokens; no later binding can enter this transaction.
                active.calls.close();
                Some((*id, active.calls.clone()))
            })
        };

        let Some((cutoff, calls)) = due else { return };

        // Shutdown may stop this ownership wait, but never native materialization.
        tokio::select! {
            biased;
            _ = self.state.stop.cancelled() => return,
            _ = calls.wait() => {}
        }

        // Recheck the prefix after waiting, then seal it against new identities
        // through materialization and cleanup.
        let cutoff = {
            let mut inner = self.state.inner.lock();
            if inner
                .active
                .first_key_value()
                .is_none_or(|(&id, _)| id != cutoff)
            {
                return;
            }

            let mut last = cutoff;
            for (&id, active) in inner.active.range(cutoff..) {
                if active.retry.unwrap_or(active.expires) > now || !active.calls.is_empty() {
                    break;
                }

                active.calls.close();
                last = id;
            }

            inner.finalizing = Some(last);
            last
        };

        if let Err(error) = finalize(cutoff).await {
            self.fatal_recovery(format!(
                "canonical recovery required: failed to finalize resources at {cutoff}: {error}; causes: {:?}",
                error.causes()
            ));
        }

        if let Err(error) = self
            .state
            .config
            .workspace()
            .write_latest_finalized(cutoff)
            .await
        {
            if error.requires_recovery() {
                self.fatal_recovery(format!("finalized frontier publication failed: {error}"));
            }

            self.defer(cutoff, "persist finalized cutoff", error);
            return;
        }

        if let Err(error) = self.state.config.workspace().remove_through(cutoff).await {
            self.defer(cutoff, "clean transaction workspaces", error);
            return;
        }

        {
            let mut inner = self.state.inner.lock();
            inner.latest_finalized = Some(cutoff);
            inner.finalizing = None;
            inner.active.retain(|id, _| *id > cutoff);
        }

        self.state.notify.notify_one();
    }

    // Failed cleanup or materialization requires recovery. A task panic alone
    // would leave the host serving requests against uncertain state.
    pub(crate) fn fatal_recovery(&self, error: impl std::fmt::Display) -> ! {
        use std::io::Write;

        self.state.published.store(false, Ordering::Release);

        // Fatal diagnostics must survive an uninitialized logging backend.
        let _ = writeln!(std::io::stderr().lock(), "{error}");
        std::process::abort()
    }

    fn defer(&self, cutoff: TxnId, operation: &str, error: impl std::fmt::Display) {
        log::error!("failed to {operation} at transaction cutoff {cutoff}: {error}");
        if let Some((_, active)) = self.state.inner.lock().active.range_mut(..=cutoff).next() {
            active.retry = Some(Instant::now() + Duration::from_secs(1));
        }

        self.state.notify.notify_one();
    }

    async fn restore_frontier(&self) -> TCResult<()> {
        let (latest_finalized, last_allocated) = self.state.config.workspace().frontiers().await?;
        let workspaces = self.state.config.workspace().transaction_ids().await?;
        {
            let mut inner = self.state.inner.lock();
            inner.latest_finalized = latest_finalized;
            inner.last_allocated = last_allocated;
            for txn_id in workspaces.iter().copied() {
                if latest_finalized.is_none_or(|cutoff| txn_id > cutoff) {
                    self.admit(&mut inner, txn_id)?;
                }
            }
        }

        Ok(())
    }

    fn check_inbound(&self, id: TxnId) -> TCResult<()> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();

        if id.timestamp().as_nanos() == 0
            || u128::from(id.timestamp().as_nanos()) > (now + CLOCK_SKEW_GRACE).as_nanos()
        {
            return Err(TCError::bad_request("invalid transaction timestamp"));
        }

        self.state.inner.lock().check_cutoff(id)
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.ready(&self.state.inner.lock())
    }

    fn cutoff_time(&self, id: TxnId) -> Duration {
        let ttl = u64::try_from(self.state.config.ttl().as_nanos()).unwrap_or(u64::MAX);
        Duration::from_nanos(
            id.timestamp()
                .as_nanos()
                .saturating_add(ttl)
                .saturating_add(CLOCK_SKEW_GRACE.as_nanos() as u64),
        )
    }

    fn expiry(&self, id: TxnId) -> Instant {
        let remaining = (UNIX_EPOCH + self.cutoff_time(id))
            .duration_since(SystemTime::now())
            .unwrap_or_default();

        Instant::now() + remaining
    }

    fn ready(&self, inner: &Inner) -> bool {
        self.state.published.load(Ordering::Acquire)
            && inner
                .active
                .first_key_value()
                .is_none_or(|(_, active)| active.retry.is_none())
    }
}

fn storage_unavailable() -> TCError {
    TCError::new(
        tc_error::ErrorKind::Unavailable,
        "transaction storage is not ready",
    )
}

fn compute_trace(host_id: &str, timestamp: NetworkTime, nonce: u16) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(host_id.as_bytes());
    hasher.update(timestamp.as_nanos().to_be_bytes());
    hasher.update(nonce.to_be_bytes());
    hasher.finalize().into()
}

#[cfg(test)]
pub(super) use tests::test_verifier;

#[cfg(test)]
#[path = "../../tests/support/txn_server.rs"]
pub(crate) mod tests;
