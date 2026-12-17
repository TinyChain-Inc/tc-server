use std::{
    collections::BTreeMap,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use futures::FutureExt;
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use tc_error::{TCError, TCResult};
use tc_ir::{NetworkTime, TxnId};
use tokio::{sync::oneshot, time::Instant};

use super::{TxnConfig, TxnHandle, handle::Origin, token::Authority};
use crate::auth::{AuthContext, SignedToken};

const CLOCK_SKEW_GRACE: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransactionOutcome {
    Commit,
    Rollback,
}

impl TransactionOutcome {
    pub(crate) fn validate(method: tc_ir::Method, has_body: bool) -> TCResult<Self> {
        if has_body {
            return Err(TCError::conflict(
                "a transaction decision cannot have a body",
            ));
        }

        match method {
            tc_ir::Method::Put => Ok(Self::Commit),
            tc_ir::Method::Delete => Ok(Self::Rollback),
            _ => Err(TCError::conflict(
                "a locked transaction accepts only bodyless PUT or DELETE",
            )),
        }
    }

    #[cfg(feature = "http-client")]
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

type ResultTimers = BTreeMap<(Instant, usize), Weak<dyn Expire>>;

struct TxnState {
    config: TxnConfig,
    inner: Mutex<Inner>,
    notify: tokio::sync::Notify,
    results: Mutex<ResultTimers>,
    results_changed: tokio::sync::Notify,
    published: AtomicBool,
    stop: tokio_util::sync::CancellationToken,
    worker: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

struct Inner {
    active: BTreeMap<TxnId, Active>,
    finalizing: Option<TxnId>,
    latest_finalized: Option<TxnId>,
    last_allocated: Option<TxnId>,
    // While a publication is in flight, the publisher owns the next group too.
    pending: Option<Vec<Allocation>>,
}

struct Allocation {
    deadline: crate::Deadline,
    signed: Option<Weak<SignedToken>>,
    admission: Weak<dyn Send + Sync>,
    reply: oneshot::Sender<TCResult<(TxnId, bool)>>,
}

impl Allocation {
    fn prepare(&self, server: &TxnServer, previous: Option<TxnId>) -> TCResult<(TxnId, bool)> {
        self.deadline.check()?;
        let id = server.next_id(previous)?;
        let read_only = if let Some(signed) = &self.signed {
            let signed = signed
                .upgrade()
                .ok_or_else(|| TCError::conflict("allocation cancelled"))?;

            Authority::parse(id, signed)?.read_only
        } else {
            false
        };

        self.deadline.check()?;
        Ok((id, read_only))
    }
}

impl Inner {
    fn retrying(&self) -> bool {
        self.active
            .first_key_value()
            .is_some_and(|(_, active)| active.retry.is_some())
    }

    fn check_cutoff(&self, id: TxnId) -> TCResult<()> {
        let cutoff = self.latest_finalized.max(self.finalizing);
        if cutoff.is_some_and(|cutoff| id <= cutoff) {
            return Err(TCError::conflict("transaction is finalizing or finalized"));
        }

        Ok(())
    }

    fn admit(&mut self, id: TxnId, cutoff: Instant) -> TCResult<&mut Active> {
        self.check_cutoff(id)?;

        Ok(self.active.entry(id).or_insert_with(|| Active {
            calls: tokio_util::task::TaskTracker::new(),
            cutoff,
            retry: None,
        }))
    }
}

/// Release idle resources before waiting for transaction quiescence.
pub(crate) trait Expire: Send + Sync {
    /// Called under the scheduler lock. Do not release resources or wake readers here.
    fn next_deadline(&self) -> Option<Instant> {
        None
    }

    fn expire(&self);
}

pub(crate) struct ResultRegistration {
    state: Weak<TxnState>,
    deadline: Instant,
    extension: Option<Instant>,
    slot: Weak<dyn Expire>,
}

impl ResultRegistration {
    pub(crate) fn server(&self) -> Option<TxnServer> {
        self.state.upgrade().map(|state| TxnServer { state })
    }
}

impl Drop for ResultRegistration {
    fn drop(&mut self) {
        if let Some(state) = self.state.upgrade() {
            let mut results = state.results.lock();
            let address = self.slot.as_ptr().addr();
            results.remove(&(self.deadline, address));
            if let Some(extension) = self.extension {
                results.remove(&(extension, address));
            }
        }
    }
}

struct Active {
    calls: tokio_util::task::TaskTracker,
    cutoff: Instant,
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

    pub(crate) async fn load(config: TxnConfig) -> TCResult<Self> {
        let server = Self {
            state: Arc::new(TxnState {
                config,
                inner: Mutex::new(Inner {
                    active: BTreeMap::new(),
                    finalizing: None,
                    latest_finalized: None,
                    last_allocated: None,
                    pending: None,
                }),
                notify: tokio::sync::Notify::new(),
                results: Mutex::default(),
                results_changed: tokio::sync::Notify::new(),
                published: AtomicBool::new(false),
                stop: tokio_util::sync::CancellationToken::new(),
                worker: tokio::sync::Mutex::new(None),
            }),
        };

        server.restore_frontier().await?;
        Ok(server)
    }

    pub(crate) async fn bind_existing<A>(
        &self,
        id: TxnId,
        token: Option<AuthContext>,
        kernel: Arc<crate::kernel::KernelInner>,
        deadline: crate::Deadline,
        admit: impl AsyncFnOnce(bool) -> TCResult<A>,
    ) -> TCResult<(TxnHandle, A)> {
        self.check_inbound(id)?;
        let mut auth =
            token.ok_or_else(|| TCError::unauthorized("missing transaction authority"))?;

        let signed = auth
            .take_signed()
            .ok_or_else(|| TCError::unauthorized("missing signed transaction authority"))?;

        let claims = Authority::verified(id, signed)
            .map_err(|_| TCError::unauthorized("invalid transaction authority"))?;

        let admission = admit(claims.decision.is_some()).await?;
        let txn = self.handle(
            id,
            Origin::Participant,
            Some((auth, claims.read_only, Some(Arc::new(claims)))),
            kernel,
            deadline,
        )?;

        Ok((txn, admission))
    }

    pub(crate) async fn bind_new(
        &self,
        mut token: Option<AuthContext>,
        kernel: Arc<crate::kernel::KernelInner>,
        deadline: crate::Deadline,
        admission: &Arc<impl Send + Sync + 'static>,
    ) -> TCResult<TxnHandle> {
        let signed = token.as_mut().and_then(AuthContext::take_signed);
        let (id, read_only) = self
            .allocate_request(deadline, signed.as_ref(), admission)
            .await?;

        let context = token.map(|auth| (auth, read_only, None));

        self.handle(id, Origin::Request, context, kernel, deadline)
    }

    async fn allocate_request<A: Send + Sync + 'static>(
        &self,
        deadline: crate::Deadline,
        signed: Option<&Arc<SignedToken>>,
        admission: &Arc<A>,
    ) -> TCResult<(TxnId, bool)> {
        deadline.check()?;
        let (reply, result) = oneshot::channel();
        let request = Allocation {
            deadline,
            signed: signed.map(Arc::downgrade),
            admission: Arc::downgrade(admission) as Weak<dyn Send + Sync>,
            reply,
        };

        {
            let mut inner = self.state.inner.lock();
            if !self.ready(&inner) {
                return Err(storage_unavailable());
            }

            let pending = inner.pending.get_or_insert_with(|| {
                let server = self.clone();
                tokio::spawn(async move { server.publish_requests().await });
                Vec::new()
            });

            push_live(pending, request, |request| !request.reply.is_closed());
        }

        let result = deadline.wait(result).await?.unwrap_or_else(|err| {
            self.fatal_recovery(format!("allocation publisher stopped: {err}"))
        })?;

        deadline.check()?;
        Ok(result)
    }

    async fn publish_requests(&self) {
        let mut requests = Vec::new();
        let mut group = Vec::new();
        loop {
            {
                let mut inner = self.state.inner.lock();
                let pending = inner.pending.as_mut().expect("one allocation publisher");
                if pending.is_empty() {
                    inner.pending = None;
                    return;
                }

                std::mem::swap(&mut requests, pending);
            }

            let mut latest = None;
            for request in requests.drain(..) {
                if request.reply.is_closed() {
                    continue;
                }

                // Publication takes over the permit and shutdown guard only for
                // callers still waiting when their group starts.
                let Some(admission) = request.admission.upgrade() else {
                    continue;
                };

                match request.prepare(self, latest) {
                    Ok((id, read_only)) => {
                        latest = Some(id);
                        group.push((request.reply, admission, id, read_only));
                    }
                    Err(error) => {
                        let _ = request.reply.send(Err(error));
                    }
                }
            }

            if let Some(id) = latest {
                let published = self.publish_id(id).await;
                for (reply, admission, id, read_only) in group.drain(..) {
                    drop(admission);
                    let _ = reply.send(published.clone().map(|()| (id, read_only)));
                }
            }
        }
    }

    pub(crate) fn bind_seed(
        &self,
        txn_id: TxnId,
        kernel: Arc<crate::kernel::KernelInner>,
        deadline: crate::Deadline,
    ) -> TCResult<TxnHandle> {
        self.check_inbound(txn_id)?;
        self.handle(txn_id, Origin::Participant, None, kernel, deadline)
    }

    /// Only startup recovery of validated Chain records may bind expired IDs.
    /// This capability never crosses the request authentication boundary.
    pub(crate) fn bind_recovery(
        &self,
        txn_id: TxnId,
        kernel: Arc<crate::kernel::KernelInner>,
    ) -> TCResult<TxnHandle> {
        if self.state.published.load(Ordering::Acquire) {
            return Err(TCError::conflict("recovery requires an unpublished host"));
        }

        self.handle(
            txn_id,
            Origin::Recovery,
            None,
            kernel,
            self.resources().deadline(),
        )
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
        origin: Origin,
        context: Option<(AuthContext, bool, Option<Arc<Authority>>)>,
        kernel: Arc<crate::kernel::KernelInner>,
        deadline: crate::Deadline,
    ) -> TCResult<TxnHandle> {
        let recovering = origin == Origin::Recovery;
        let deadline = deadline.instant();

        let (times, activity, wake) = {
            let mut inner = self.state.inner.lock();
            if !recovering && !self.ready(&inner) {
                return Err(storage_unavailable());
            }

            let cutoff = inner
                .active
                .get(&id)
                .map_or_else(|| self.cutoff_instant(id), |active| active.cutoff);

            let expires = if recovering {
                deadline
            } else {
                cutoff - CLOCK_SKEW_GRACE
            };

            let until = if context
                .as_ref()
                .and_then(|(_, _, claims)| claims.as_ref())
                .is_some_and(|claims| claims.decision == Some(TransactionOutcome::Rollback))
            {
                cutoff
            } else {
                expires
            };

            if until <= Instant::now() {
                return Err(TCError::conflict("transaction has expired"));
            }

            // A new earliest ID changes the cutoff timer.
            let wake = inner
                .active
                .first_key_value()
                .is_none_or(|(first, _)| id < *first);

            let active = inner.admit(id, cutoff)?;
            if active.calls.is_closed() {
                return Err(TCError::conflict("transaction has expired"));
            }

            let times = (expires, cutoff, crate::Deadline::at(deadline.min(until)));
            (times, active.calls.token(), wake)
        };

        if wake {
            self.state.notify.notify_one();
        }

        Ok(TxnHandle::new(
            id,
            self.clone(),
            kernel,
            context,
            origin,
            times,
            activity,
        ))
    }

    pub(crate) fn retain_result(
        &self,
        id: Option<TxnId>,
        deadline: crate::Deadline,
        extension: Option<crate::Deadline>,
        result: &Arc<impl Expire + 'static>,
    ) -> Option<ResultRegistration> {
        let inner = id.map(|_| self.state.inner.lock());
        if deadline.is_expired()
            || inner.as_ref().zip(id).is_some_and(|(inner, id)| {
                inner
                    .active
                    .get(&id)
                    .is_none_or(|active| active.calls.is_closed())
            })
        {
            drop(inner);
            result.expire();
            return None;
        }

        // Register while the transaction is still open. Expiry releases the
        // result outside both locks, before cutoff waits for active readers.
        let slot = Arc::downgrade(result);
        let slot: Weak<dyn Expire> = slot;
        let key = (deadline.instant(), slot.as_ptr().addr());
        let mut results = self.state.results.lock();
        let earlier = results
            .first_key_value()
            .is_none_or(|(first, _)| key < *first);

        results.insert(key, slot.clone());
        if earlier {
            self.state.results_changed.notify_one();
        }

        Some(ResultRegistration {
            state: Arc::downgrade(&self.state),
            deadline: key.0,
            extension: extension
                .map(crate::Deadline::instant)
                .filter(|time| *time > key.0),
            slot,
        })
    }

    fn expire_results_at(&self, now: Instant) -> Option<Instant> {
        loop {
            let (result, extended) = {
                let mut results = self.state.results.lock();
                let (&(time, address), _) = results.first_key_value()?;
                if time > now {
                    return Some(time);
                }

                let (_, slot) = results.pop_first().expect("first result");
                let result = slot.upgrade();
                let next = result
                    .as_ref()
                    .and_then(|result| result.next_deadline())
                    .filter(|next| *next > now);

                if let Some(next) = next {
                    results.insert((next, address), slot);
                }

                (result, next.is_some())
            };

            if let Some(result) = result.filter(|_| !extended) {
                result.expire();
            }
        }
    }

    async fn expire_results(&self) {
        loop {
            let next = self.expire_results_at(Instant::now());
            tokio::select! {
                _ = self.state.stop.cancelled() => return,
                _ = Self::changed(&self.state.results_changed, next) => {}
            }
        }
    }

    pub(crate) fn revoke_results(&self) {
        let results = std::mem::take(&mut *self.state.results.lock());
        for result in results.into_values().filter_map(|slot| slot.upgrade()) {
            result.expire();
        }
    }

    /// Allocate the ordinary read transaction used by unpublished kernel construction.
    pub(crate) async fn allocate_bootstrap(&self) -> TCResult<TxnId> {
        if self.state.published.load(Ordering::Acquire) {
            return Err(TCError::conflict("bootstrap requires an unpublished host"));
        }

        // Startup is the only allocator before publication.
        let id = self.next_id(None)?;
        self.publish_id(id).await?;
        self.state.inner.lock().admit(id, self.cutoff_instant(id))?;
        self.state.notify.notify_one();
        Ok(id)
    }

    fn next_id(&self, previous: Option<TxnId>) -> TCResult<TxnId> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();

        let floor = {
            let inner = self.state.inner.lock();
            if inner.retrying() {
                return Err(storage_unavailable());
            }

            previous
                .max(inner.last_allocated)
                .max(inner.latest_finalized)
                .max(inner.finalizing)
        };

        let unavailable = || {
            TCError::new(
                tc_error::ErrorKind::Unavailable,
                "cannot allocate a transaction within the host clock-skew allowance",
            )
        };

        let nanos = u64::try_from(now.as_nanos()).map_err(|_| unavailable())?;
        let (timestamp, nonce) = match floor {
            Some(floor) if nanos <= floor.timestamp().as_nanos() => {
                let timestamp = floor.timestamp().as_nanos();
                let (nonce, carry) = floor.nonce().overflowing_add(1);
                let timestamp = timestamp
                    .checked_add(u64::from(carry))
                    .ok_or_else(unavailable)?;

                (timestamp, nonce)
            }
            _ => (nanos, 0),
        };

        if !valid_timestamp(timestamp, now) {
            return Err(unavailable());
        }

        let timestamp = NetworkTime::from_nanos(timestamp);
        let trace = compute_trace(self.state.config.protocol().actor_id(), timestamp, nonce);
        Ok(TxnId::from_parts(timestamp, nonce).with_trace(trace))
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
            // Result deadlines remain live while an older transaction waits for
            // quiescence or durable finalization.
            if std::panic::AssertUnwindSafe(async {
                tokio::join!(server.run_expiry(finalize), server.expire_results());
            })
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
            tokio::select! {
                biased;
                _ = self.state.stop.cancelled() => return,
                _ = Self::changed(&self.state.notify, self.next_expiry()) => self.expire_due(Instant::now(), &finalize).await,
            }
        }
    }

    async fn changed(notify: &tokio::sync::Notify, deadline: Option<Instant>) {
        let notified = notify.notified();
        if let Some(deadline) = deadline {
            let _ = tokio::time::timeout_at(deadline, notified).await;
        } else {
            notified.await;
        }
    }

    fn next_expiry(&self) -> Option<Instant> {
        self.state
            .inner
            .lock()
            .active
            .first_key_value()
            .map(|(_, active)| active.retry.unwrap_or(active.cutoff))
    }

    async fn expire_due<F, Fut>(&self, now: Instant, finalize: &F)
    where
        F: Fn(TxnId) -> Fut,
        Fut: std::future::Future<Output = TCResult<()>>,
    {
        let (cutoff, calls) = {
            let inner = self.state.inner.lock();
            let Some((&id, first)) = inner.active.first_key_value() else {
                return;
            };

            if first.retry.unwrap_or(first.cutoff) > now {
                return;
            }

            first.calls.close();
            (id, first.calls.clone())
        };

        tokio::select! {
            biased;
            _ = self.state.stop.cancelled() => return,
            _ = calls.wait() => {}
        }

        // Recheck the prefix after waiting, then seal it against new identities
        // through materialization and cleanup.
        let now = now.max(Instant::now());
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
                if active.retry.unwrap_or(active.cutoff) > now || !active.calls.is_empty() {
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
            while inner
                .active
                .first_key_value()
                .is_some_and(|(&id, _)| id <= cutoff)
            {
                inner.active.pop_first();
            }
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
                    inner.admit(txn_id, self.cutoff_instant(txn_id))?;
                }
            }
        }

        Ok(())
    }

    fn check_inbound(&self, id: TxnId) -> TCResult<()> {
        let inner = self.state.inner.lock();
        if !self.ready(&inner) {
            return Err(storage_unavailable());
        }

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();

        if !valid_timestamp(id.timestamp().as_nanos(), now) {
            return Err(TCError::bad_request("invalid transaction timestamp"));
        }

        inner.check_cutoff(id)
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

    fn cutoff_instant(&self, id: TxnId) -> Instant {
        let remaining = (UNIX_EPOCH + self.cutoff_time(id))
            .duration_since(SystemTime::now())
            .unwrap_or_default();

        Instant::now() + remaining
    }

    fn ready(&self, inner: &Inner) -> bool {
        self.state.published.load(Ordering::Acquire) && !inner.retrying()
    }
}

// Reclaim cancelled entries before growing. Leave room for turnover so a
// single cancellation cannot force a scan on every subsequent admission.
fn push_live<T>(entries: &mut Vec<T>, entry: T, live: impl FnMut(&T) -> bool) {
    if entries.len() == entries.capacity() {
        entries.retain(live);
        if entries.len() > entries.capacity() / 2 {
            entries.reserve(entries.capacity());
        }
    }

    entries.push(entry);
}

fn valid_timestamp(timestamp: u64, now: Duration) -> bool {
    timestamp != 0 && u128::from(timestamp) <= (now + CLOCK_SKEW_GRACE).as_nanos()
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
#[path = "../../tests/support/txn_server.rs"]
pub(crate) mod tests;
