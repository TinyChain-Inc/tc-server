use std::{
    fmt,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
};

use futures::{FutureExt, StreamExt, stream::FuturesUnordered};
use pathlink::Link;
use tc_error::{TCError, TCResult};
use tc_ir::{IntoView, Method, Transact, Transaction, TxnId};
use tokio::{
    sync::{mpsc, oneshot},
    time::Instant,
};
use tokio_util::task::{TaskTracker, task_tracker::TaskTrackerToken};
use umask::Mode;

use super::{Principal, token::Authority};
use crate::{
    Claim,
    auth::{AuthContext, SignedToken},
    cluster::{Membership, Participation},
};

mod gateway;

fn execution_unavailable(message: impl std::fmt::Display) -> TCError {
    TCError::resource_unavailable(
        message,
        tc_error::Pressure::new("/host/resource/graph", tc_error::PressureReason::Saturated),
    )
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Origin {
    Request,
    Participant,
    Recovery,
}

// Branches share the request's cutoff lease. Only a local decision that
// actually suspends needs a task which can outlive its delivery future.
struct Activity {
    _call: TaskTrackerToken,
    applications: OnceLock<TaskTracker>,
}

// Once application starts, interruption leaves the local outcome uncertain.
struct LocalDecision<'a> {
    txn: &'a TxnHandle,
    armed: bool,
}

impl Drop for LocalDecision<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.txn
                .fatal_recovery("local transaction application interrupted");
        }
    }
}

/// Transaction authority and retained storage lifetime. Clones delay expiry
/// materialization until released, but do not extend permission to execute.
/// Native callers must retain this capability while using transaction-backed
/// State, views, or streams, including after a request owner has been released.
#[derive(Clone)]
pub struct TxnHandle {
    id: TxnId,
    server: super::TxnServer,
    kernel: Arc<crate::kernel::KernelInner>,
    scope: Option<Arc<crate::txn::DependencyScope>>,
    auth_context: Option<Arc<AuthContext>>,
    protocol_claims: Arc<parking_lot::Mutex<Option<Arc<Authority>>>>,
    origin: Origin,
    read_only: bool,
    write_scope: Option<Arc<super::DependencyScope>>,
    participant: Option<Arc<Participation>>,
    deadline: crate::Deadline,
    expires: Instant,
    cutoff: Instant,
    activity: Arc<Activity>,
    graph_admitted: bool,
    execution_budget: Arc<AtomicUsize>,
    execution_depth: usize,
    execution: Option<mpsc::WeakSender<Invocation>>,
}

impl TxnHandle {
    pub(crate) fn fatal_recovery(&self, error: impl std::fmt::Display) -> ! {
        self.server
            .fatal_recovery(format_args!("transaction recovery required: {error}"))
    }

    /// Apply host policy only to locally classified storage failures.
    pub(crate) fn storage_error(&self, error: tc_error::TCError) -> tc_error::TCError {
        if error.requires_recovery() && self.origin != Origin::Recovery {
            self.fatal_recovery(format!(
                "live storage integrity failure: {error}; causes: {:?}",
                error.causes()
            ));
        }

        error
    }

    /// Construct from authentication and its already-validated read-only scope.
    pub(super) fn new(
        id: TxnId,
        server: super::TxnServer,
        kernel: Arc<crate::kernel::KernelInner>,
        context: Option<(AuthContext, bool, Option<Arc<Authority>>)>,
        origin: Origin,
        (expires, cutoff, deadline): (Instant, Instant, crate::Deadline),
        activity: TaskTrackerToken,
    ) -> Self {
        let (auth_context, read_only, claims) = context
            .map(|(auth, read_only, claims)| (Some(auth), read_only, claims))
            .unwrap_or_default();

        Self {
            id,
            server: server.clone(),
            kernel,
            scope: None,
            auth_context: auth_context.map(Arc::new),
            protocol_claims: Arc::new(parking_lot::Mutex::new(claims)),
            // Returning to the owning host does not turn a dependency into its caller.
            origin,
            read_only,
            write_scope: None,
            participant: None,
            deadline,
            expires,
            cutoff,
            activity: Arc::new(Activity {
                _call: activity,
                applications: OnceLock::new(),
            }),
            graph_admitted: false,
            execution_budget: Arc::new(AtomicUsize::new(
                server.resources().limits().execution.max_op_invocations,
            )),
            execution_depth: 0,
            execution: None,
        }
    }

    /// A retained capability delays materialization, not its fixed expiry.
    pub(crate) fn check_active(&self) -> tc_error::TCResult<()> {
        if self.expires <= Instant::now() {
            Err(TCError::conflict("transaction has expired"))
        } else {
            Ok(())
        }
    }

    pub(crate) fn check_scope(&self, deadline: crate::Deadline) -> TCResult<()> {
        self.check_active()?;
        deadline.check()
    }

    pub(crate) fn check_request(&self) -> TCResult<()> {
        let now = Instant::now();
        if now < self.expires
            || (now < self.cutoff && self.decision() == Some(super::TransactionOutcome::Rollback))
        {
            Ok(())
        } else {
            Err(TCError::conflict("transaction has expired"))
        }
    }

    /// Acquire an owned view within the projection budget and fixed expiry.
    /// Adapters retain the same budget through encoding and foreign conversion.
    pub(crate) async fn view(
        &self,
        state: crate::State,
        deadline: crate::Deadline,
    ) -> tc_error::TCResult<tc_state::StateView> {
        self.check_scope(deadline)?;
        state.check_depth()?;
        let view = deadline.run(state.into_view(self.clone())).await?;
        self.check_scope(deadline)?;
        Ok(view)
    }

    /// Latest deadline for reuse of a retained native result.
    pub fn expiry_deadline(&self) -> crate::Deadline {
        crate::Deadline::at(self.expires)
    }

    pub(crate) fn decision(&self) -> Option<super::TransactionOutcome> {
        self.protocol_claims
            .lock()
            .as_ref()
            .and_then(|claims| claims.decision)
    }

    pub(crate) fn is_locked(&self) -> bool {
        self.decision().is_some()
    }

    pub(crate) fn led_by(&self, path: &pathlink::PathBuf, host: &Link, actor: &str) -> bool {
        self.protocol_claims.lock().as_ref().is_some_and(|claims| {
            claims
                .leader(path)
                .is_some_and(|leader| &leader.0 == host && leader.1 == actor)
        })
    }

    pub(crate) fn resource_authority(
        &self,
        path: &pathlink::PathBuf,
        decision: Option<super::TransactionOutcome>,
    ) -> TCResult<(Principal, Option<Principal>)> {
        let claims = self.protocol_claims.lock();
        let (owner, leader) = claims
            .as_ref()
            .ok_or_else(|| TCError::unauthorized("missing transaction authority"))?
            .authority(path, decision)?;

        Ok((Arc::clone(owner), leader.cloned()))
    }

    pub(crate) fn decision_visited(
        &self,
        path: &pathlink::PathBuf,
        leader: &(Link, String),
    ) -> bool {
        self.protocol_claims
            .lock()
            .as_ref()
            .is_some_and(|claims| claims.visited(leader, path))
    }

    #[cfg(feature = "http-client")]
    pub(crate) fn claim_owner(&self) -> TCResult<Arc<SignedToken>> {
        let mut claims = self.protocol_claims.lock();
        self.extend_claims(
            &mut claims,
            self.server.protocol_authority(),
            crate::auth::wire_claim(Claim::new(
                crate::uri::transaction_path(self.id).into(),
                umask::USER_EXEC,
            )),
        )?;

        Ok(Arc::clone(claims.as_ref().expect("signed owner").token()))
    }

    pub(crate) fn adopt_claims(
        &self,
        peer: &crate::replication::Replica,
        resource: Option<&pathlink::PathBuf>,
        mut auth: AuthContext,
    ) -> TCResult<Self> {
        self.check_scope(self.deadline)?;
        let signed = auth
            .take_signed()
            .ok_or_else(|| TCError::unauthorized("missing signed transaction authority"))?;

        let claims = Authority::verified(self.id, signed)?;
        let valid = if let Some(path) = resource {
            let (owner, leader) = claims.authority(path, None)?;
            let local = self.server.protocol_authority();
            auth.claims.len() == 2
                && &owner.0 == local.host()
                && owner.1 == local.actor_id()
                && leader
                    .is_some_and(|leader| &leader.0 == peer.host() && leader.1 == peer.actor_id())
        } else {
            auth.claims.len() == 1 && claims.initial_owner(peer.host(), peer.actor_id())
        };

        if !valid {
            return Err(TCError::unauthorized("invalid bootstrap authority"));
        }

        if self
            .protocol_claims
            .lock()
            .as_ref()
            .is_some_and(|previous| previous.decision.is_some() || previous.owner != claims.owner)
        {
            return Err(TCError::unauthorized(
                "bootstrap changed transaction ownership",
            ));
        }

        self.kernel.check_auth_policy(&auth)?;
        self.register_peer_identity(peer)?;
        let mut txn = self.clone();
        txn.read_only |= claims.read_only;
        txn.protocol_claims = Arc::new(parking_lot::Mutex::new(Some(Arc::new(claims))));
        txn.auth_context = Some(Arc::new(auth));
        Ok(txn)
    }

    pub(crate) fn owns_invocation(&self) -> bool {
        self.protocol_claims
            .lock()
            .as_ref()
            .is_some_and(|claims| self.owns_claims(claims))
    }

    fn owns_claims(&self, claims: &Authority) -> bool {
        let authority = self.server.protocol_authority();
        self.origin == Origin::Request
            && claims.owner.as_deref().is_some_and(|(host, actor)| {
                authority.host() == host && actor == authority.actor_id()
            })
    }

    pub(crate) fn claim_cluster(
        &self,
        path: &pathlink::PathBuf,
        authority: &crate::ProtocolAuthority,
    ) -> TCResult<()> {
        let mut claims = self.protocol_claims.lock();
        let ownerless = if let Some(claims) = claims.as_ref() {
            if claims.decision.is_some() {
                return Err(TCError::conflict("a locked transaction cannot accept work"));
            }

            if claims.leader(path).is_some() {
                return Ok(());
            }

            false
        } else {
            true
        };

        let mut grants = std::collections::BTreeMap::new();
        if ownerless {
            grants.insert(
                crate::uri::transaction_path(self.id),
                u32::from(umask::USER_EXEC),
            );
        }

        grants.insert(path.clone(), u32::from(umask::USER_EXEC));
        self.extend_claims(&mut claims, authority, grants).map(drop)
    }

    pub(crate) async fn coordinate(&self, outcome: super::TransactionOutcome) -> TCResult<()> {
        let Some(coordinator) = self.select_coordinator(outcome)? else {
            return Ok(());
        };

        self.decide_local(&coordinator.into(), outcome).await
    }

    fn select_coordinator(
        &self,
        outcome: super::TransactionOutcome,
    ) -> TCResult<Option<pathlink::PathBuf>> {
        let mut claims = self.protocol_claims.lock();
        let Some(authority) = claims.as_ref().filter(|claims| self.owns_claims(claims)) else {
            return Ok(None);
        };

        if authority
            .decision
            .is_some_and(|selected| selected != outcome)
        {
            return Err(TCError::conflict("inconsistent transaction decision"));
        }

        let Some(coordinator) = authority.coordinator.clone() else {
            return Ok(None);
        };

        if authority.decision.is_some() {
            return Ok(None);
        }

        self.extend_claims(
            &mut claims,
            self.server.protocol_authority(),
            crate::auth::wire_claim(Claim::new(
                crate::uri::transaction_path(self.id).into(),
                if outcome.commits() {
                    umask::USER_WRITE
                } else {
                    umask::USER_READ | umask::USER_WRITE
                },
            )),
        )?;

        Ok(Some(coordinator))
    }

    pub(crate) fn read_only(mut self) -> Self {
        self.read_only = true;
        self
    }

    pub(crate) fn is_unclaimed_read(&self) -> bool {
        self.read_only
            && self.origin == Origin::Request
            && self.scope.is_none()
            && self.protocol_claims.lock().is_none()
    }

    pub(crate) fn check_write(&self) -> tc_error::TCResult<()> {
        self.check_active()?;
        self.require_writable()
    }

    fn require_writable(&self) -> TCResult<()> {
        if self.read_only {
            Err(TCError::unauthorized(
                "GET execution cannot mutate resources",
            ))
        } else {
            Ok(())
        }
    }

    // The exact cluster holds the call token only for the duration of dispatch.
    pub(crate) fn enter_resource(
        &self,
        participant: Arc<Participation>,
    ) -> TCResult<(Self, TaskTrackerToken)> {
        let call = participant.admit()?;
        let mut txn = self.clone();
        txn.participant = Some(participant);
        Ok((txn, call))
    }

    pub(crate) fn register_peer_identity(
        &self,
        replica: &crate::replication::Replica,
    ) -> tc_error::TCResult<()> {
        self.kernel.register_peer_identity(replica)
    }

    fn participation(&self) -> TCResult<&Participation> {
        self.participant
            .as_deref()
            .ok_or_else(|| TCError::conflict("no active resource owner"))
    }

    pub(crate) fn hold_membership(&self) -> TCResult<Membership<'_>> {
        self.participation()?.write()
    }

    pub(crate) fn edit_membership(&self) -> TCResult<Membership<'_>> {
        self.participation()?.try_edit()
    }

    pub(crate) async fn reserve_descendants<F: Future<Output = TCResult<()>>>(
        &self,
        reserve: impl FnOnce() -> F,
    ) -> TCResult<()> {
        self.participation()?.reserve_descendants(reserve).await
    }

    pub(crate) async fn invoke_local<'a>(
        &self,
        callee: &'a Self,
        handler: Box<dyn tc_ir::Handler<'a, crate::State> + 'a>,
        method: Method,
        body: Option<crate::State>,
    ) -> TCResult<crate::State> {
        // A recursive call on the same resource already shares its decision.
        if method != Method::Get
            && self.scope.is_some()
            && !std::ptr::eq(self.participation()?, callee.participation()?)
        {
            self.record_dependency(callee.application_scope()?.identity())?;
        }

        crate::kernel::invoke_handler(handler, callee, method, body).await
    }

    fn record_dependency(&self, target: &Link) -> TCResult<()> {
        self.participation()?
            .enlist(target, self.execution_limits().max_graph_edges)
    }

    // A dependent call owns a branch, not the caller's mutable signing history.
    pub(crate) fn branch(&self) -> Self {
        let mut txn = self.clone();
        let claims = self.protocol_claims.lock().clone();
        txn.protocol_claims = Arc::new(parking_lot::Mutex::new(claims));

        if txn.origin == Origin::Request {
            txn.origin = Origin::Participant;
        }

        txn
    }

    pub(crate) fn decision_branch(
        &self,
        path: &pathlink::PathBuf,
        outcome: super::TransactionOutcome,
    ) -> tc_error::TCResult<Self> {
        let branch = self.branch();
        {
            let claims = branch.protocol_claims.lock();
            let claims = claims
                .as_ref()
                .ok_or_else(|| TCError::unauthorized("missing decision authority"))?;

            if claims.decision != Some(outcome) {
                return Err(TCError::conflict("inconsistent transaction decision"));
            }

            if claims.ancestry_len() >= self.execution_limits().max_execution_depth {
                return Err(execution_unavailable(
                    "transaction decision ancestry limit exceeded",
                ));
            }
        }

        branch.grant(
            path.clone().into(),
            if outcome.commits() {
                umask::USER_WRITE
            } else {
                umask::USER_READ
            },
        )
    }

    pub(crate) async fn decide_local(
        &self,
        target: &Link,
        outcome: super::TransactionOutcome,
    ) -> tc_error::TCResult<()> {
        self.check_request()?;
        // A local dependency decision can recursively reach another resource.
        Box::pin(self.kernel.decide(self, target, outcome))
            .await
            .map_err(|error| self.storage_error(error))
    }

    pub(crate) async fn apply_local<T: Transact + 'static>(
        &self,
        resource: Arc<T>,
        outcome: super::TransactionOutcome,
    ) -> TCResult<()> {
        self.deadline.check()?;
        self.check_request()?;

        let deadline = if outcome.commits() {
            self.expiry_deadline()
        } else {
            self.deadline
        };

        let txn = self.clone();
        let mut work = Box::pin(async move {
            let mut application = LocalDecision {
                txn: &txn,
                armed: true,
            };

            let result = if outcome.commits() {
                deadline.run(resource.commit(txn.id)).await
            } else {
                deadline.run(resource.rollback(&txn.id)).await
            };

            // A ready final poll can outlast the timer without yielding to it.
            if let Err(error) = result.and_then(|()| deadline.check()) {
                txn.fatal_recovery(format!(
                    "local transaction application failed: {error}; causes: {:?}",
                    error.causes()
                ));
            }

            application.armed = false;
        });

        // The first poll starts application before delivery can be cancelled.
        // If storage yields, the request worker owns completion through drain.
        if futures::poll!(&mut work).is_pending() {
            self.activity
                .applications
                .get_or_init(TaskTracker::new)
                .spawn(work)
                .await
                .unwrap_or_else(|error| self.fatal_recovery(error));
        }

        Ok(())
    }

    pub(crate) async fn drain_applications(&self) {
        if let Some(applications) = self.activity.applications.get() {
            applications.close();
            applications.wait().await;
        }
    }

    // Cleanup retains the original transaction and authority, but has its own
    // bounded time to deliver rollback after the execution deadline expires.
    pub(crate) fn for_cleanup(&self, deadline: crate::Deadline) -> Self {
        let mut txn = self.clone();
        txn.deadline = crate::Deadline::at(deadline.instant().min(self.cutoff));
        txn
    }

    #[cfg(any(feature = "http-client", feature = "wasm"))]
    pub(crate) fn request_body_limit(&self) -> usize {
        self.server.resources().limits().ingress.request_body_bytes
    }

    #[cfg(feature = "http-client")]
    pub(crate) fn application_body_limit(&self) -> usize {
        self.server
            .resources()
            .limits()
            .ingress
            .application_body_bytes
    }

    pub(crate) fn execution_limits(&self) -> &crate::ExecutionLimits {
        &self.server.resources().limits().execution
    }

    pub(crate) async fn admit_graph_op(
        &self,
    ) -> tc_error::TCResult<tokio::sync::OwnedSemaphorePermit> {
        self.server.resources().admit_graph_op(self.deadline).await
    }

    pub(crate) async fn admit_outbound(
        &self,
    ) -> tc_error::TCResult<tokio::sync::OwnedSemaphorePermit> {
        self.server
            .resources()
            .admit_outbound(self.deadline, self.is_locked())
            .await
    }

    #[cfg(feature = "http-client")]
    pub(crate) async fn send_http(
        &self,
        request: hyper::Request<Option<crate::http_client::WireUpload>>,
        bound: usize,
    ) -> TCResult<hyper::Response<hyper::Body>> {
        use futures::TryStreamExt;

        let request = request.map(|source| {
            source.map(|(body, length)| (body.map_err(TCError::bad_gateway), length))
        });

        self.server
            .resources()
            .http_client()
            .request(request, self.deadline, bound, std::convert::identity)
            .await
    }

    pub(crate) fn deadline(&self) -> crate::Deadline {
        self.deadline
    }

    pub(crate) fn graph_admitted(&self) -> bool {
        self.graph_admitted
    }

    pub(crate) fn with_graph_admission(&self) -> Self {
        let mut txn = self.clone();
        txn.graph_admitted = true;
        txn
    }

    async fn enter_execution(&self) -> tc_error::TCResult<Self> {
        self.check_scope(self.deadline)?;
        let limits = &self.server.resources().limits().execution;
        if self.execution_depth >= limits.max_execution_depth {
            return Err(execution_unavailable(format!(
                "operation nesting exceeds the {}-level limit",
                limits.max_execution_depth
            )));
        }
        self.execution_budget
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
                remaining.checked_sub(1)
            })
            .map_err(|_| execution_unavailable("operation invocation budget exhausted"))?;
        tokio::task::yield_now().await;
        self.deadline.check()?;
        let mut txn = self.clone();
        txn.execution_depth += 1;
        Ok(txn)
    }

    fn application_scope(&self) -> TCResult<&super::DependencyScope> {
        self.scope.as_deref().ok_or_else(|| {
            TCError::unauthorized("application dependency call has no execution scope")
        })
    }

    pub(crate) fn for_application(
        mut self,
        scope: Arc<crate::txn::DependencyScope>,
        method: Method,
    ) -> Self {
        // Class resolution and nested execution must preserve this restriction.
        if self.write_scope.is_none() && scope.restricts_writes(method) {
            self.write_scope = Some(Arc::clone(&scope));
        }

        self.scope = Some(scope);
        self
    }

    pub fn id(&self) -> TxnId {
        self.id
    }

    /// Forwarded work is authorized only by a verified claim for this exact resource.
    pub(crate) fn may_mutate(&self, identity: &Link, resource: &pathlink::PathBuf) -> bool {
        let Some(auth) = self.auth_context() else {
            return false;
        };

        if auth
            .claims
            .iter()
            .any(|claim| claim.claim.allows(identity, umask::USER_WRITE))
        {
            return true;
        }

        self.origin != Origin::Request
            && self.protocol_claims.lock().as_ref().is_some_and(|claims| {
                let Some(leader) = claims.leader(resource) else {
                    return false;
                };

                auth.claims.iter().any(|claim| {
                    claim.claim.mask == umask::USER_EXEC
                        && claim.claim.link.path() == resource
                        && leader.0 == claim.host
                        && leader.1 == claim.actor_id
                })
            })
    }

    pub(crate) fn auth_context(&self) -> Option<&AuthContext> {
        self.auth_context.as_deref()
    }

    // Release the claim lock before delivering the signed token.
    pub(crate) async fn with_bearer<T>(
        &self,
        send: impl AsyncFnOnce(&str) -> TCResult<T>,
    ) -> TCResult<T> {
        let token = self
            .token()
            .ok_or_else(|| TCError::unauthorized("missing transaction authority"))?;

        send(token.jwt()).await
    }

    fn token(&self) -> Option<Arc<SignedToken>> {
        self.protocol_claims
            .lock()
            .as_ref()
            .map(|claims| Arc::clone(claims.token()))
    }

    #[cfg(feature = "http-client")]
    pub(crate) fn authorization_header(&self) -> Option<String> {
        self.token().map(|token| format!("Bearer {}", token.jwt()))
    }

    pub(crate) fn grant_claim(mut self, claim: Claim) -> TCResult<Self> {
        let authority = self.server.protocol_authority();
        let permission = Claim::new(claim.link.path().clone().into(), claim.mask);
        let mut grants = crate::auth::wire_claim(claim);
        {
            let mut claims = self.protocol_claims.lock();
            if (self.read_only || permission.mask == umask::USER_READ)
                && !claims.as_ref().is_some_and(|claims| claims.read_only)
            {
                grants.insert(
                    crate::uri::transaction_path(self.id),
                    umask::USER_READ.into(),
                );
            }

            self.read_only |= self.extend_claims(&mut claims, authority, grants)?;
        }

        let auth = self
            .auth_context
            .take()
            .map(Arc::unwrap_or_clone)
            .unwrap_or_else(|| AuthContext::new(authority.actor_id().to_string()));

        self.auth_context = Some(Arc::new(auth.with_claim(
            authority.host().to_string(),
            authority.actor_id().to_string(),
            permission,
        )));

        Ok(self)
    }

    #[cfg(any(feature = "http-client", test))]
    pub(crate) fn with_auth_context(&self, auth_context: AuthContext) -> Self {
        let mut txn = self.clone();
        txn.auth_context = Some(Arc::new(auth_context));
        txn
    }

    fn grant(mut self, resource: Link, mode: Mode) -> tc_error::TCResult<Self> {
        self.read_only |= self.extend_claims(
            &mut self.protocol_claims.lock(),
            self.server.protocol_authority(),
            crate::auth::wire_claim(Claim::new(resource, mode)),
        )?;

        Ok(self)
    }

    fn extend_claims(
        &self,
        claims: &mut Option<Arc<Authority>>,
        authority: &crate::ProtocolAuthority,
        grants: crate::auth::WireClaims,
    ) -> TCResult<bool> {
        let next = if let Some(previous) = claims {
            previous.extend(self.id, authority, grants)?
        } else {
            let signed = authority.sign_until(self.server.bearer_expiry(self.id), grants)?;
            Authority::verified(self.id, Arc::new(signed))?
        };

        let read_only = next.read_only;
        *claims = Some(Arc::new(next));
        Ok(read_only)
    }
}

impl tc_collection::StorageContext for TxnHandle {
    type File = crate::storage::ApplicationBlock;

    fn storage_error(&self, error: tc_error::TCError) -> tc_error::TCError {
        TxnHandle::storage_error(self, error)
    }

    async fn create_dir(&self) -> TCResult<freqfs::DirLock<Self::File>> {
        self.check_scope(self.deadline)?;
        let dir = self
            .deadline
            .run(self.server.workspace().create_dir(self.id))
            .await
            .map_err(|error| self.storage_error(error));

        self.check_scope(self.deadline)?;
        dir
    }
}

impl Transaction for TxnHandle {
    fn id(&self) -> TxnId {
        self.id()
    }
}

impl tc_state::OpExecutor for TxnHandle {
    async fn execute_op(
        &self,
        definition: tc_ir::OpDef,
        args: crate::State,
        subject: Option<Arc<crate::State>>,
    ) -> tc_error::TCResult<crate::State> {
        let entered = self.enter_execution().await?;
        let txn = match &definition {
            tc_ir::OpDef::Get(_) => entered.read_only(),
            tc_ir::OpDef::Put(_) | tc_ir::OpDef::Delete(_) => {
                entered.check_write()?;
                entered
            }
            tc_ir::OpDef::Post(_) => entered,
        };

        if let Some(execution) = &txn.execution {
            let sender = execution.upgrade().ok_or_else(execution_cancelled)?;
            let (response, result) = oneshot::channel();
            sender
                .send(Invocation {
                    txn,
                    definition,
                    args,
                    subject,
                    response,
                })
                .await
                .map_err(|_| execution_cancelled())?;

            drop(sender);
            result.await.map_err(|_| execution_cancelled())?
        } else {
            drive_execution(txn, definition, args, subject).await
        }
    }
}

// The process owns suspended native invocations. Descendants retain only a weak
// queue handle, so cancellation cannot leave a driver/transaction ownership cycle.
struct Invocation {
    txn: TxnHandle,
    definition: tc_ir::OpDef,
    args: crate::State,
    subject: Option<Arc<crate::State>>,
    response: oneshot::Sender<tc_error::TCResult<crate::State>>,
}

fn execution_cancelled() -> TCError {
    TCError::new(
        tc_error::ErrorKind::Unavailable,
        "native execution process cancelled",
    )
}

async fn run_invocation(request: Invocation) -> Option<tc_error::TCResult<crate::State>> {
    let Invocation {
        txn,
        definition,
        args,
        subject,
        mut response,
    } = request;

    tokio::select! {
        biased;
        _ = response.closed() => {},
        result = async {
            // Queueing retains the caller's absolute deadline.
            if txn.deadline.is_expired() { return Err(txn.deadline.exceeded()); }
            crate::op_executor::execute(&txn, definition, args, subject).await
        } => { let _ = response.send(result); }
    }

    None
}

async fn drive_execution(
    mut txn: TxnHandle,
    definition: tc_ir::OpDef,
    args: crate::State,
    subject: Option<Arc<crate::State>>,
) -> tc_error::TCResult<crate::State> {
    let capacity = txn.execution_limits().parallel_graph_ops;
    let (sender, mut requests) = mpsc::channel::<Invocation>(capacity);
    txn.execution = Some(sender.downgrade());
    // This owner keeps the queue alive while every invocation is suspended.
    let _sender = sender;
    let mut active = FuturesUnordered::new();
    active.push(
        async move { Some(crate::op_executor::execute(&txn, definition, args, subject).await) }
            .boxed(),
    );

    loop {
        tokio::select! {
            Some(request) = requests.recv() => {
                if request.response.is_closed() { continue; }
                active.push(run_invocation(request).boxed());
            }
            Some(result) = active.next() => {
                if let Some(result) = result { return result; }
            }
        }
    }
}

impl fmt::Debug for TxnHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TxnHandle").field("id", &self.id).finish()
    }
}

#[cfg(test)]
#[path = "../../tests/support/execution_driver.rs"]
mod execution_driver_tests;
