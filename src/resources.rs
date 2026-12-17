use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use tc_error::{Pressure, PressureReason, TCError, TCResult};
use tc_ir::{Id, Map, Scalar};
use tc_value::Value;
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::Instant,
};

const MIB: usize = 1024 * 1024;
const GIB: u64 = 1024 * 1024 * 1024;

/// Finite host capacity configured once at bootstrap.
#[derive(Clone, Debug)]
pub struct HostLimits {
    pub transaction_ttl: Duration,
    pub ingress: IngressLimits,
    pub execution: ExecutionLimits,
    pub storage: StorageLimits,
}

#[derive(Clone, Debug)]
pub struct IngressLimits {
    pub request_body_bytes: usize,
    pub application_body_bytes: usize,
    pub in_flight_requests: usize,
    pub active_connections: usize,
    pub application_in_flight_bytes: usize,
}

#[derive(Clone, Debug)]
pub struct ExecutionLimits {
    pub request_deadline: Duration,
    pub parallel_graph_ops: usize,
    pub outbound_requests: usize,
    pub max_graph_nodes: usize,
    pub max_graph_edges: usize,
    pub max_execution_depth: usize,
    pub max_op_invocations: usize,
    pub wasm_fuel_per_call: u64,
    pub wasm_memory_bytes: usize,
    pub wasm_result_bytes: usize,
    pub wasm_compilations: usize,
}

#[derive(Clone, Debug)]
pub struct StorageLimits {
    pub collection_cache_bytes: usize,
    pub library_cache_bytes: usize,
    pub collection_file_handles: usize,
    pub library_file_handles: usize,
    pub minimum_free_disk_bytes: u64,
    pub cache_wait: Duration,
}

impl Default for HostLimits {
    fn default() -> Self {
        let cpus = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1);

        Self {
            transaction_ttl: Duration::from_secs(3),
            ingress: IngressLimits {
                request_body_bytes: MIB,
                application_body_bytes: 64 * MIB,
                in_flight_requests: 8.max(4 * cpus),
                active_connections: 1024,
                application_in_flight_bytes: 256 * MIB,
            },
            execution: ExecutionLimits {
                request_deadline: Duration::from_secs(3),
                parallel_graph_ops: cpus,
                outbound_requests: 4.max(2 * cpus),
                max_graph_nodes: 4_096,
                max_graph_edges: 16_384,
                max_execution_depth: 64,
                max_op_invocations: 10_000,
                wasm_fuel_per_call: 10_000_000,
                wasm_memory_bytes: 64 * MIB,
                wasm_result_bytes: MIB,
                wasm_compilations: 1.max(cpus / 2),
            },
            storage: StorageLimits {
                collection_cache_bytes: 64 * MIB,
                library_cache_bytes: 64 * MIB,
                collection_file_handles: 1024,
                library_file_handles: 1024,
                minimum_free_disk_bytes: GIB,
                cache_wait: Duration::from_secs(3),
            },
        }
    }
}

/// The one absolute deadline inherited by all work in a request.
#[derive(Clone, Copy, Debug)]
pub struct Deadline(Instant);

impl Deadline {
    /// Construct a deadline from an absolute monotonic clock instant.
    pub fn at(instant: Instant) -> Self {
        Self(instant)
    }

    /// Construct a native deadline. `duration` must fit the monotonic clock;
    /// host configuration validates this before admitting requests.
    pub fn after(duration: Duration) -> Self {
        Self(Instant::now() + duration)
    }

    pub fn instant(self) -> Instant {
        self.0
    }

    pub fn is_expired(self) -> bool {
        Instant::now() >= self.0
    }

    /// Reject synchronous work which has already exhausted its deadline.
    pub fn check(self) -> TCResult<()> {
        if self.is_expired() {
            Err(self.exceeded())
        } else {
            Ok(())
        }
    }

    pub fn remaining(self) -> Duration {
        self.0.saturating_duration_since(Instant::now())
    }

    pub async fn wait<F: Future>(self, future: F) -> TCResult<F::Output> {
        tokio::time::timeout_at(self.0, future)
            .await
            .map_err(|_| self.exceeded())
    }

    pub async fn run<F, T>(self, future: F) -> TCResult<T>
    where
        F: Future<Output = TCResult<T>>,
    {
        self.wait(future).await?
    }

    pub fn exceeded(self) -> TCError {
        TCError::resource_unavailable(
            "request deadline exceeded",
            Pressure::new("/host/resource/request", PressureReason::Saturated)
                .with_retry_after_ms(1000),
        )
    }
}

#[derive(Clone)]
pub struct HostResources {
    inner: Arc<HostResourcesInner>,
}

struct HostResourcesInner {
    #[cfg(feature = "http-client")]
    http: crate::http_client::HttpClient,
    limits: HostLimits,
    requests: Capacity,
    decision_ingress: Capacity,
    connections: Capacity,
    graph: Capacity,
    outbound: Capacity,
    decision_outbound: Capacity,
    application_in_flight: Arc<Semaphore>,
}

impl HostResources {
    pub(crate) fn application_capacity(&self) -> usize {
        self.inner
            .limits
            .ingress
            .application_in_flight_bytes
            .min(u32::MAX as usize)
    }

    pub fn new(limits: HostLimits) -> TCResult<Self> {
        validate_execution_limits(&limits.execution)?;
        for (name, capacity) in [
            ("in-flight requests", limits.ingress.in_flight_requests),
            ("active connections", limits.ingress.active_connections),
            (
                "application admission bytes",
                limits.ingress.application_in_flight_bytes,
            ),
            (
                "parallel graph operations",
                limits.execution.parallel_graph_ops,
            ),
            ("outbound requests", limits.execution.outbound_requests),
            ("WASM compilations", limits.execution.wasm_compilations),
        ] {
            if capacity == 0 || capacity > Semaphore::MAX_PERMITS {
                return Err(TCError::bad_request(format!(
                    "{name} exceeds supported capacity"
                )));
            }
        }

        let requests = Capacity::new("/host/resource/request", limits.ingress.in_flight_requests);
        let connections = Capacity::new(
            "/host/resource/connection",
            limits.ingress.active_connections,
        );
        let graph = Capacity::new("/host/resource/graph", limits.execution.parallel_graph_ops);
        let outbound = Capacity::new("/host/resource/rpc", limits.execution.outbound_requests);
        let application_in_flight =
            Arc::new(Semaphore::new(limits.ingress.application_in_flight_bytes));

        Ok(Self {
            inner: Arc::new(HostResourcesInner {
                #[cfg(feature = "http-client")]
                http: crate::http_client::HttpClient::new()?,
                limits,
                requests,
                decision_ingress: Capacity::new("/host/resource/decision", 1),
                connections,
                graph,
                outbound,
                decision_outbound: Capacity::new("/host/resource/decision/rpc", 1),
                application_in_flight,
            }),
        })
    }

    pub(crate) fn limits(&self) -> &HostLimits {
        &self.inner.limits
    }

    pub(crate) fn deadline(&self) -> Deadline {
        Deadline::after(self.inner.limits.execution.request_deadline)
    }

    pub(crate) async fn admit_request(&self, deadline: Deadline) -> TCResult<OwnedSemaphorePermit> {
        self.inner.requests.acquire(deadline).await
    }

    pub(crate) fn try_admit_request(
        &self,
        deadline: Deadline,
    ) -> TCResult<Option<OwnedSemaphorePermit>> {
        self.inner.requests.try_acquire(Some(deadline))
    }

    pub(crate) async fn admit_decision_request(
        &self,
        deadline: Deadline,
    ) -> TCResult<(OwnedSemaphorePermit, bool)> {
        self.inner
            .requests
            .acquire_with(&self.inner.decision_ingress, deadline)
            .await
    }

    #[cfg(feature = "http-server")]
    pub(crate) async fn admit_connection(&self) -> TCResult<OwnedSemaphorePermit> {
        self.inner.connections.acquire(None).await
    }

    pub(crate) async fn admit_graph_op(
        &self,
        deadline: Deadline,
    ) -> TCResult<OwnedSemaphorePermit> {
        self.inner.graph.acquire(deadline).await
    }

    pub(crate) async fn admit_outbound(
        &self,
        deadline: Deadline,
        locked: bool,
    ) -> TCResult<OwnedSemaphorePermit> {
        if locked {
            let (permit, _) = self
                .inner
                .outbound
                .acquire_with(&self.inner.decision_outbound, deadline)
                .await?;

            return Ok(permit);
        }

        self.inner.outbound.acquire(deadline).await
    }

    #[cfg(feature = "http-client")]
    pub(crate) fn http_client(&self) -> &crate::http_client::HttpClient {
        &self.inner.http
    }

    pub(crate) async fn admit_application_bytes(
        &self,
        bytes: usize,
        deadline: Deadline,
    ) -> TCResult<OwnedSemaphorePermit> {
        deadline.check()?;
        let bytes = u32::try_from(bytes)
            .map_err(|_| TCError::bad_request("application body exceeds admission range"))?;

        let permit = deadline
            .wait(Arc::clone(&self.inner.application_in_flight).acquire_many_owned(bytes))
            .await?
            .map_err(|_| {
                TCError::resource_unavailable(
                    "application admission is unavailable",
                    Pressure::new(
                        "/host/resource/application-in-flight",
                        PressureReason::Saturated,
                    ),
                )
            })?;

        deadline.check()?;
        Ok(permit)
    }

    pub(crate) fn metrics(&self) -> Scalar {
        Scalar::Tuple(
            [
                &self.inner.requests,
                &self.inner.connections,
                &self.inner.graph,
                &self.inner.outbound,
                &self.inner.decision_ingress,
                &self.inner.decision_outbound,
            ]
            .into_iter()
            .map(|capacity| capacity.metrics())
            .collect(),
        )
    }
}

fn validate_execution_limits(limits: &ExecutionLimits) -> TCResult<()> {
    if limits.request_deadline.is_zero() {
        return Err(TCError::bad_request("request deadline must be nonzero"));
    }

    if Instant::now()
        .checked_add(limits.request_deadline)
        .is_none()
    {
        return Err(TCError::bad_request(
            "request deadline exceeds the monotonic clock",
        ));
    }

    let capacities = [
        ("graph nodes", limits.max_graph_nodes),
        ("graph edges", limits.max_graph_edges),
        ("execution depth", limits.max_execution_depth),
        ("operation invocations", limits.max_op_invocations),
        ("WASM memory bytes", limits.wasm_memory_bytes),
        ("WASM result bytes", limits.wasm_result_bytes),
    ];

    if let Some((name, _)) = capacities.into_iter().find(|(_, value)| *value == 0) {
        return Err(TCError::bad_request(format!("{name} must be nonzero")));
    }
    if limits.wasm_fuel_per_call == 0 {
        return Err(TCError::bad_request("WASM fuel must be nonzero"));
    }
    if limits.wasm_result_bytes > limits.wasm_memory_bytes {
        return Err(TCError::bad_request(
            "WASM result limit cannot exceed its memory limit",
        ));
    }
    Ok(())
}

struct Capacity {
    resource: &'static str,
    limit: usize,
    semaphore: Arc<Semaphore>,
    wait_count: AtomicU64,
    wait_nanos: AtomicU64,
    rejection_count: AtomicU64,
}

impl Capacity {
    fn new(resource: &'static str, limit: usize) -> Self {
        Self {
            resource,
            limit,
            semaphore: Arc::new(Semaphore::new(limit)),
            wait_count: AtomicU64::new(0),
            wait_nanos: AtomicU64::new(0),
            rejection_count: AtomicU64::new(0),
        }
    }

    async fn acquire_with(
        &self,
        reserve: &Self,
        deadline: Deadline,
    ) -> TCResult<(OwnedSemaphorePermit, bool)> {
        tokio::select! {
            biased;
            permit = self.acquire(deadline) => permit.map(|permit| (permit, false)),
            permit = reserve.acquire(deadline) => permit.map(|permit| (permit, true)),
        }
    }

    async fn acquire(
        &self,
        deadline: impl Into<Option<Deadline>>,
    ) -> TCResult<OwnedSemaphorePermit> {
        let deadline = deadline.into();
        if let Some(permit) = self.try_acquire(deadline)? {
            return Ok(permit);
        }

        self.wait_count.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        let acquire = Arc::clone(&self.semaphore).acquire_owned();
        let result = match deadline {
            Some(deadline) => deadline.wait(acquire).await.ok(),
            None => Some(acquire.await),
        };

        let nanos = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        self.wait_nanos.fetch_add(nanos, Ordering::Relaxed);
        match result {
            Some(Ok(permit)) => self.check_admission(deadline).map(|()| permit),
            _ => Err(self.rejected()),
        }
    }

    fn try_acquire(&self, deadline: Option<Deadline>) -> TCResult<Option<OwnedSemaphorePermit>> {
        if let Some(deadline) = deadline {
            deadline.check()?;
        }

        match Arc::clone(&self.semaphore).try_acquire_owned() {
            Ok(permit) => self.check_admission(deadline).map(|()| Some(permit)),
            Err(tokio::sync::TryAcquireError::NoPermits) => Ok(None),
            Err(tokio::sync::TryAcquireError::Closed) => Err(self.rejected()),
        }
    }

    fn check_admission(&self, deadline: Option<Deadline>) -> TCResult<()> {
        // A ready permit can win the same poll as its timeout.
        if deadline.is_some_and(Deadline::is_expired) {
            return Err(self.rejected());
        }

        Ok(())
    }

    fn rejected(&self) -> TCError {
        self.rejection_count.fetch_add(1, Ordering::Relaxed);
        TCError::resource_unavailable(
            format!("{} is at capacity", self.resource),
            Pressure::new(self.resource, PressureReason::Saturated).with_retry_after_ms(1000),
        )
    }

    fn metrics(&self) -> Scalar {
        let entry = |name: &str, value: Scalar| -> (Id, Scalar) {
            (name.parse().expect("capacity field"), value)
        };

        Scalar::Map(Map::from_iter([
            entry("resource", Value::from(self.resource).into()),
            entry("limit", (self.limit as u64).into()),
            entry(
                "in_flight",
                ((self.limit - self.semaphore.available_permits()) as u64).into(),
            ),
            entry("wait_count", self.wait_count.load(Ordering::Relaxed).into()),
            entry(
                "wait_time_ms",
                (self.wait_nanos.load(Ordering::Relaxed) / 1_000_000).into(),
            ),
            entry(
                "rejection_count",
                self.rejection_count.load(Ordering::Relaxed).into(),
            ),
        ]))
    }
}

#[cfg(test)]
#[path = "../tests/support/resources.rs"]
mod tests;
