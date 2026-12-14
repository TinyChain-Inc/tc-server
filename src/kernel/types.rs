use futures::{FutureExt, Stream};
use get_size::GetSize;
use tc_collection::{Collection, CollectionType, TensorLiteral};
use tc_error::{TCError, TCResult};
use tc_ir::Method;

use crate::{State, Value};
use super::BoundResponse;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BodyContract {
    Installation(usize),
    Native(usize),
}

#[derive(Clone)]
pub(crate) enum KernelTarget {
    AuthContext,
    Host,
    State(Box<[pathlink::PathSegment]>),
    Application(pathlink::Link),
}

/// Owns an admitted, transaction-bound request until execution completes.
///
/// Entry admission and verification of supplied credentials precede application
/// body decoding. Routing still enforces resource-specific authorization.
/// Execution transfers admission to the terminal result. Owning mutations commit before
/// projection. Dropping an unexecuted request or a projected result selects no
/// decision; cancelling active execution leaves rollback to the host-owned task.
pub struct BoundRequest {
    kernel: super::Kernel,
    method: Method,
    target: KernelTarget,
    txn: crate::TxnHandle,
    admission: ResponsePermit,
}

/// Keeps request capacity and shutdown tracking alive during projection.
pub(crate) struct ResponsePermit {
    pub(super) deadline: crate::Deadline,
    _permit: crate::resources::CapacityPermit,
    _request: tokio_util::task::task_tracker::TaskTrackerToken,
}

impl ResponsePermit {
    pub(super) fn new(
        deadline: crate::Deadline,
        permit: crate::resources::CapacityPermit,
        request: tokio_util::task::task_tracker::TaskTrackerToken,
    ) -> Self {
        Self {
            deadline,
            _permit: permit,
            _request: request,
        }
    }
}

impl BoundRequest {
    pub(super) fn new(
        kernel: super::Kernel,
        method: Method,
        target: KernelTarget,
        txn: crate::TxnHandle,
        permit: crate::resources::CapacityPermit,
        request: tokio_util::task::task_tracker::TaskTrackerToken,
    ) -> Self {
        let admission = ResponsePermit::new(txn.deadline(), permit, request);
        Self {
            kernel,
            method,
            target,
            txn,
            admission,
        }
    }

    #[cfg(any(test, feature = "http-client", feature = "http-server"))]
    pub(crate) fn txn(&self) -> &crate::TxnHandle {
        &self.txn
    }

    pub fn deadline(&self) -> crate::Deadline {
        self.txn.deadline()
    }

    /// Construct a Tensor in this request's delegated collection workspace.
    pub async fn tensor_literal(&self, literal: TensorLiteral) -> TCResult<State> {
        let tensor = self.build_literal(literal.into_tensor(&self.txn)).await?;
        Ok(State::Collection(tensor.into()))
    }

    /// Construct a BTree or Table from its schema and a pull-driven row stream.
    pub async fn rows_literal(
        &self,
        class: CollectionType,
        schema: Value,
        rows: impl Stream<Item = TCResult<Value>> + Send,
    ) -> TCResult<State> {
        self.build_literal(Collection::from_rows(&self.txn, class, schema, rows))
            .await
            .map(State::Collection)
    }

    async fn build_literal<T>(&self, build: impl Future<Output = TCResult<T>>) -> TCResult<T> {
        let deadline = self.deadline();
        self.txn.check_active()?;
        deadline.check()?;
        let result = deadline.run(build).await;
        self.txn.check_active()?;
        deadline.check()?;
        result
    }

    fn application_body_limit(&self) -> Option<usize> {
        match &self.target {
            KernelTarget::Application(target)
                if self.method == Method::Put
                    && crate::uri::is_application_root(target)
                    && !self.txn.is_locked() =>
            {
                Some(if target.path()[0].as_str() == "lib" {
                    self.txn.application_body_limit()
                } else {
                    crate::class::MAX_CLASS_BYTES
                })
            }
            _ => None,
        }
    }

    /// Select the body contract and byte limit for an admitted request.
    pub fn body_contract(&self) -> BodyContract {
        match self.application_body_limit() {
            None => BodyContract::Native(self.txn.request_body_limit()),
            Some(limit) => BodyContract::Installation(limit),
        }
    }

    pub(crate) fn application_admission(&self) -> crate::resources::ApplicationAdmission {
        self.txn.application_admission()
    }

    /// Execute an application installation supplied as a native definition.
    pub async fn execute_definition(self, definition: crate::Definition) -> TCResult<()> {
        let crate::Definition(identity, form) = &definition;
        let bytes = identity.get_size().saturating_add(form.get_size());
        let _admitted = self.admit_native_application(bytes).await?;
        self.deadline().check()?;
        self.execute_bound(Some(definition.into()))
            .await
            .map(|_| ())
    }

    /// Admit the declared WASM size before polling the source.
    pub async fn execute_wasm(
        self,
        len: usize,
        source: impl Future<Output = TCResult<std::sync::Arc<[u8]>>> + Send,
    ) -> TCResult<()> {
        let _admitted = self.admit_native_application(len).await?;
        let bytes = self.deadline().run(source).await?;
        if bytes.len() != len {
            return Err(TCError::bad_request("WASM size changed after admission"));
        }

        let body = crate::wasm_installation(bytes)?;
        self.execute_bound(Some(body)).await.map(|_| ())
    }

    async fn admit_native_application(
        &self,
        bytes: usize,
    ) -> TCResult<tokio::sync::OwnedSemaphorePermit> {
        let limit = self
            .application_body_limit()
            .ok_or_else(|| TCError::bad_request("expected an application installation"))?;

        if bytes > limit {
            return Err(TCError::payload_too_large(
                "native request body exceeds its bound",
                tc_error::Pressure::new(
                    "/host/resource/request/body",
                    tc_error::PressureReason::QuotaExceeded,
                ),
            ));
        }

        self.deadline().check()?;
        self.application_admission().acquire(bytes).await
    }

    /// Execute once and complete the owning decision before returning a projection.
    pub async fn execute_bound(self, body: Option<State>) -> TCResult<Option<BoundResponse>> {
        self.txn.check_request()?;
        let deadline = self.deadline();
        let request = self;
        let application = request.application_body_limit().is_some();
        let kernel = request.kernel.clone();
        let (mut response, result) = tokio::sync::oneshot::channel();

        // The host retains admission through cleanup. Closing the receiver cancels
        // execution, but cannot cancel a decision which has already begun.
        tokio::spawn(async move {
            let work = async {
                let result = request.execute_owned(body, &mut response).await;
                let _ = response.send(result.map(|state| {
                    state
                        .filter(|_| !application)
                        .map(|state| request.into_response(state))
                }));
            };

            if std::panic::AssertUnwindSafe(work)
                .catch_unwind()
                .await
                .is_err()
            {
                kernel.fatal_recovery("request decision worker panicked");
            }
        });

        // The caller keeps its original deadline even while host cleanup continues.
        deadline
            .run(async {
                result
                    .await
                    .map_err(|_| tc_error::TCError::internal("request worker stopped"))?
            })
            .await
    }

    async fn execute_owned(
        &self,
        body: Option<State>,
        response: &mut tokio::sync::oneshot::Sender<TCResult<Option<BoundResponse>>>,
    ) -> tc_error::TCResult<Option<State>> {
        let locked = self.txn.is_locked();
        let ordinary_mutation =
            matches!(self.method, Method::Put | Method::Post | Method::Delete) && !locked;

        // Retain the measured native dispatch boxing boundary. Drop all local
        // execution work before rollback on errors or cancellation. Panics resume
        // into the fatal worker boundary in unwinding test harnesses.
        let result = {
            let execution = self.deadline().run(Box::pin(self.kernel.execute(
                self.target.clone(),
                self.txn.clone(),
                self.method,
                body,
            )));

            tokio::select! {
                biased;
                _ = response.closed(), if !locked => Err(tc_error::TCError::conflict("request execution cancelled")),
                result = execution => result,
            }
        };

        let result = result.map_err(|error| self.txn.storage_error(error));
        match result {
            Ok(state) if ordinary_mutation && !self.txn.is_locked() => {
                // Commit errors must never select rollback.
                self.deadline()
                    .run(Box::pin(self.kernel.coordinate(
                        &self.txn,
                        crate::txn::TransactionOutcome::Commit,
                        true,
                    )))
                    .await?;

                Ok(state)
            }
            Err(error) if ordinary_mutation && !self.txn.is_locked() => {
                let txn = self.txn.for_cleanup(self.kernel.deadline());
                if let Err(rollback) = txn
                    .deadline()
                    .run(Box::pin(self.kernel.coordinate(
                        &txn,
                        crate::txn::TransactionOutcome::Rollback,
                        true,
                    )))
                    .await
                {
                    self.kernel
                        .fatal_recovery(format!("rollback after {error} failed: {rollback}; execution causes: {:?}; rollback causes: {:?}", error.causes(), rollback.causes()));
                }

                Err(error)
            }
            result => result,
        }
    }

    pub(crate) fn into_response(self, state: State) -> BoundResponse {
        BoundResponse::new(state, self.txn, self.kernel, self.admission)
    }
}
