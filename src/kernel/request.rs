use std::sync::Arc;

use futures::FutureExt;
use tc_error::{TCError, TCResult};
use tc_ir::Method;

use super::{BoundResponse, Kernel, ResponsePermit};
use crate::{State, TransactionOutcome, TxnHandle};

pub(super) enum KernelTarget {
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
pub(crate) struct BoundRequest {
    kernel: super::Kernel,
    method: Method,
    target: KernelTarget,
    txn: crate::TxnHandle,
    admission: ResponsePermit,
}

pub(super) type Admission = Arc<(
    tokio::sync::OwnedSemaphorePermit,
    tokio_util::task::task_tracker::TaskTrackerToken,
)>;

impl BoundRequest {
    pub(super) fn new(
        kernel: super::Kernel,
        method: Method,
        target: KernelTarget,
        txn: crate::TxnHandle,
        admission: ResponsePermit,
    ) -> Self {
        Self {
            kernel,
            method,
            target,
            txn,
            admission,
        }
    }

    #[cfg(test)]
    pub(crate) fn txn(&self) -> &crate::TxnHandle {
        &self.txn
    }

    /// Prepare body presence and its exact length, then construct under byte
    /// admission. Both callbacks receive the installation namespace, if any.
    /// Preparation may inspect native framing and source metadata. It must
    /// leave installation payloads unread until construction.
    /// Adapter errors select no decision.
    pub(crate) async fn execute<I, E>(
        self,
        prepare: impl AsyncFnOnce(Option<pathlink::Label>) -> Result<Option<(I, Option<usize>)>, E>,
        build: impl AsyncFnOnce(
            I,
            &crate::TxnHandle,
            usize,
            Option<pathlink::Label>,
        ) -> Result<State, E>,
    ) -> TCResult<Result<Option<BoundResponse>, E>> {
        let deadline = self.txn.deadline();
        self.txn.check_request()?;
        deadline.check()?;
        let locked = self.txn.is_locked();
        let installation = match &self.target {
            KernelTarget::Application(target) if !locked => {
                crate::uri::installation_root(self.method, target)
            }
            _ => None,
        };

        let input = deadline.wait(prepare(installation)).await?;
        deadline.check()?;
        self.txn.check_request()?;
        let input = match input {
            Ok(input) => input,
            Err(error) => return Ok(Err(error)),
        };

        if locked {
            let outcome = TransactionOutcome::validate(self.method, input.is_some())?;
            let KernelTarget::Application(target) = self.target else {
                return Err(TCError::conflict(
                    "a transaction decision must target an exact transactional resource",
                ));
            };

            self.kernel
                .run_mutation(self.txn, self.admission, move |txn| async move {
                    txn.decide_local(&target, outcome).await
                })
                .await?;

            return Ok(Ok(None));
        }

        if input.is_none() && matches!(self.method, Method::Put | Method::Delete) {
            return Err(TCError::bad_request(
                "an ordinary PUT or DELETE request requires an explicit body",
            ));
        }

        let (body, application) = if let Some((input, exact)) = input {
            let (bytes, permit) = self
                .kernel
                .admit_body(installation, exact, deadline)
                .await?;

            self.txn.check_scope(deadline)?;

            let result = deadline
                .wait(build(input, &self.txn, bytes, installation))
                .await?;

            self.txn.check_scope(deadline)?;

            match result {
                Ok(state) => (Some(state), permit),
                Err(error) => return Ok(Err(error)),
            }
        } else {
            (None, None)
        };

        let method = self.method;
        if method == Method::Get {
            let read = self
                .kernel
                .execute(&self.target, self.txn.clone(), method, body);

            let state = deadline.run(Box::pin(read)).await;
            let state = state.map_err(|error| self.txn.storage_error(error))?;
            deadline.check()?;

            return Ok(Ok(Some(self.into_response(state))));
        }

        let kernel = self.kernel.clone();
        let (state, txn, (permit, _application)) = self
            .kernel
            .run_mutation(
                self.txn,
                (self.admission, application),
                move |txn| async move { kernel.execute(&self.target, txn, method, body).await },
            )
            .await?;

        Ok(Ok(installation
            .is_none()
            .then(|| BoundResponse::new(state, txn, permit))))
    }

    pub(crate) fn into_response(self, state: State) -> BoundResponse {
        BoundResponse::new(state, self.txn, self.admission)
    }
}

impl Kernel {
    /// Execute a native request and release request admission at handoff.
    ///
    /// Both input callbacks run within the producing transaction's deadline.
    /// Prepare determines presence and length before build consumes the input.
    pub async fn request<I, E>(
        &self,
        deadline: crate::Deadline,
        method: Method,
        path: &str,
        bearer: Option<String>,
        prepare: impl AsyncFnOnce(Option<pathlink::Label>) -> Result<Option<(I, Option<usize>)>, E>,
        build: impl AsyncFnOnce(I, &TxnHandle, usize, Option<pathlink::Label>) -> Result<State, E>,
    ) -> TCResult<Result<Option<super::NativeResponse>, E>> {
        self.begin_request_at(deadline, method, path, bearer)
            .await?
            .execute(prepare, build)
            .await
            .map(|response| response.map(|result| result.map(BoundResponse::into_native)))
    }

    /// Retain admission through the decision even when the caller stops waiting.
    pub(crate) async fn run_mutation<T: Send + 'static, A: Send + 'static, F>(
        &self,
        txn: TxnHandle,
        admission: A,
        execute: impl FnOnce(TxnHandle) -> F,
    ) -> TCResult<(T, TxnHandle, A)>
    where
        F: Future<Output = TCResult<T>> + Send + 'static,
    {
        let deadline = txn.deadline();
        let kernel = self.clone();
        let execution = Box::pin(execute(txn.clone()));
        let (mut response, result) = tokio::sync::oneshot::channel();

        tokio::spawn(async move {
            let work = async {
                // Drop execution and all its call tokens before sealing the coordinator.
                // Disconnects cancel ordinary work, never a signed decision.
                let locked = txn.is_locked();
                let result = tokio::select! {
                    biased;
                    _ = response.closed(), if !locked => Err(TCError::conflict("request execution cancelled")),
                    result = deadline.run(execution) => result,
                }.map_err(|error| txn.storage_error(error));

                let result = if locked || txn.is_locked() {
                    result
                } else {
                    kernel.complete(&txn, result).await
                };

                match result {
                    Ok(value) => {
                        let _ = response.send(Ok((value, txn, admission)));
                    }
                    Err(error) => {
                        // Fail fast while retaining admission and shutdown ownership
                        // until all local applications started by this request finish.
                        let _ = response.send(Err(error));
                        txn.drain_applications().await;
                    }
                }
            };

            if std::panic::AssertUnwindSafe(work)
                .catch_unwind()
                .await
                .is_err()
            {
                kernel.fatal_recovery("request decision worker panicked");
            }
        });

        let completed = deadline
            .wait(result)
            .await?
            .map_err(|_| TCError::internal("request worker stopped"))??;

        deadline.check()?;
        Ok(completed)
    }

    async fn complete<T>(&self, txn: &TxnHandle, result: TCResult<T>) -> TCResult<T> {
        // An immediately ready poll can finish past timeout_at's deadline.
        // Check once before signing. A selected decision is irrevocable.
        match result.and_then(|value| txn.deadline().check().map(|()| value)) {
            Ok(value) => {
                // Commit failure cannot select a second outcome.
                txn.deadline()
                    .run(Box::pin(txn.coordinate(TransactionOutcome::Commit)))
                    .await?;

                Ok(value)
            }
            Err(error) => {
                let cleanup = txn.for_cleanup(self.deadline());
                if let Err(rollback) = cleanup
                    .deadline()
                    .run(Box::pin(cleanup.coordinate(TransactionOutcome::Rollback)))
                    .await
                {
                    self.fatal_recovery(format!("rollback after {error} failed: {rollback}; execution causes: {:?}; rollback causes: {:?}", error.causes(), rollback.causes()));
                }

                Err(error)
            }
        }
    }
}
