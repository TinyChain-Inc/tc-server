use std::{
    cell::Cell,
    future::{Future, poll_fn},
    pin::Pin,
    sync::{Arc, Mutex, OnceLock},
    task::{Context, Poll, Waker},
};

use futures::{
    Stream, StreamExt,
    stream::{self, BoxStream},
};
use tc_error::{TCError, TCResult};
use tc_ir::TxnId;
use tc_state::{StateNode, StateView};
use tokio::sync::{Semaphore, SemaphorePermit};

use super::{drain::Drain, request::Admission};
use crate::{
    Deadline, State, TxnHandle,
    txn::{
        TxnServer,
        server::{Expire, ResultRegistration},
    },
};

/// A terminal result that still holds admission for response encoding.
pub(crate) struct BoundResponse {
    state: State,
    txn: TxnHandle,
    permit: ResponsePermit,
}

/// A native result that acquires admission only while it is being read.
pub struct NativeResponse {
    slot: Arc<ResultSlot>,
}

/// A State node whose retained handle stays in the originating response scope.
pub type ResponseNode<'a> = StateNode<'a, TxnHandle, NativeResponse>;

struct Payload {
    state: State,
    txn: Arc<TxnHandle>,
}

struct ResultSlot {
    payload: Mutex<Option<Arc<Payload>>>,
    scope: Arc<Scope>,
    registration: OnceLock<ResultRegistration>,
}

impl ResultSlot {
    fn server(&self) -> Option<TxnServer> {
        self.registration.get()?.server()
    }

    fn payload(&self) -> TCResult<Arc<Payload>> {
        self.scope.deadline()?;
        let payload = self.payload.lock().expect("result lock poisoned").clone();
        payload.ok_or_else(|| {
            self.scope
                .deadline()
                .map_or_else(std::convert::identity, |deadline| deadline.revoked())
        })
    }

    async fn acquire(
        &self,
    ) -> TCResult<(Option<SemaphorePermit<'_>>, ResponsePermit, Arc<Payload>)> {
        let (first, deadline) = self.scope.begin().await?;
        let admitted = async {
            let server = self.server().ok_or_else(|| deadline.revoked())?;
            let until = deadline.deadline;
            let (server, capacity) = match server.resources().try_admit_request(until)? {
                Some(capacity) => (server, capacity),
                None => {
                    revocable_future(server.clone(), None, deadline.clone(), None, async move {
                        let capacity = server.resources().admit_request(until).await?;
                        Ok((server, capacity))
                    })
                    .await?
                }
            };

            deadline.check()?;
            let payload = self.payload()?;
            let admission = Arc::new((capacity, deadline.drain.admit()?));
            let permit = ResponsePermit::new(&server, Some(payload.txn.id()), deadline, admission);
            Ok((permit, payload))
        }
        .await;

        let (permit, payload) =
            admitted.or_else(|error| self.scope.finish(first.as_ref(), Err(error)))?;

        Ok((first, permit, payload))
    }
}

impl Expire for ResultSlot {
    fn next_deadline(&self) -> Option<tokio::time::Instant> {
        self.scope.next_deadline()
    }

    fn expire(&self) {
        if self.scope.outcome.get().is_some() || self.scope.initial.drain.is_stopping() {
            self.scope.first.close();
        }

        let payload = self.payload.lock().expect("result lock poisoned").take();
        drop(payload);
    }
}

// Lend the source to one poll at a time. Revocation can take a parked source
// or prevent its return. The registry can release it even if polling stops.
struct Cursor<S> {
    parked: Mutex<Option<(Option<S>, Option<Waker>)>>,
    scope: Option<Arc<Scope>>,
}

impl<S: Send> Expire for Cursor<S> {
    fn next_deadline(&self) -> Option<tokio::time::Instant> {
        self.scope.as_ref()?.next_deadline()
    }

    fn expire(&self) {
        let parked = self.parked.lock().expect("cursor lock poisoned").take();
        if let Some((_, Some(waker))) = parked {
            waker.wake();
        }
    }
}

struct Scope {
    initial: ResponseDeadline,
    expiry: Deadline,
    first: Semaphore,
    outcome: OnceLock<TCResult<()>>,
}

/// The lifetime of an opened native cursor, including foreign conversion.
#[derive(Clone)]
pub struct ResponseDeadline {
    drain: Arc<Drain>,
    deadline: Deadline,
    transaction_expiry: bool,
}

impl ResponseDeadline {
    pub(super) fn new(drain: Arc<Drain>, deadline: Deadline, expiry: Option<Deadline>) -> Self {
        let expiry = expiry.filter(|expiry| expiry.instant() <= deadline.instant());
        Self {
            drain,
            deadline: expiry.unwrap_or(deadline),
            transaction_expiry: expiry.is_some(),
        }
    }

    pub fn instant(&self) -> tokio::time::Instant {
        self.deadline.instant()
    }

    fn error(&self) -> TCError {
        if self.transaction_expiry {
            TCError::conflict("transaction has expired")
        } else {
            self.deadline.exceeded()
        }
    }

    pub fn check(&self) -> TCResult<()> {
        self.drain.check_running()?;
        if self.deadline.is_expired() {
            Err(self.error())
        } else {
            Ok(())
        }
    }

    fn revoked(&self) -> TCError {
        self.check()
            .err()
            .unwrap_or_else(|| TCError::conflict("transaction has expired"))
    }

    fn register(
        &self,
        server: &TxnServer,
        id: Option<TxnId>,
        extension: Option<Deadline>,
        source: &Arc<impl Expire + 'static>,
    ) -> Option<ResultRegistration> {
        // Register before checking shutdown so the drain cannot miss a late handoff.
        let timer = server.retain_result(id, self.deadline, extension, source)?;
        if self.drain.is_stopping() {
            source.expire();
            return None;
        }

        Some(timer)
    }
}

/// Retains capacity and registers any stream that takes it over.
pub(crate) struct ResponsePermit {
    server: TxnServer,
    id: Option<TxnId>,
    deadline: ResponseDeadline,
    admission: Admission,
}

impl ResponsePermit {
    pub(super) fn new(
        server: &TxnServer,
        id: Option<TxnId>,
        deadline: ResponseDeadline,
        admission: Admission,
    ) -> Self {
        Self {
            server: server.clone(),
            id,
            deadline,
            admission,
        }
    }

    pub(crate) fn stream<T: Send + 'static, E: Send + 'static>(
        self,
        source: impl Stream<Item = Result<T, E>> + Send + Unpin + 'static,
        scope_error: impl Fn(TCError) -> E + Send + 'static,
    ) -> BoxStream<'static, Result<T, E>> {
        let source = revocable(
            &self.server,
            self.id,
            self.deadline,
            None,
            (source, self.admission),
            |(source, _), cx| {
                let item = Pin::new(source).poll_next(cx);
                let keep = matches!(item, Poll::Pending | Poll::Ready(Some(Ok(_))));
                (item, keep)
            },
        );

        stream::unfold(Some((source, scope_error)), |state| async {
            let (mut source, scope_error) = state?;
            let item = poll_fn(&mut source)
                .await
                .unwrap_or_else(|error| Some(Err(scope_error(error))))?;

            let next = item.is_ok().then_some((source, scope_error));
            Some((item, next))
        })
        .boxed()
    }
}

fn revocable<S, F, T>(
    server: &TxnServer,
    id: Option<TxnId>,
    deadline: ResponseDeadline,
    scope: Option<Arc<Scope>>,
    source: S,
    mut poll: F,
) -> impl FnMut(&mut Context<'_>) -> Poll<TCResult<T>> + Send + 'static + use<S, F, T>
where
    S: Send + 'static,
    F: FnMut(&mut S, &mut Context<'_>) -> (Poll<T>, bool) + Send + 'static,
{
    let slot = Arc::new(Cursor {
        parked: Mutex::new(Some((Some(source), None))),
        scope,
    });

    let registration = deadline.register(
        server,
        id,
        slot.scope.as_ref().map(|scope| scope.expiry),
        &slot,
    );

    let mut active = Some((slot, registration));
    move |cx| {
        let (slot, registration) = active.take().ok_or_else(|| deadline.revoked())?;

        let check = || match slot.scope.as_ref() {
            Some(scope) => scope.deadline().map(drop),
            None => deadline.check(),
        };

        let revoked = || check().err().unwrap_or_else(|| deadline.revoked());
        check()?;

        let mut source = slot
            .parked
            .lock()
            .expect("cursor lock poisoned")
            .as_mut()
            .and_then(|(source, _)| source.take())
            .ok_or_else(&revoked)?;

        let (item, keep) = poll(&mut source, cx);
        check()?;

        {
            let mut guard = slot.parked.lock().expect("cursor lock poisoned");
            let (parked, waiting) = guard.as_mut().ok_or_else(revoked)?;

            if keep {
                *parked = Some(source);
                *waiting = item.is_pending().then(|| cx.waker().clone());
            }
        }

        if keep {
            active = Some((slot, registration));
        }

        item.map(Ok)
    }
}

async fn revocable_future<T>(
    server: TxnServer,
    id: Option<TxnId>,
    deadline: ResponseDeadline,
    scope: Option<Arc<Scope>>,
    future: impl Future<Output = TCResult<T>> + Send + 'static,
) -> TCResult<T> {
    let read = poll_fn(revocable(
        &server,
        id,
        deadline,
        scope,
        Box::pin(future),
        |future, cx| {
            let item = future.as_mut().poll(cx);
            let keep = item.is_pending();
            (item, keep)
        },
    ));

    drop(server);
    read.await?
}

impl Scope {
    fn next_deadline(&self) -> Option<tokio::time::Instant> {
        let outcome = self.outcome.get_or_init(|| Err(self.initial.error()));
        outcome.is_ok().then(|| self.expiry.instant())
    }

    fn deadline(&self) -> TCResult<ResponseDeadline> {
        let deadline = match self.outcome.get() {
            None => self.initial.clone(),
            Some(Ok(())) => ResponseDeadline {
                deadline: self.expiry,
                transaction_expiry: true,
                ..self.initial.clone()
            },
            Some(Err(error)) => return self.initial.drain.check_running().and(Err(error.clone())),
        };

        deadline.check().map(|()| deadline)
    }

    fn publish(&self, first: Option<&SemaphorePermit<'_>>, outcome: TCResult<()>) -> TCResult<()> {
        if first.is_some() {
            let check = self.initial.check();
            let published = self.outcome.set(check.clone().and(outcome)).is_ok();
            self.first.close();
            check?;
            if !published {
                self.deadline()?;
            }
        }

        Ok(())
    }

    fn finish<T>(&self, first: Option<&SemaphorePermit<'_>>, result: TCResult<T>) -> TCResult<T> {
        self.publish(first, result.as_ref().map(|_| ()).map_err(Clone::clone))?;
        result
    }

    async fn begin(&self) -> TCResult<(Option<SemaphorePermit<'_>>, ResponseDeadline)> {
        self.initial.drain.check_running()?;
        if self.outcome.get().is_some() {
            return Ok((None, self.deadline()?));
        }

        let acquired = self.initial.deadline.wait(self.first.acquire()).await;
        let deadline = self.deadline()?;
        let first = match self.outcome.get() {
            Some(_) => None,
            None => acquired?.ok(),
        };

        Ok((first, deadline))
    }
}

impl BoundResponse {
    pub(super) fn new(state: State, txn: TxnHandle, permit: ResponsePermit) -> Self {
        Self { state, txn, permit }
    }

    /// Hand off the result and release the original request admission.
    pub(crate) fn into_native(self) -> NativeResponse {
        let scope = Arc::new(Scope {
            initial: self.permit.deadline,
            expiry: self.txn.expiry_deadline(),
            first: Semaphore::new(1),
            outcome: OnceLock::new(),
        });

        NativeResponse::new(self.state, Arc::new(self.txn), scope, &self.permit.server)
    }

    #[cfg(feature = "http-server")]
    pub(crate) async fn encode(
        self,
        encode: impl FnOnce(StateView) -> BoxStream<'static, std::io::Result<bytes::Bytes>>,
    ) -> TCResult<BoxStream<'static, std::io::Result<bytes::Bytes>>> {
        let deadline = &self.permit.deadline;

        let view = self.txn.view(self.state, deadline.deadline).await;
        if deadline.deadline.is_expired() {
            return Err(deadline.error());
        }

        let txn = self.txn;
        let source = encode(view?).map(move |item| {
            let _retained = &txn;
            item
        });

        Ok(self.permit.stream(source, std::io::Error::other))
    }
}

impl NativeResponse {
    fn new(state: State, txn: Arc<TxnHandle>, scope: Arc<Scope>, server: &TxnServer) -> Self {
        let id = txn.id();
        let deadline = scope.deadline();
        let payload = Arc::new(ResultSlot {
            payload: Mutex::new(deadline.is_ok().then(|| Arc::new(Payload { state, txn }))),
            scope,
            registration: OnceLock::new(),
        });

        if let Ok(deadline) = deadline
            && let Some(registration) =
                deadline.register(server, Some(id), Some(payload.scope.expiry), &payload)
        {
            let _ = payload.registration.set(registration);
        }

        Self { slot: payload }
    }

    /// Borrow result metadata without opening a view or taking admission.
    pub fn inspect<T>(
        &self,
        inspect: impl FnOnce(&ResponseNode<'_>) -> TCResult<T>,
    ) -> TCResult<T> {
        let payload = self.slot.payload()?;
        let result = self.with_node(&payload, &Cell::new(false), |node| inspect(&node));
        self.slot.payload()?;
        result
    }

    /// Convert under admission. An initial failure supplies its shared
    /// classification and the adapter's original error for this call.
    pub async fn project<T, E>(
        &self,
        convert: impl FnOnce(ResponseNode<'_>) -> Result<T, Box<(TCError, E)>>,
    ) -> TCResult<Result<T, E>> {
        let (first, permit, payload) = self.slot.acquire().await?;
        let scope = &self.slot.scope;

        let retained = Cell::new(false);
        let result = (|| {
            payload.state.check_depth()?;
            let value = self.with_node(&payload, &retained, convert);

            permit.deadline.check()?;
            Ok::<_, TCError>(value)
        })();

        match &result {
            Ok(Ok(_)) if retained.get() => {}
            Ok(Ok(_)) => scope.publish(first.as_ref(), Ok(()))?,
            Ok(Err(failure)) => scope.publish(first.as_ref(), Err(failure.0.clone()))?,
            Err(error) => scope.publish(first.as_ref(), Err(error.clone()))?,
        }

        result.map(|value| value.map_err(|failure| failure.1))
    }

    /// Open a stream from the canonical view under the response's read permit.
    /// The adapter selects its read mode first and transfers the view's resources
    /// to the returned stream for revocation under this response's scope.
    pub async fn stream<T: Send + 'static>(
        &self,
        stream: impl FnOnce(StateView, ResponseDeadline) -> TCResult<BoxStream<'static, TCResult<T>>>
        + Send
        + 'static,
    ) -> TCResult<(ResponseDeadline, BoxStream<'static, TCResult<T>>)> {
        let deadline = self.slot.scope.deadline()?;
        let server = self.slot.server().ok_or_else(|| deadline.revoked())?;
        let slot = Arc::clone(&self.slot);
        let id = slot.payload()?.txn.id();
        // Revocation releases a parked view acquisition as well as its admission.
        revocable_future(
            server,
            Some(id),
            deadline,
            Some(Arc::clone(&slot.scope)),
            async move {
                let (first, permit, payload) = slot.acquire().await?;
                let deadline = permit.deadline.clone();
                let opened = async {
                    let view = payload
                        .txn
                        .view(payload.state.clone(), deadline.deadline)
                        .await?;

                    let output = stream(view, deadline.clone());

                    deadline.check()?;
                    output
                }
                .await;

                let source = slot.scope.finish(first.as_ref(), opened)?;
                Ok((deadline, permit.stream(source, std::convert::identity)))
            },
        )
        .await
    }

    fn with_node<T>(
        &self,
        payload: &Payload,
        retained: &Cell<bool>,
        inspect: impl FnOnce(ResponseNode<'_>) -> T,
    ) -> T {
        let retain = |state: &State| {
            let slot = &self.slot;
            let response = if std::ptr::eq(&payload.state, state) {
                Self {
                    slot: Arc::clone(slot),
                }
            } else {
                let deadline = slot.scope.deadline()?;
                let server = slot.server().ok_or_else(|| deadline.revoked())?;
                Self::new(
                    state.clone(),
                    Arc::clone(&payload.txn),
                    Arc::clone(&slot.scope),
                    &server,
                )
            };

            retained.set(true);
            Ok(response)
        };

        inspect(StateNode::new(&payload.state, &retain))
    }
}

#[cfg(test)]
#[path = "../../tests/support/response.rs"]
mod tests;
