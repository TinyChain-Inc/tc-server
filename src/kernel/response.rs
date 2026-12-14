use std::{
    borrow::Cow,
    cell::Cell,
    sync::{Arc, Mutex},
};

use futures::{
    Stream, StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use tc_collection::{
    CollectionType, CollectionView, TensorItem, TensorItems, collection::CollectionSchema,
};
use tc_error::{TCError, TCResult};
use tc_state::StateView;
use tokio::sync::Notify;

use crate::{Deadline, State, TxnHandle, Value};
use super::{Kernel, ResponsePermit};

/// A terminal result and the read scope shared by its retained collection members.
pub struct BoundResponse {
    state: State,
    scope: Arc<Scope>,
}

struct Scope {
    kernel: Kernel,
    txn: TxnHandle,
    projection: Mutex<Projection>,
    changed: Notify,
}

enum Projection {
    Pending(Arc<ResponsePermit>),
    Opening(Arc<ResponsePermit>),
    Complete,
    Failed(TCError),
}

impl Scope {
    fn phase(&self) -> std::sync::MutexGuard<'_, Projection> {
        self.projection.lock().expect("projection lock poisoned")
    }

    fn deadline(&self, phase: &Projection) -> TCResult<Deadline> {
        match phase {
            Projection::Pending(_) | Projection::Opening(_) => Ok(self.txn.deadline()),
            Projection::Complete => Ok(self.txn.expiry_deadline()),
            Projection::Failed(error) => Err(error.clone()),
        }
    }

    fn check(&self, deadline: Deadline) -> TCResult<()> {
        self.txn.check_active()?;
        deadline.check()
    }

    fn finish(&self, outcome: Projection) -> TCResult<()> {
        let old = {
            let mut phase = self.phase();
            match &*phase {
                Projection::Failed(error) => return Err(error.clone()),
                Projection::Complete => return Ok(()),
                _ => std::mem::replace(&mut *phase, outcome),
            }
        };

        drop(old);
        self.changed.notify_waiters();
        Ok(())
    }

    async fn acquire(&self) -> TCResult<(Option<InitialProjection<'_>>, Arc<ResponsePermit>)> {
        let deadline = self.deadline(&self.phase())?;
        loop {
            let changed = self.changed.notified();
            {
                let mut phase = self.phase();
                match &*phase {
                    Projection::Pending(permit) => {
                        let permit = Arc::clone(permit);
                        *phase = Projection::Opening(Arc::clone(&permit));
                        return Ok((Some(InitialProjection(self)), permit));
                    }
                    Projection::Opening(_) => {}
                    Projection::Complete => break,
                    Projection::Failed(error) => return Err(error.clone()),
                }
            }

            // notify_waiters reaches every Notified created before the state changed.
            self.check(deadline)?;
            let wake = deadline.wait(changed).await;
            self.txn.check_active()?;
            wake?;
        }

        self.check(deadline)?;
        let admission = self.kernel.admit_projection(deadline).await;
        self.txn.check_active()?;
        Ok((None, Arc::new(admission?)))
    }

    async fn open(self: &Arc<Self>, state: Cow<'_, State>) -> TCResult<(StateView, ReadGuard)> {
        let (first, permit) = self.acquire().await?;
        let deadline = permit.deadline;
        let result = async {
            self.check(deadline)?;
            deadline
                .run(self.txn.view(state.into_owned(), deadline))
                .await
        }
        .await;

        if first.is_some() {
            self.finish(match &result {
                Ok(_) => Projection::Complete,
                Err(error) => Projection::Failed(error.clone()),
            })?;
        }

        let view = result?;
        let guard = ReadGuard {
            scope: Arc::clone(self),
            permit,
        };

        Ok((view, guard))
    }
}

// If acquisition is cancelled, restore the original admission before waking waiters.
struct InitialProjection<'a>(&'a Scope);

impl Drop for InitialProjection<'_> {
    fn drop(&mut self) {
        let mut phase = self.0.phase();
        if let Projection::Opening(permit) = &*phase {
            *phase = Projection::Pending(Arc::clone(permit));
            self.0.changed.notify_waiters();
        }
    }
}

impl BoundResponse {
    pub(super) fn new(
        state: State,
        txn: TxnHandle,
        kernel: Kernel,
        admission: ResponsePermit,
    ) -> Self {
        Self {
            state,
            scope: Arc::new(Scope {
                kernel,
                txn,
                projection: Mutex::new(Projection::Pending(Arc::new(admission))),
                changed: Notify::new(),
            }),
        }
    }

    fn check_metadata(&self) -> TCResult<()> {
        let deadline = self.scope.deadline(&self.scope.phase())?;
        if let Err(error) = self.scope.check(deadline) {
            self.scope.finish(Projection::Failed(error.clone()))?;
            return Err(error);
        }

        Ok(())
    }

    /// Inspect immutable collection metadata within the response scope.
    pub fn collection_schema(&self) -> TCResult<Option<CollectionSchema>> {
        self.check_metadata()?;
        match &self.state {
            State::Collection(collection) => collection.schema().map(Some),
            State::Chain(chain) => chain.schema().map(Some),
            _ => Ok(None),
        }
    }

    /// Convert under admission. An initial failure supplies its shared
    /// classification and the adapter's original error for this call.
    pub async fn project<T, E>(
        &self,
        convert: impl FnOnce(ResponseNode<'_>) -> Result<T, Box<(TCError, E)>>,
    ) -> TCResult<Result<T, E>> {
        let (first, permit) = self.scope.acquire().await?;
        let deadline = permit.deadline;

        let retained = Cell::new(false);
        let result = (|| {
            self.scope.check(deadline)?;
            self.state.check_depth()?;
            let value = convert(ResponseNode {
                state: &self.state,
                scope: &self.scope,
                retained: &retained,
            });

            self.scope.check(deadline)?;
            Ok::<_, TCError>(value)
        })();

        match result {
            Ok(Ok(value)) => {
                if first.is_some() {
                    if retained.get() {
                        // Dropping the claim returns the original permit for the first cursor.
                        self.scope.deadline(&self.scope.phase())?;
                    } else {
                        self.scope.finish(Projection::Complete)?;
                    }
                }

                Ok(Ok(value))
            }
            Ok(Err(failure)) => {
                let (shared, error) = *failure;
                if first.is_some() {
                    self.scope.finish(Projection::Failed(shared))?;
                }

                Ok(Err(error))
            }
            Err(error) => {
                if first.is_some() {
                    self.scope.finish(Projection::Failed(error.clone()))?;
                }

                Err(error)
            }
        }
    }

    /// Open a native collection under the response's transaction and admission.
    pub async fn open_collection(&self) -> TCResult<CollectionCursor> {
        if !matches!(&self.state, State::Collection(_) | State::Chain(_)) {
            self.check_metadata()?;
            return Err(TCError::bad_request("expected native collection"));
        }

        let (view, guard) = self.scope.open(Cow::Borrowed(&self.state)).await?;
        let StateView::Collection(view) = view else {
            return Err(TCError::internal(
                "collection projected as a non-collection view",
            ));
        };

        Ok(CollectionCursor { view, guard })
    }

    #[cfg(feature = "http-server")]
    pub(crate) async fn encode<T, E>(
        self,
        encode: impl FnOnce(StateView) -> BoxStream<'static, Result<T, E>>,
        scope_error: impl Fn(TCError) -> E + Send + 'static,
    ) -> TCResult<impl Stream<Item = Result<T, E>> + Send + 'static>
    where
        T: Send + 'static,
        E: Send + 'static,
    {
        let (view, guard) = self.scope.open(Cow::Owned(self.state)).await?;
        Ok(guarded_stream(
            encode(view),
            guard.permit.deadline,
            move || guard.check_active(),
            scope_error,
        ))
    }
}

/// A borrowed member of a response being projected.
#[derive(Clone, Copy)]
pub struct ResponseNode<'a> {
    state: &'a State,
    scope: &'a Arc<Scope>,
    retained: &'a Cell<bool>,
}

impl<'a> ResponseNode<'a> {
    pub fn entries(self) -> Option<impl Iterator<Item = (&'a tc_ir::Id, Self)>> {
        let State::Map(map) = self.state else {
            return None;
        };

        Some(
            map.iter()
                .map(move |(key, state)| (key, Self { state, ..self })),
        )
    }

    pub fn elements(self) -> Option<impl Iterator<Item = Self>> {
        let State::Tuple(tuple) = self.state else {
            return None;
        };

        Some(tuple.iter().map(move |state| Self { state, ..self }))
    }

    pub fn scalar(self) -> Option<&'a tc_ir::Scalar> {
        match self.state {
            State::Scalar(scalar) => Some(scalar),
            _ => None,
        }
    }

    pub fn retain_collection(self) -> Option<(CollectionType, BoundResponse)> {
        let class = collection_class(self.state)?;

        self.retained.set(true);
        Some((
            class,
            BoundResponse {
                state: self.state.clone(),
                scope: Arc::clone(self.scope),
            },
        ))
    }
}

fn collection_class(state: &State) -> Option<CollectionType> {
    match state {
        State::Collection(collection) => Some(collection.class()),
        State::Chain(chain) => Some(chain.class()),
        _ => None,
    }
}

struct ReadGuard {
    scope: Arc<Scope>,
    permit: Arc<ResponsePermit>,
}

impl ReadGuard {
    fn check_active(&self) -> TCResult<()> {
        self.scope.txn.check_active()
    }

    fn stream<T: Send + 'static>(
        self,
        source: BoxStream<'static, TCResult<T>>,
    ) -> BoxStream<'static, TCResult<T>> {
        guarded_stream(
            source,
            self.permit.deadline,
            move || self.check_active(),
            std::convert::identity,
        )
        .boxed()
    }
}

/// Own the source and its scope until the stream ends, fails, or is dropped.
pub(crate) fn guarded_stream<T, E>(
    source: BoxStream<'static, Result<T, E>>,
    deadline: Deadline,
    check_active: impl Fn() -> TCResult<()> + Send + 'static,
    scope_error: impl Fn(TCError) -> E + Send + 'static,
) -> impl Stream<Item = Result<T, E>> + Send + 'static
where
    T: Send + 'static,
    E: Send + 'static,
{
    stream::try_unfold(
        (source, check_active, scope_error),
        move |(mut source, check_active, scope_error)| async move {
            check_active()
                .and_then(|()| deadline.check())
                .map_err(&scope_error)?;

            let next = deadline.wait(source.try_next()).await;
            check_active()
                .and_then(|()| deadline.check())
                .map_err(&scope_error)?;

            Ok(next
                .map_err(&scope_error)??
                .map(|item| (item, (source, check_active, scope_error))))
        },
    )
}

/// A transaction-consistent view whose streams retain their admission.
pub struct CollectionCursor {
    view: CollectionView,
    guard: ReadGuard,
}

impl CollectionCursor {
    pub fn deadline(&self) -> Deadline {
        self.guard.permit.deadline
    }

    /// Open logical rows and the primary-key width of a Table.
    pub fn into_rows(self) -> TCResult<(Option<usize>, BoxStream<'static, TCResult<Value>>)> {
        let (key_width, rows) = self.view.into_rows()?;
        Ok((key_width, self.guard.stream(rows)))
    }

    /// Stream Tensor numbers or full-coordinate entries.
    pub fn into_elements(self) -> TCResult<BoxStream<'static, TCResult<TensorItem>>> {
        let (items, guard) = self.tensor_items()?;
        Ok(guard.stream(items.into_elements()))
    }

    /// Stream Tensor slices, sparse keys, or sparse key–block pairs.
    pub fn into_items(
        self,
        keys_only: Option<bool>,
        limit: usize,
    ) -> TCResult<BoxStream<'static, TCResult<TensorItem>>> {
        let (items, guard) = self.tensor_items()?;
        Ok(guard.stream(items.into_items(keys_only, limit)?))
    }

    fn tensor_items(self) -> TCResult<(TensorItems, ReadGuard)> {
        let Self { view, guard } = self;
        let scope = Arc::clone(&guard.scope);
        let deadline = guard.permit.deadline;
        let items = view.into_tensor(move || scope.check(deadline))?;
        Ok((items, guard))
    }
}

#[cfg(test)]
#[path = "../../tests/support/response.rs"]
mod tests;
