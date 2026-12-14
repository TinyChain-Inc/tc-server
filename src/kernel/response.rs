use std::{
    borrow::Cow,
    cell::Cell,
    sync::{Arc, Mutex},
};

use futures::{
    StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use tc_collection::{
    CollectionType, CollectionView, TensorItem, TensorItems, collection::CollectionSchema,
    tensor::TensorSchema,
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

    async fn open(self: &Arc<Self>, state: Cow<'_, State>) -> TCResult<ResponseView> {
        let (first, permit) = self.acquire().await?;
        let deadline = permit.deadline;
        let result = async {
            self.check(deadline)?;
            let view = deadline
                .run(self.txn.view(state.into_owned(), deadline))
                .await?;

            Ok::<_, TCError>(ResponseView {
                view,
                guard: ReadGuard {
                    scope: Arc::clone(self),
                    permit,
                },
            })
        }
        .await;

        if first.is_some() {
            self.finish(match &result {
                Ok(_) => Projection::Complete,
                Err(error) => Projection::Failed(error.clone()),
            })?;
        }

        result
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

    pub fn collection_class(&self) -> TCResult<Option<CollectionType>> {
        self.check_metadata()?;
        Ok(collection_class(&self.state))
    }

    pub fn tensor_schema(&self) -> TCResult<Option<TensorSchema>> {
        self.check_metadata()?;
        match &self.state {
            State::Collection(tc_collection::Collection::Tensor(tensor)) => {
                tensor.schema().map(Some)
            }
            State::Chain(chain) if matches!(chain.class(), CollectionType::Tensor(_)) => {
                let CollectionSchema::Tensor(schema) = chain.schema()? else {
                    unreachable!("Tensor chain has a Tensor schema")
                };

                Ok(Some(schema))
            }
            _ => Ok(None),
        }
    }

    pub fn key_width(&self) -> TCResult<Option<usize>> {
        self.check_metadata()?;
        Ok(match &self.state {
            State::Collection(collection) => collection.key_width(),
            State::Chain(chain) => chain.key_width(),
            _ => None,
        })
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

    pub async fn open_view(&self) -> TCResult<ResponseView> {
        self.scope.open(Cow::Borrowed(&self.state)).await
    }

    #[cfg(feature = "http-server")]
    pub(crate) async fn into_view(self) -> TCResult<ResponseView> {
        self.scope.open(Cow::Owned(self.state)).await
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

#[derive(Clone)]
struct ReadGuard {
    scope: Arc<Scope>,
    permit: Arc<ResponsePermit>,
}

impl ReadGuard {
    fn check(&self) -> TCResult<()> {
        self.scope.check(self.permit.deadline)
    }

    fn stream<T: Send + 'static>(
        self,
        source: BoxStream<'static, TCResult<T>>,
    ) -> BoxStream<'static, TCResult<T>> {
        stream::try_unfold((source, self), |(mut source, guard)| async move {
            guard.check()?;
            let next = guard.permit.deadline.run(source.try_next()).await;
            guard.check()?;
            Ok(next?.map(|item| (item, (source, guard))))
        })
        .boxed()
    }
}

/// A transaction-consistent view whose streams retain their admission.
pub struct ResponseView {
    view: StateView,
    guard: ReadGuard,
}

impl ResponseView {
    pub fn deadline(&self) -> Deadline {
        self.guard.permit.deadline
    }

    pub fn into_rows(self) -> TCResult<BoxStream<'static, TCResult<Value>>> {
        let rows = match self.view {
            StateView::Collection(CollectionView::BTree(view)) => view.into_rows(),
            StateView::Collection(CollectionView::Table(view)) => view.into_rows(),
            _ => return Err(TCError::bad_request("expected a BTree or Table result")),
        };

        Ok(self.guard.stream(rows))
    }

    fn tensor(
        self,
        select: impl FnOnce(TensorItems) -> TCResult<BoxStream<'static, TCResult<TensorItem>>>,
    ) -> TCResult<BoxStream<'static, TCResult<TensorItem>>> {
        let StateView::Collection(CollectionView::Tensor(view)) = self.view else {
            return Err(TCError::bad_request("expected a Tensor result"));
        };

        let guard = self.guard.clone();
        let items = view.into_elements(move || guard.check());
        Ok(self.guard.stream(select(items)?))
    }

    pub fn into_elements(self) -> TCResult<BoxStream<'static, TCResult<TensorItem>>> {
        self.tensor(|items| Ok(items.into_elements()))
    }

    pub fn into_items(
        self,
        keys_only: Option<bool>,
        limit: usize,
    ) -> TCResult<BoxStream<'static, TCResult<TensorItem>>> {
        self.tensor(|items| items.into_items(keys_only, limit))
    }

    #[cfg(feature = "http-server")]
    pub(crate) fn into_wire(self) -> (StateView, impl Fn() -> TCResult<()>) {
        (self.view, move || self.guard.check())
    }
}
