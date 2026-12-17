use std::{collections::BTreeSet, sync::Arc};

use parking_lot::Mutex;
use pathlink::Link;
use tc_error::{TCError, TCResult};
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio_util::task::{TaskTracker, task_tracker::TaskTrackerToken};

use crate::txn::Principal;

/// The exact resource retains attempted dependencies until cutoff, including
/// failed deliveries. Tokens cover whole calls, not individual Chain mutations.
pub(crate) struct Participation {
    owner: Principal,
    leader: Principal,
    work: Mutex<Work>,
    membership: Semaphore,
    descendants: tokio::sync::OnceCell<()>,
}

// Use the full capacity supported by both Semaphore and try_acquire_many.
fn membership_capacity() -> u32 {
    u32::try_from(Semaphore::MAX_PERMITS).unwrap_or(u32::MAX)
}

pub(crate) struct Membership<'a> {
    gate: &'a Semaphore,
    permit: SemaphorePermit<'a>,
}

impl Membership<'_> {
    // Upgrade without releasing the vote set selected for this write. Waiting
    // here could deadlock two calls attempting to evict different replicas.
    pub(super) fn exclusive(&mut self) -> TCResult<()> {
        let remaining = membership_capacity() - self.permit.num_permits() as u32;
        if remaining > 0 {
            self.permit.merge(
                self.gate
                    .try_acquire_many(remaining)
                    .map_err(|_| TCError::conflict("concurrent replica mutation"))?,
            );
        }

        Ok(())
    }
}

struct Work {
    calls: TaskTracker,
    dependencies: Arc<BTreeSet<Link>>,
}

impl Participation {
    pub(super) fn new(owner: Principal, leader: Principal) -> Self {
        Self {
            owner,
            leader,
            membership: Semaphore::new(membership_capacity() as usize),
            descendants: tokio::sync::OnceCell::new(),
            work: Mutex::new(Work {
                calls: TaskTracker::new(),
                dependencies: Arc::default(),
            }),
        }
    }

    pub(crate) fn write(&self) -> TCResult<Membership<'_>> {
        let permit = self
            .membership
            .try_acquire()
            .map_err(|_| TCError::conflict("concurrent structural mutation"))?;

        Ok(Membership {
            gate: &self.membership,
            permit,
        })
    }

    pub(crate) fn try_edit(&self) -> TCResult<Membership<'_>> {
        let mut edit = self.write()?;
        edit.exclusive()?;
        Ok(edit)
    }

    // Publish only a completed reservation. A failed or cancelled walk must retry.
    pub(crate) async fn reserve_descendants<F: Future<Output = TCResult<()>>>(
        &self,
        reserve: impl FnOnce() -> F,
    ) -> TCResult<()> {
        self.descendants.get_or_try_init(reserve).await.map(drop)
    }

    pub(super) fn led_by(&self, host: &Link, actor: &str) -> bool {
        &self.leader.0 == host && self.leader.1 == actor
    }

    pub(super) fn visited(&self, txn: &crate::TxnHandle, path: &pathlink::PathBuf) -> bool {
        txn.decision_visited(path, &self.leader)
    }

    pub(super) fn verify(&self, owner: &Principal, leader: Option<&Principal>) -> TCResult<()> {
        if &self.owner != owner || leader.is_some_and(|leader| leader != &self.leader) {
            return Err(TCError::unauthorized(
                "decision does not match resource ownership",
            ));
        }

        Ok(())
    }

    pub(crate) fn admit(&self) -> TCResult<TaskTrackerToken> {
        let work = self.work.lock();
        if work.calls.is_closed() {
            return Err(TCError::conflict("resource transaction is sealed"));
        }

        Ok(work.calls.token())
    }

    pub(crate) fn enlist(&self, target: &Link, limit: usize) -> TCResult<()> {
        let mut work = self.work.lock();
        if work.calls.is_closed() {
            return Err(TCError::conflict("resource transaction is sealed"));
        }

        if work.dependencies.contains(target) {
            return Ok(());
        }

        if work.dependencies.len() >= limit {
            return Err(TCError::bad_request(
                "transaction dependency limit exceeded",
            ));
        }

        Arc::get_mut(&mut work.dependencies)
            .expect("unsealed dependencies are exclusive")
            .insert(target.clone());

        Ok(())
    }

    pub(super) fn seal(&self) -> TCResult<Arc<BTreeSet<Link>>> {
        let work = self.work.lock();

        // Closure and admission share this lock. Closing a tracker alone would
        // still allow tokens, and a completed Chain task does not close a POST.
        work.calls.close();
        if !work.calls.is_empty() {
            return Err(TCError::conflict(
                "resource transaction still has active calls",
            ));
        }

        Ok(Arc::clone(&work.dependencies))
    }
}

#[cfg(test)]
#[path = "../../tests/support/participation.rs"]
mod tests;
