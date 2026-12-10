use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use freqfs::DirLock;
use pathlink::Link;
use tc_error::{TCError, TCResult};
use tc_ir::TxnId;

use crate::storage::{AuthorityRecord, ControlFile};

const AUTHORITY: &str = "authority";
const LATEST_FINALIZED: &str = "latest_finalized";
const LAST_ALLOCATED: &str = "last_allocated";

/// This is created exactly once at bootstrap. Lower layers receive child
/// directories and never reconstruct host or transaction paths themselves.
#[derive(Clone)]
pub struct Workspace {
    control: DirLock<ControlFile>,
    transactions: DirLock<crate::storage::ApplicationBlock>,
    next_temp: Arc<AtomicU64>,
}

impl Workspace {
    pub(crate) fn from_roots(
        control: DirLock<ControlFile>,
        transactions: DirLock<crate::storage::ApplicationBlock>,
    ) -> Self {
        Self {
            control,
            transactions,
            next_temp: Arc::new(AtomicU64::new(0)),
        }
    }

    async fn control_file(&self, name: &str) -> TCResult<Option<ControlFile>> {
        let file = {
            let root = self.control.read().await;
            root.get_file(name).cloned()
        };
        let Some(file) = file else {
            return Ok(None);
        };

        let file = file.read_owned::<ControlFile>().await?;
        Ok(Some((*file).clone()))
    }

    async fn authority(&self) -> TCResult<Option<AuthorityRecord>> {
        self.control_file(AUTHORITY)
            .await?
            .map_or(Ok(None), |file| {
                let ControlFile::Authority(record) = file else {
                    return Err(TCError::internal("invalid protocol authority record"));
                };
                Ok(Some(record))
            })
    }

    pub(crate) async fn frontiers(&self) -> TCResult<(Option<TxnId>, Option<TxnId>)> {
        let read = |file| match file {
            None => Ok(None),
            Some(ControlFile::Frontier(txn_id)) => Ok(Some(txn_id)),
            Some(_) => Err(TCError::internal("invalid transaction frontier record")),
        };
        Ok((
            read(self.control_file(LATEST_FINALIZED).await?)?,
            read(self.control_file(LAST_ALLOCATED).await?)?,
        ))
    }

    // Before serving requests, make the control directory entry itself durable.
    pub(crate) async fn sync_control_root(&self) -> TCResult<()> {
        self.control.sync_all().await.map_err(TCError::from)
    }

    pub async fn load_or_create_protocol_authority(
        &self,
        actor_id: &tc_ir::Id,
        host: Link,
    ) -> TCResult<crate::txn::ProtocolAuthority> {
        let actor = match self.authority().await? {
            Some(record) => {
                if &record.actor_id != actor_id || record.algorithm != rjwt::AlgKind::Falcon512 {
                    return Err(TCError::internal(
                        "workspace protocol authority does not match this host",
                    ));
                }

                let key = rjwt::SigningKey::from_bytes(record.algorithm, &record.signing_key)
                    .map_err(|err| TCError::internal(err.to_string()))?;

                rjwt::Actor::with_signing_key(record.actor_id.to_string(), key)
            }
            None => {
                let actor = rjwt::Actor::new(actor_id.to_string(), rjwt::AlgKind::Falcon512)
                    .map_err(|err| TCError::internal(err.to_string()))?;

                let record = AuthorityRecord {
                    actor_id: actor_id.clone(),
                    algorithm: rjwt::AlgKind::Falcon512,
                    signing_key: actor
                        .signing_key_bytes()
                        .map_err(|err| TCError::internal(err.to_string()))?,
                };

                write_record(&self.control, AUTHORITY, ControlFile::Authority(record)).await?;
                self.sync_control_root().await?;
                actor
            }
        };

        Ok(crate::txn::ProtocolAuthority::new(host, actor))
    }

    pub(crate) async fn write_latest_finalized(&self, txn_id: TxnId) -> TCResult<()> {
        write_record(
            &self.control,
            LATEST_FINALIZED,
            ControlFile::Frontier(txn_id),
        )
        .await
    }

    pub(crate) async fn write_last_allocated(&self, txn_id: TxnId) -> TCResult<()> {
        write_record(&self.control, LAST_ALLOCATED, ControlFile::Frontier(txn_id)).await
    }

    pub(crate) async fn transaction_child(
        &self,
        txn_id: TxnId,
        path: &[String],
    ) -> TCResult<DirLock<crate::storage::ApplicationBlock>> {
        let mut dir = self
            .transactions
            .write()
            .await
            .get_or_create_dir(txn_id.to_string())?;

        for segment in path {
            let child = dir.write().await.get_or_create_dir(segment.clone())?;
            dir = child;
        }

        Ok(dir)
    }

    pub(crate) async fn transaction_ids(&self) -> TCResult<Vec<TxnId>> {
        let mut entries = self.transaction_entries(|id, _| Some(id)).await?;
        entries.sort();
        Ok(entries)
    }

    pub(crate) fn unique_name(&self) -> String {
        format!("tmp-{}", self.next_temp.fetch_add(1, Ordering::Relaxed))
    }

    pub(crate) async fn remove_through(&self, cutoff: TxnId) -> TCResult<()> {
        let names = self
            .transaction_entries(|id, name| (id <= cutoff).then(|| name.to_owned()))
            .await?;

        let mut txns = self.transactions.write().await;
        for name in names {
            txns.delete(&name).await;
        }

        txns.sync_deleted().await.map_err(TCError::from)
    }

    async fn transaction_entries<T>(
        &self,
        project: impl Fn(TxnId, &str) -> Option<T>,
    ) -> TCResult<Vec<T>> {
        let txns = self.transactions.read().await;
        txns.iter()
            .filter_map(|(name, entry)| match entry {
                freqfs::DirEntry::Dir(_) => name
                    .parse::<TxnId>()
                    .map(|id| project(id, name))
                    .map_err(|error| {
                        TCError::internal(format!("invalid transaction workspace {name}: {error}"))
                    })
                    .transpose(),
                freqfs::DirEntry::File(_) => Some(Err(TCError::internal(format!(
                    "invalid file in transaction workspace root: {name}"
                )))),
            })
            .collect()
    }
}

async fn write_record(dir: &DirLock<ControlFile>, name: &str, record: ControlFile) -> TCResult<()> {
    let existing = {
        let dir = dir.read().await;
        dir.get_file(name).cloned()
    };

    if let Some(file) = existing {
        return file.replace_all(record).await.map_err(TCError::from);
    }

    let file = dir
        .write()
        .await
        .create_file(name.to_owned(), record)
        .await?;

    file.sync_all()
        .await
        .map_err(freqfs::IntegrityError::mark)
        .map_err(TCError::from)
}

#[cfg(test)]
#[path = "../tests/support/workspace.rs"]
mod tests;
