use std::{collections::BTreeMap, sync::Arc, time::SystemTime};

use pathlink::{Link, PathBuf};
use tc_error::{TCError, TCResult};
use tc_ir::TxnId;

use super::TransactionOutcome;
use crate::{
    ProtocolAuthority,
    auth::{SignedToken, WireClaims},
};

pub(crate) type Principal = Arc<(Link, String)>;

/// The signed history and the authority derived from its validated claims.
#[derive(Clone)]
pub(super) struct Authority {
    token: Arc<SignedToken>,
    pub(super) owner: Option<Principal>,
    pub(super) coordinator: Option<PathBuf>,
    pub(super) read_only: bool,
    pub(super) decision: Option<TransactionOutcome>,
    resources: Arc<BTreeMap<PathBuf, (Principal, bool)>>,
    ancestors: usize,
}

impl Authority {
    pub(super) fn parse(id: TxnId, token: Arc<SignedToken>) -> TCResult<Self> {
        let txn_path = crate::uri::transaction_path(id);
        let mut authority = Self {
            token: Arc::clone(&token),
            owner: None,
            coordinator: None,
            read_only: false,
            decision: None,
            resources: Arc::default(),
            ancestors: 0,
        };

        // Signed claims are stored newest first. Validate in signing order.
        let chain = token.claims().iter().collect::<Vec<_>>();
        for (host, actor, grants) in chain.into_iter().rev() {
            authority.apply(&txn_path, host, actor, grants)?;
        }

        Ok(authority)
    }

    pub(super) fn verified(id: TxnId, token: Arc<SignedToken>) -> TCResult<Self> {
        let authority = Self::parse(id, token)?;
        authority.require_owner()?;
        Ok(authority)
    }

    pub(super) fn extend(
        &self,
        id: TxnId,
        signer: &ProtocolAuthority,
        grants: WireClaims,
    ) -> TCResult<Self> {
        let mut authority = self.clone();
        authority.apply(
            &crate::uri::transaction_path(id),
            signer.host(),
            signer.actor_id(),
            &grants,
        )?;

        let token = signer
            .extend((*self.token).clone(), grants, SystemTime::now())
            .map_err(|error| TCError::unauthorized(error.to_string()))?;

        authority.token = Arc::new(token);
        Ok(authority)
    }

    fn require_owner(&self) -> TCResult<()> {
        if self.owner.is_none() {
            Err(TCError::bad_request("transaction has no owner"))
        } else {
            Ok(())
        }
    }

    pub(super) fn token(&self) -> &Arc<SignedToken> {
        &self.token
    }

    pub(super) fn initial_owner(&self, host: &Link, actor: &str) -> bool {
        self.decision.is_none()
            && self.resources.is_empty()
            && self
                .owner
                .as_deref()
                .is_some_and(|(h, a)| h == host && a == actor)
    }

    pub(super) fn authority(
        &self,
        path: &PathBuf,
        decision: Option<TransactionOutcome>,
    ) -> TCResult<(&Principal, Option<&Principal>)> {
        if self.decision != decision {
            return Err(TCError::conflict("inconsistent transaction decision"));
        }

        let owner = self
            .owner
            .as_ref()
            .ok_or_else(|| TCError::unauthorized("missing transaction owner"))?;

        Ok((owner, self.leader(path)))
    }

    pub(super) fn leader(&self, path: &PathBuf) -> Option<&Principal> {
        self.resources.get(path).map(|(leader, _)| leader)
    }

    pub(super) fn visited(&self, leader: &(Link, String), path: &PathBuf) -> bool {
        self.resources
            .get(path)
            .is_some_and(|(signed, ancestor)| *ancestor && signed.as_ref() == leader)
    }

    #[cfg(test)]
    pub(in crate::txn) fn claimed_paths(&self) -> std::collections::BTreeSet<PathBuf> {
        self.resources.keys().cloned().collect()
    }

    pub(super) fn ancestry_len(&self) -> usize {
        self.ancestors
    }

    fn record_leader(
        &mut self,
        path: &PathBuf,
        host: &Link,
        actor: &str,
        ancestor: bool,
    ) -> TCResult<()> {
        let leader = if let Some((leader, visited)) = self.resources.get(path) {
            if &leader.0 != host || leader.1 != actor {
                return Err(if ancestor {
                    TCError::conflict("decision ancestry conflicts with leadership")
                } else {
                    TCError::conflict(format!("resource {path} has conflicting leaders"))
                });
            }

            if !ancestor {
                return Ok(());
            }

            if *visited {
                return Err(TCError::bad_request("repeated decision ancestor"));
            }

            Arc::clone(leader)
        } else {
            Arc::new((host.clone(), actor.to_owned()))
        };

        Arc::make_mut(&mut self.resources).insert(path.clone(), (leader, ancestor));
        self.ancestors += usize::from(ancestor);
        Ok(())
    }

    fn apply(
        &mut self,
        txn_path: &PathBuf,
        host: &Link,
        actor: &str,
        claims: &WireClaims,
    ) -> TCResult<()> {
        let was_locked = self.decision.is_some();
        if let Some(&mask) = claims.get(txn_path) {
            let mask = umask::Mode::from(mask);
            if was_locked {
                return Err(TCError::bad_request(
                    "transaction authority changed after locking",
                ));
            }

            if mask == umask::USER_EXEC {
                if self.owner.is_some() {
                    return Err(TCError::bad_request(
                        "token contains multiple transaction owners",
                    ));
                }

                self.owner = Some(Arc::new((host.clone(), actor.to_owned())));
            } else if mask == umask::USER_READ {
                if self.owner.is_none() {
                    return Err(TCError::bad_request(
                        "read-only delegation precedes ownership",
                    ));
                }

                self.read_only = true;
            } else if mask == umask::USER_WRITE || mask == umask::USER_READ | umask::USER_WRITE {
                if !self
                    .owner
                    .as_ref()
                    .is_some_and(|owner| &owner.0 == host && owner.1 == actor)
                {
                    return Err(TCError::bad_request(
                        "transaction lock does not match its owner",
                    ));
                }

                self.decision = Some(if mask == umask::USER_WRITE {
                    TransactionOutcome::Commit
                } else {
                    TransactionOutcome::Rollback
                });
            } else {
                return Err(TCError::bad_request("invalid transaction authority mask"));
            }
        }

        let needs_coordinator = self.coordinator.is_none();
        let segment_len = claims.len();
        for (path, &mask) in claims.iter().filter(|(path, _)| *path != txn_path) {
            let mask = umask::Mode::from(mask);
            if path.len() > 2 && path[0].as_str() == "host" && path[1].as_str() == "txn" {
                return Err(TCError::bad_request(
                    "token contains a claim for another transaction",
                ));
            } else if was_locked {
                // Post-lock grants describe this decision branch, never new work.
                let outcome = if mask == umask::USER_WRITE {
                    TransactionOutcome::Commit
                } else if mask == umask::USER_READ {
                    TransactionOutcome::Rollback
                } else {
                    return Err(TCError::bad_request("invalid decision ancestry grant"));
                };

                if segment_len != 1 {
                    return Err(TCError::bad_request("ambiguous decision ancestry"));
                }

                if self.decision != Some(outcome) {
                    return Err(TCError::conflict("inconsistent transaction outcomes"));
                }

                self.record_leader(path, host, actor, true)?;
            } else if mask == umask::USER_EXEC {
                if self.decision.is_some() {
                    return Err(TCError::bad_request(
                        "leadership cannot accompany a transaction lock",
                    ));
                }

                if self.owner.is_none() {
                    return Err(TCError::bad_request(
                        "resource leadership precedes transaction ownership",
                    ));
                }

                self.record_leader(path, host, actor, false)?;

                if needs_coordinator && self.coordinator.replace(path.clone()).is_some() {
                    return Err(TCError::bad_request(
                        "the initial resource leadership segment is ambiguous",
                    ));
                }
            }
        }

        Ok(())
    }
}
