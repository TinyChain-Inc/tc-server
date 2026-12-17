use std::sync::Arc;

use pathlink::Link;
use tc_error::TCResult;
use tc_ir::{Map, Method, Scalar};

use super::TxnHandle;
use crate::{Claim, State, uri};

impl TxnHandle {
    fn for_dependency(&self, target: &Link, method: Method) -> TCResult<(Self, &Link)> {
        self.check_active()?;
        let identity =
            self.application_scope()?
                .authorize(target, method, self.write_scope.as_deref())?;

        if matches!(method, Method::Put | Method::Delete) {
            self.require_writable()?;
        }

        // A Service write already has authority over its own members.
        let txn = if self
            .write_scope
            .as_ref()
            .is_some_and(|scope| scope.identity() == identity)
        {
            if method == Method::Get {
                self.clone().read_only()
            } else {
                self.clone()
            }
        } else {
            let mask = if method == Method::Get {
                umask::USER_READ
            } else {
                umask::USER_READ | umask::USER_WRITE
            };

            self.branch()
                .grant_claim(Claim::new(identity.clone(), mask))?
        };

        Ok((txn, identity))
    }

    async fn deliver<T>(
        &self,
        identity: &Link,
        prepare: impl FnOnce() -> crate::gateway::Prepared<T>,
    ) -> TCResult<T> {
        let _permit = self.admit_outbound().await?;
        self.check_active()?;
        let send = prepare().await.map_err(|error| self.storage_error(error))?;
        self.check_scope(self.deadline)?;

        // Failed sends remain enrolled because delivery is uncertain.
        self.record_dependency(identity)?;
        send.await.map_err(|error| self.storage_error(error))
    }

    async fn write(&self, mut target: Link, key: Scalar, value: Option<State>) -> TCResult<()> {
        let method = if value.is_some() {
            Method::Put
        } else {
            Method::Delete
        };

        let (branch, identity) = self.for_dependency(&target, method)?;
        if !self.kernel.route_locally(&mut target) {
            return self
                .deliver(identity, || {
                    self.kernel.rpc().prepare_write(target, branch, key, value)
                })
                .await;
        }

        let body = match value {
            Some(value) => State::Tuple(vec![key.into(), value]),
            None => key.into(),
        };

        self.kernel
            .dispatch(&branch, &target, method, Some(body))
            .await
            .map(drop)
    }
}

impl tc_state::Gateway for TxnHandle {
    fn check_write(&self) -> TCResult<()> {
        TxnHandle::check_write(self)
    }

    async fn resolve_class(&self, identity: &Link) -> TCResult<(Arc<tc_state::ClassDef>, Self)> {
        let (definition, scope) = self.kernel.resolve_class(self, identity).await?;
        let mut txn = self.clone();
        txn.scope = Some(scope);
        Ok((definition, txn))
    }

    async fn get(&self, mut target: Link, key: Scalar) -> TCResult<State> {
        if uri::is_auth_context(&target) && self.scope.is_some() {
            self.check_active()?;
            return crate::host::auth_context(self);
        }

        let (txn, _) = self.for_dependency(&target, Method::Get)?;
        if !self.kernel.route_locally(&mut target) {
            let _permit = txn.admit_outbound().await?;
            txn.check_active()?;
            self.kernel
                .rpc()
                .get(target, txn, key)
                .await
                .map_err(|error| self.storage_error(error))
        } else {
            self.kernel
                .dispatch(&txn, &target, Method::Get, Some(key.into()))
                .await
        }
    }

    async fn put(&self, target: Link, key: Scalar, value: State) -> TCResult<()> {
        self.write(target, key, Some(value)).await
    }

    async fn post(&self, mut target: Link, params: Map<State>) -> TCResult<State> {
        let (branch, identity) = self.for_dependency(&target, Method::Post)?;
        if !self.kernel.route_locally(&mut target) {
            self.deliver(identity, || {
                self.kernel.rpc().prepare_post(target, branch, params)
            })
            .await
        } else {
            self.kernel
                .dispatch(&branch, &target, Method::Post, Some(params.into()))
                .await
        }
    }

    async fn delete(&self, target: Link, key: Scalar) -> TCResult<()> {
        self.write(target, key, None).await
    }
}
