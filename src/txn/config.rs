use std::{sync::Arc, time::Duration};

use pathlink::Link;

use crate::auth::Actor;
use crate::workspace::Workspace;

#[derive(Clone)]
pub struct ProtocolAuthority {
    host: Link,
    actor: Arc<Actor>,
}

impl ProtocolAuthority {
    pub fn new(host: Link, actor: Actor) -> Self {
        Self {
            host,
            actor: Arc::new(actor),
        }
    }

    pub(crate) fn host(&self) -> &Link {
        &self.host
    }

    pub(crate) fn actor_id(&self) -> &str {
        self.actor.id()
    }

    pub(crate) fn verifying_key(&self) -> rjwt::VerifyingKey {
        self.actor.verifying_key()
    }

    pub(crate) fn sign(
        &self,
        token: crate::auth::Token,
    ) -> Result<crate::auth::SignedToken, rjwt::Error> {
        self.actor.sign_token(token)
    }

    pub(crate) fn extend(
        &self,
        token: crate::auth::SignedToken,
        grants: crate::auth::WireClaims,
        now: std::time::SystemTime,
    ) -> Result<crate::auth::SignedToken, rjwt::Error> {
        self.actor
            .consume_and_sign(token, self.host.clone(), grants, now)
    }

    pub(crate) fn sign_until(
        &self,
        expires: std::time::SystemTime,
        grants: crate::auth::WireClaims,
    ) -> tc_error::TCResult<crate::auth::SignedToken> {
        let now = std::time::SystemTime::now();
        let ttl = expires
            .duration_since(now)
            .map_err(|_| tc_error::TCError::conflict("transaction has expired"))?;

        crate::auth::Token::new(
            self.host.clone(),
            now,
            ttl,
            self.actor.id().to_string(),
            grants,
        )
        .and_then(|token| self.sign(token))
        .map_err(|error| tc_error::TCError::unauthorized(error.to_string()))
    }
}

#[derive(Clone)]
pub(crate) struct TxnConfig {
    protocol: Arc<ProtocolAuthority>,
    workspace: Workspace,
    resources: crate::HostResources,
}

impl TxnConfig {
    pub(crate) fn new(
        authority: Arc<ProtocolAuthority>,
        workspace: Workspace,
        resources: crate::HostResources,
    ) -> Self {
        Self {
            protocol: authority,
            workspace,
            resources,
        }
    }

    pub(super) fn ttl(&self) -> Duration {
        self.resources.limits().transaction_ttl
    }

    pub(super) fn protocol(&self) -> &ProtocolAuthority {
        &self.protocol
    }

    pub(super) fn workspace(&self) -> &Workspace {
        &self.workspace
    }

    pub(super) fn resources(&self) -> &crate::HostResources {
        &self.resources
    }
}
