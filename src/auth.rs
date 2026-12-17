use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use pathlink::Link;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Claim {
    pub link: Link,
    pub mask: umask::Mode,
}

impl Claim {
    pub fn new(link: Link, mask: umask::Mode) -> Self {
        Self { link, mask }
    }

    pub fn allows(&self, link: &Link, required: umask::Mode) -> bool {
        self.link == *link && u32::from(self.mask) & u32::from(required) == u32::from(required)
    }
}

pub fn bearer_token(header: &str) -> Option<&str> {
    let (scheme, token) = header.split_once(' ')?;
    let token = token.trim();
    (scheme.eq_ignore_ascii_case("bearer")
        && !token.is_empty()
        && !token.contains([',', ' ', '\t']))
    .then_some(token)
}

/// Additional host restrictions on cryptographically verified claims.
pub type AuthPolicy = Box<dyn Fn(&AuthContext) -> tc_error::TCResult<()> + Send + Sync>;

#[derive(Clone, Debug)]
pub struct AuthClaimContext {
    pub host: String,
    pub actor_id: String,
    pub claim: Claim,
}

#[derive(Clone)]
pub struct AuthContext {
    pub principal: String,
    pub claims: Vec<AuthClaimContext>,
    pub verified_at_nanos: u64,
    signed: Option<Arc<SignedToken>>,
}

impl std::fmt::Debug for AuthContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthContext")
            .field("principal", &self.principal)
            .field("claims", &self.claims)
            .field("verified_at_nanos", &self.verified_at_nanos)
            .field("signed", &self.signed.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

impl AuthContext {
    pub fn new(principal: impl Into<String>) -> Self {
        let verified_at_nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        Self {
            principal: principal.into(),
            claims: Vec::new(),
            verified_at_nanos,
            signed: None,
        }
    }

    pub fn with_claim(mut self, host: String, actor_id: String, claim: Claim) -> Self {
        self.claims.push(AuthClaimContext {
            host,
            actor_id,
            claim,
        });
        self
    }

    pub fn token_hosts(&self) -> Vec<String> {
        self.claims
            .iter()
            .map(|claim| claim.host.clone())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    #[cfg(any(feature = "http-client", test))]
    pub(crate) fn signed(&self) -> Option<&Arc<SignedToken>> {
        self.signed.as_ref()
    }

    pub(crate) fn take_signed(&mut self) -> Option<Arc<SignedToken>> {
        self.signed.take()
    }
}

#[cfg(test)]
#[path = "../tests/support/auth_context.rs"]
mod test_context;

mod rjwt_token {
    use std::{
        collections::{BTreeMap, HashMap},
        sync::Arc,
    };

    use async_trait::async_trait;
    use parking_lot::RwLock;
    use pathlink::{Link, PathBuf};
    use rjwt::{
        Actor as RjwtActor, Error as RjwtError, Resolve, SignedToken as RjwtSignedToken,
        Token as RjwtToken, VerifyingKey,
    };

    use crate::auth::{AuthContext, Claim};

    pub(crate) type WireClaims = BTreeMap<PathBuf, u32>;

    pub fn wire_claim(claim: Claim) -> WireClaims {
        BTreeMap::from([(claim.link.into_path(), claim.mask.into())])
    }

    pub type SignedToken = RjwtSignedToken<Link, String, WireClaims>;
    pub type Token = RjwtToken<Link, String, WireClaims>;
    pub type Actor = RjwtActor<String>;

    #[derive(Default)]
    struct ActorDirectory {
        actors: HashMap<(Link, String), Actor>,
        keys: HashMap<String, VerifyingKey>,
    }

    #[derive(Clone, Default)]
    pub struct KeyringActorResolver(Arc<RwLock<ActorDirectory>>);

    impl KeyringActorResolver {
        pub fn insert(&self, host: Link, actor: Actor) -> tc_error::TCResult<()> {
            let actor_id = actor.id().clone();
            let key = actor.verifying_key();
            let mut directory = self.0.write();
            if directory
                .keys
                .get(&actor_id)
                .is_some_and(|known| known.alg() != key.alg() || known.to_bytes() != key.to_bytes())
            {
                return Err(tc_error::TCError::conflict(format!(
                    "actor {actor_id} has conflicting public keys"
                )));
            }

            // Membership is per resource. A verified actor may already be
            // needed by other resources, configured trust, or a live decision.
            directory.keys.entry(actor_id.clone()).or_insert(key);
            directory.actors.entry((host, actor_id)).or_insert(actor);
            Ok(())
        }

        pub fn public_key(&self, actor_id: &str) -> Option<VerifyingKey> {
            self.0.read().keys.get(actor_id).cloned()
        }
    }

    pub fn verifying_key_from_bytes(
        algorithm: rjwt::AlgKind,
        bytes: &[u8],
    ) -> Result<VerifyingKey, RjwtError> {
        VerifyingKey::from_bytes(algorithm, bytes)
    }

    #[async_trait]
    pub trait ActorResolver: Send + Sync + 'static {
        async fn resolve_actor(&self, host: &Link, actor_id: &str) -> tc_error::TCResult<Actor>;
    }

    #[async_trait]
    impl ActorResolver for KeyringActorResolver {
        async fn resolve_actor(&self, host: &Link, actor_id: &str) -> tc_error::TCResult<Actor> {
            self.0
                .read()
                .actors
                .get(&(host.clone(), actor_id.to_string()))
                .cloned()
                .ok_or_else(|| tc_error::TCError::unauthorized("unknown token actor"))
        }
    }

    #[derive(Clone)]
    pub struct RjwtTokenVerifier {
        resolver: Arc<dyn ActorResolver>,
    }

    impl RjwtTokenVerifier {
        pub fn new(resolver: Arc<dyn ActorResolver>) -> Self {
            Self { resolver }
        }

        pub async fn verify(&self, bearer_token: String) -> tc_error::TCResult<AuthContext> {
            let signed = Resolve::verify(self, bearer_token, std::time::SystemTime::now())
                .await
                .map_err(|_| tc_error::TCError::unauthorized("invalid bearer token"))?;

            let (host, actor, _) = signed
                .claims()
                .iter()
                .next()
                .ok_or_else(|| tc_error::TCError::unauthorized("bearer token has no owner"))?;

            let mut ctx = AuthContext::new(format!("{host}::{actor}"));
            for (host, actor, claims) in signed.claims().iter() {
                for (path, mask) in claims {
                    let claim = Claim::new(Link::from(path.clone()), (*mask).into());
                    ctx = ctx.with_claim(host.to_string(), actor.clone(), claim);
                }
            }

            ctx.signed = Some(Arc::new(signed));
            Ok(ctx)
        }
    }

    impl Resolve for RjwtTokenVerifier {
        type HostId = Link;
        type ActorId = String;
        type Claims = WireClaims;

        fn resolve(
            &self,
            host: &Self::HostId,
            actor_id: &Self::ActorId,
        ) -> impl std::future::Future<Output = Result<RjwtActor<Self::ActorId>, RjwtError>> + Send
        {
            let resolver = self.resolver.clone();
            let host = host.clone();
            let actor_id = actor_id.clone();
            async move {
                resolver
                    .resolve_actor(&host, actor_id.as_str())
                    .await
                    .map_err(RjwtError::fetch)
            }
        }
    }
}

pub(crate) use rjwt_token::WireClaims;
pub use rjwt_token::{
    Actor, ActorResolver as RjwtActorResolver, KeyringActorResolver, RjwtTokenVerifier,
    SignedToken, Token, verifying_key_from_bytes, wire_claim,
};
