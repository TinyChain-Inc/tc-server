use std::{path::Path, sync::Arc};

use pathlink::{Link, PathSegment};
use safecast::TryCastFrom;
use tc_error::{TCError, TCResult};
use tc_ir::{Handler, Id, Map, Scalar, Transact, TxnId};
use tc_state::NativeRoutes;
use tc_value::Value;

use super::{Method, request::KernelTarget};
use crate::{
    auth::{AuthContext, AuthPolicy, RjwtTokenVerifier},
    replication::Replica,
    txn::TxnServer,
};

type Root<T> = crate::cluster::Cluster<crate::cluster::Dir<T>>;

/// Inputs for opening the host's storage and constructing its native services.
pub struct KernelOptions<'a> {
    pub data_dir: &'a Path,
    pub workspace: &'a Path,
    pub host_id: &'a Id,
    pub limits: crate::HostLimits,
    pub actors: crate::auth::KeyringActorResolver,
    pub gateway: Arc<dyn crate::gateway::RpcGateway>,
    /// Exact HTTP origins served by this host.
    pub local_origins: Vec<pathlink::Host>,
    pub psk_keys: &'a [String],
    /// Require a successful seed bootstrap before reporting readiness.
    pub bootstrap_required: bool,
}

pub struct HostServices {
    pub application_roots: crate::storage::ApplicationRoots,
    pub gateway: Arc<dyn crate::gateway::RpcGateway>,
    pub local_origins: Vec<pathlink::Host>,
    pub resources: crate::HostResources,
    pub protocol: crate::ProtocolAuthority,
    pub auth_policy: Option<AuthPolicy>,
    pub actors: crate::auth::KeyringActorResolver,
    pub psk_keys: Vec<aes_gcm_siv::Key<aes_gcm_siv::Aes256GcmSiv>>,
    pub bootstrap_required: bool,
}

pub(crate) struct KernelInner {
    libraries: Arc<Root<crate::library::Library>>,
    classes: Arc<Root<crate::class::Class>>,
    services: Arc<Root<crate::service::Service>>,
    #[cfg(feature = "wasm")]
    compiler: crate::library::compiler::Compiler,
    gateway: Arc<dyn crate::gateway::RpcGateway>,
    local_origins: Vec<pathlink::Host>,
    state: NativeRoutes<crate::TxnHandle>,
    #[cfg(feature = "http-server")]
    actors: crate::auth::KeyringActorResolver,
    verifier: RjwtTokenVerifier,
    auth_policy: Option<AuthPolicy>,
    bootstrap: crate::replication::ReplicationIssuer,
}

macro_rules! with_root {
    ($kernel:expr, $target:expr, $root:ident $(, $namespace:ident)? => $operation:expr) => {
        match $target.path().first().map(PathSegment::as_str) {
            Some("lib") => {
                let $root = &$kernel.libraries;
                $(let $namespace = &crate::library::Root::new(
                    $root,
                    #[cfg(feature = "wasm")]
                    &$kernel.compiler,
                );)?
                $operation
            }
            Some("class") => {
                let $root = &$kernel.classes;
                $(let $namespace = &crate::cluster::Install::new($root);)?
                $operation
            }
            Some("service") => {
                let $root = &$kernel.services;
                $(let $namespace = &crate::cluster::Install::new($root);)?
                $operation
            }
            _ => Err(TCError::not_found($target.to_string())),
        }
    };
}

impl KernelInner {
    async fn load(
        services: HostServices,
        workspace: crate::Workspace,
    ) -> TCResult<(Self, TxnServer, TxnId)> {
        let HostServices {
            application_roots: roots,
            protocol,
            gateway,
            local_origins,
            resources,
            actors,
            auth_policy,
            psk_keys,
            ..
        } = services;

        let protocol = Arc::new(protocol);
        let bootstrap = crate::replication::ReplicationIssuer::new(
            Arc::clone(&protocol),
            psk_keys,
            actors.clone(),
        )?;

        let config =
            crate::txn::TxnConfig::new(Arc::clone(&protocol), workspace, resources.clone());

        let txn_server = TxnServer::load(config).await?;
        let txn_id = txn_server.allocate_bootstrap().await?;
        let (class_root, library_root, service_root) = roots.into_parts();
        let path = |root: &str| std::iter::once(root.parse().expect("application root")).collect();
        let compiler = crate::library::compiler::Compiler::new(&resources)?;
        let library_compiler = compiler.clone();
        let (classes, libraries, services) = tokio::try_join!(
            Root::<crate::class::Class>::load(
                txn_id,
                class_root,
                path("class"),
                "class",
                Arc::clone(&protocol),
                gateway.clone(),
                crate::class::Class::load,
            ),
            Root::<crate::library::Library>::load(
                txn_id,
                library_root,
                path("lib"),
                "lib",
                Arc::clone(&protocol),
                gateway.clone(),
                move |txn_id, storage| {
                    crate::library::Library::load(library_compiler.clone(), txn_id, storage)
                },
            ),
            Root::<crate::service::Service>::load(
                txn_id,
                service_root,
                path("service"),
                "service",
                Arc::clone(&protocol),
                gateway.clone(),
                {
                    let capacity = resources.limits().execution.max_op_invocations;
                    move |id, storage| crate::service::Service::load(id, storage, capacity)
                },
            ),
        )?;

        let loaded_classes = classes.state().items(txn_id).await?;
        let definitions = loaded_classes
            .iter()
            .map(|class| {
                let definition = class.state().definition().as_ref();
                (definition.identity().clone(), definition)
            })
            .collect::<std::collections::BTreeMap<_, _>>();

        tc_state::validate_classes(&definitions, definitions.keys().cloned())
            .map_err(|error| TCError::bad_request(error.to_string()))?;

        let inner = Self {
            libraries,
            classes,
            services,
            #[cfg(feature = "wasm")]
            compiler,
            gateway,
            local_origins,
            state: NativeRoutes::default(),
            verifier: RjwtTokenVerifier::new(Arc::new(actors.clone())),
            #[cfg(feature = "http-server")]
            actors,
            auth_policy,
            bootstrap,
        };

        Ok((inner, txn_server, txn_id))
    }

    pub(crate) fn register_peer_identity(&self, replica: &Replica) -> TCResult<()> {
        self.bootstrap.register_peer_identity(replica)
    }

    pub(crate) fn check_auth_policy(&self, auth: &AuthContext) -> TCResult<()> {
        if let Some(policy) = &self.auth_policy {
            policy(auth)?;
        }

        Ok(())
    }

    pub(crate) async fn verify_bearer(&self, bearer: String) -> TCResult<AuthContext> {
        let auth = self.verifier.verify(bearer).await?;
        self.check_auth_policy(&auth)?;
        Ok(auth)
    }

    async fn bootstrap(
        &self,
        txn: &crate::TxnHandle,
        state: crate::State,
    ) -> TCResult<crate::State> {
        let value = Value::opt_cast_from(state)
            .ok_or_else(|| TCError::bad_request("expected an encrypted bootstrap message"))?;

        let (nonce, ciphertext) = crate::replication::encrypted_fields(value)?;
        let (resource, key, peer, auth) = self
            .bootstrap
            .open_request(txn.id(), &nonce, &ciphertext)
            .await?;

        let txn = txn.adopt_claims(&peer, None, auth)?;
        let hash = with_root!(self, resource, root => root.clone()
            .exact_hash(&txn, &resource.path()[1..]).await)?;

        txn.with_bearer(async |token| self.bootstrap.seal_response(token, hash, &key).await)
            .await
            .map(|(nonce, ciphertext)| crate::replication::encrypted_body(nonce, ciphertext).into())
    }

    pub(crate) fn rpc(&self) -> &dyn crate::gateway::RpcGateway {
        self.gateway.as_ref()
    }

    pub(crate) fn route_locally(&self, target: &mut Link) -> bool {
        let Some(host) = target.host() else {
            return true;
        };

        let port = |host: &pathlink::Host| {
            host.port().unwrap_or(match host.protocol() {
                pathlink::Protocol::HTTP => 80,
                pathlink::Protocol::HTTPS => 443,
            })
        };

        if self.local_origins.iter().any(|origin| {
            origin.address() == host.address()
                && origin.protocol() == host.protocol()
                && port(origin) == port(host)
        }) {
            *target = target.path().clone().into();
            true
        } else {
            false
        }
    }

    pub(crate) async fn dispatch(
        &self,
        txn: &crate::TxnHandle,
        target: &Link,
        method: Method,
        body: Option<crate::State>,
    ) -> TCResult<crate::State> {
        txn.check_active()?;
        with_root!(self, target, root, namespace => root.clone()
            .dispatch(txn, target, method, body, namespace).await)
        .map_err(|error| txn.storage_error(error))
    }

    pub(crate) async fn decide(
        &self,
        txn: &crate::TxnHandle,
        target: &Link,
        outcome: crate::TransactionOutcome,
    ) -> TCResult<()> {
        with_root!(self, target, root => root.clone()
            .decide_exact(txn, &target.path()[1..], outcome).await)
    }

    pub(crate) async fn resolve_class(
        &self,
        txn: &crate::TxnHandle,
        identity: &Link,
    ) -> TCResult<(Arc<tc_state::ClassDef>, Arc<crate::txn::DependencyScope>)> {
        use crate::cluster::DirItem;

        let path = crate::uri::validate_identity(identity, "class")?;
        let class = self
            .classes
            .clone()
            .lookup_item(txn, path)
            .await?
            .ok_or_else(|| TCError::not_found(identity.to_string()))?;

        let class = class.state();
        Ok((Arc::clone(class.definition()), Arc::clone(class.scope())))
    }

    async fn finalize(&self, cutoff: &TxnId) -> TCResult<()> {
        self.libraries.finalize(cutoff).await?;
        self.classes.finalize(cutoff).await?;
        self.services.finalize(cutoff).await
    }
}

#[derive(Clone)]
pub struct Kernel {
    txn_server: TxnServer,
    drain: std::sync::Arc<super::drain::Drain>,
    inner: std::sync::Arc<super::KernelInner>,
    bootstrap_ready: Arc<std::sync::atomic::AtomicBool>,
    #[cfg(feature = "http-client")]
    bootstrap_slot: Arc<tokio::sync::Semaphore>,
}

impl Kernel {
    /// Open the native host once for either a network listener or an embedder.
    pub async fn open(
        options: KernelOptions<'_>,
        auth_policy: Option<AuthPolicy>,
    ) -> TCResult<Self> {
        let keys = crate::replication::parse_psk_keys(options.psk_keys)?;
        let resources = crate::HostResources::new(options.limits)?;

        let storage = crate::HostStorage::new(&resources.limits().storage);
        let workspace = storage.workspace(options.workspace)?;
        let application_roots = storage.application_roots(options.data_dir).await?;
        let protocol = workspace
            .load_or_create_protocol_authority(options.host_id, crate::uri::HOST_ROOT.parse()?)
            .await?;

        let services = HostServices {
            application_roots,
            gateway: options.gateway,
            local_origins: options.local_origins,
            resources,
            protocol,
            auth_policy,
            actors: options.actors,
            psk_keys: keys,
            bootstrap_required: options.bootstrap_required,
        };

        Self::new(services, workspace).await
    }

    /// Recover a host from prepared services and start transaction expiry.
    pub async fn new(services: HostServices, workspace: crate::Workspace) -> TCResult<Self> {
        let bootstrap_ready = !services.bootstrap_required;
        let (inner, txn_server, bootstrap_txn) = KernelInner::load(services, workspace).await?;
        let kernel = Self {
            txn_server,
            drain: std::sync::Arc::new(super::drain::Drain::new()),
            inner: Arc::new(inner),
            #[cfg(feature = "http-client")]
            bootstrap_slot: Arc::new(tokio::sync::Semaphore::new(1)),
            bootstrap_ready: Arc::new(std::sync::atomic::AtomicBool::new(bootstrap_ready)),
        };

        let server = &kernel.txn_server;
        let inner = &kernel.inner;
        let bind = |id| server.bind_recovery(id, Arc::clone(inner));
        inner.services.recover(bootstrap_txn, bind).await?;

        kernel.txn_server.finish_recovery().await?;

        let finalizer = std::sync::Arc::clone(&kernel.inner);
        kernel
            .txn_server
            .start_expiry(&tokio::runtime::Handle::current(), move |cutoff| {
                let finalizer = std::sync::Arc::clone(&finalizer);
                async move { finalizer.finalize(&cutoff).await }
            });

        Ok(kernel)
    }

    /// Permanently withdraw readiness and reject new request admission.
    pub fn begin_shutdown(&self) {
        self.drain.begin(|| self.deadline());
    }

    pub(crate) fn fatal_recovery(&self, error: impl std::fmt::Display) -> ! {
        self.begin_shutdown();
        self.txn_server
            .fatal_recovery(format_args!("transaction recovery required: {error}"))
    }

    /// Drain admitted requests and join finalization before dropping the runtime.
    /// This does not force unexpired transactions into canonical storage. An active
    /// finalization is never cancelled; the caller must keep polling this future.
    /// Concurrent calls and a replacement waiter after cancellation are supported.
    pub async fn shutdown(&self) {
        self.begin_shutdown();
        self.txn_server.revoke_results();
        self.drain.wait().await;
        self.txn_server.stop_expiry().await;
    }

    #[cfg(feature = "http-server")]
    pub(crate) async fn shutdown_started(&self) -> crate::Deadline {
        self.drain.stopped().await
    }

    #[cfg(feature = "http-client")]
    pub async fn bootstrap_seed(
        &self,
        seed: &str,
        self_endpoint: String,
    ) -> TCResult<std::collections::BTreeSet<String>> {
        let attempt = self.admit_bootstrap(seed, self_endpoint).await?;
        let mut peers = self.inner.classes.bootstrap(&attempt).await?;
        peers.extend(self.inner.libraries.bootstrap(&attempt).await?);
        peers.extend(self.inner.services.bootstrap(&attempt).await?);
        self.bootstrap_ready
            .store(true, std::sync::atomic::Ordering::Release);
        Ok(peers)
    }

    #[cfg(feature = "http-client")]
    async fn admit_bootstrap(
        &self,
        seed: &str,
        endpoint: String,
    ) -> TCResult<Arc<crate::cluster::Bootstrap>> {
        // A seed can call back with a signed decision. Never occupy the inbound
        // capacity needed to receive it, even on a host with a single request slot.
        let slot = self
            .deadline()
            .wait(Arc::clone(&self.bootstrap_slot).acquire_owned())
            .await?
            .expect("bootstrap semaphore remains open");

        let request = self.drain.admit()?;
        let identity = self.inner.bootstrap.self_identity(endpoint)?;
        Ok(Arc::new(crate::cluster::Bootstrap::new(
            self.clone(),
            seed,
            identity,
            slot,
            request,
        )))
    }

    #[cfg(feature = "http-client")]
    pub(crate) async fn bootstrap_txn(
        &self,
        attempt: &Arc<crate::cluster::Bootstrap>,
    ) -> TCResult<(crate::TxnHandle, Arc<crate::auth::SignedToken>)> {
        self.drain.check_running()?;
        let deadline = self.deadline();
        let txn = self
            .txn_server
            .bind_new(None, Arc::clone(&self.inner), deadline, attempt)
            .await?;

        let owner = txn.claim_owner()?;
        Ok((txn, owner))
    }

    #[cfg(feature = "http-client")]
    pub(crate) async fn bootstrap_child(
        &self,
        seed: &str,
        txn: &crate::TxnHandle,
        resource: &pathlink::Link,
        identity: &Replica,
        owner: &crate::auth::SignedToken,
    ) -> TCResult<(Replica, AuthContext, [u8; 32])> {
        crate::replication::bootstrap_seed(
            seed,
            txn,
            resource,
            identity,
            owner,
            &self.inner.bootstrap,
        )
        .await
    }

    #[cfg(feature = "http-client")]
    pub(crate) async fn install_seed_item(
        &self,
        txn: &crate::TxnHandle,
        namespace: &Link,
        identity: Link,
        value: Scalar,
    ) -> TCResult<()> {
        let authority = self.txn_server.protocol_authority();
        let actor = authority.actor_id().to_string();
        let txn = txn.with_auth_context(crate::auth::AuthContext::new(actor.clone()).with_claim(
            authority.host().to_string(),
            actor,
            crate::Claim::new(identity.clone(), umask::USER_WRITE),
        ));

        let body = match value {
            Scalar::Value(Value::Bytes(bytes)) => crate::wasm_installation(bytes)?,
            value => crate::Definition(identity, value).into(),
        };

        self.inner
            .dispatch(&txn, namespace, Method::Put, Some(body))
            .await
            .map(drop)
    }

    pub(super) async fn execute(
        &self,
        target: &KernelTarget,
        txn: crate::TxnHandle,
        method: Method,
        body: Option<crate::State>,
    ) -> TCResult<crate::State> {
        let txn = if method == Method::Get {
            txn.read_only()
        } else {
            txn
        };

        match target {
            KernelTarget::Application(application) => {
                self.inner.dispatch(&txn, application, method, body).await
            }
            KernelTarget::State(path) => {
                let handler = tc_ir::Route::route(&self.inner.state, path)
                    .ok_or_else(|| TCError::not_found("/state"))?;

                invoke_handler(handler, &txn, method, body).await
            }
            KernelTarget::AuthContext => {
                if method != Method::Get {
                    return Err(tc_error::TCError::method_not_allowed(
                        method.as_str(),
                        crate::uri::HOST_AUTH_CONTEXT,
                    ));
                }

                crate::host::auth_context(&txn)
            }
            KernelTarget::Host => {
                if method != Method::Get {
                    return Err(TCError::method_not_allowed(method, crate::uri::HOST_ROOT));
                }
                let body = body.ok_or_else(|| TCError::bad_request("GET /host requires a body"))?;
                self.inner.bootstrap(&txn, body).await
            }
        }
    }

    /// Start the host request deadline before reading transport metadata.
    pub fn deadline(&self) -> crate::Deadline {
        self.txn_server.resources().deadline()
    }

    pub(crate) async fn admit_body(
        &self,
        installation: Option<pathlink::Label>,
        exact: Option<usize>,
        deadline: crate::Deadline,
    ) -> TCResult<(usize, Option<tokio::sync::OwnedSemaphorePermit>)> {
        let resources = self.txn_server.resources();
        let ingress = &resources.limits().ingress;
        let limit = match installation {
            None => ingress.request_body_bytes,
            Some(root) if root == pathlink::label("lib") => ingress
                .application_body_bytes
                .min(resources.application_capacity()),
            Some(_) => crate::literal::MAX_DEFINITION_BYTES.min(resources.application_capacity()),
        };

        let bytes = exact.unwrap_or(limit);
        if bytes > limit {
            return Err(crate::literal::body_too_large(limit));
        }

        let permit = if installation.is_none() {
            None
        } else {
            Some(resources.admit_application_bytes(bytes, deadline).await?)
        };

        Ok((bytes, permit))
    }

    /// Hold request capacity and shutdown ownership during projection.
    #[cfg(any(feature = "http-server", test))]
    pub(crate) async fn admit_projection(
        &self,
        deadline: crate::Deadline,
    ) -> TCResult<super::ResponsePermit> {
        let request = self.drain.admit()?;
        let permit = self.txn_server.resources().admit_request(deadline).await?;
        Ok(super::ResponsePermit::new(
            &self.txn_server,
            None,
            super::ResponseDeadline::new(Arc::clone(&self.drain), deadline, None),
            Arc::new((permit, request)),
        ))
    }

    #[cfg(any(feature = "http-server", test))]
    pub(crate) fn resources(&self) -> &crate::HostResources {
        self.txn_server.resources()
    }

    pub fn is_ready(&self) -> bool {
        !self.drain.is_stopping()
            && self.txn_server.is_ready()
            && self
                .bootstrap_ready
                .load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn health(&self) -> TCResult<Scalar> {
        if !self.is_ready() {
            return Err(TCError::new(
                tc_error::ErrorKind::Unavailable,
                "host is not ready",
            ));
        }

        let metrics = self.txn_server.resources().metrics();
        Ok(Scalar::Map(Map::from_iter([
            (pathlink::label("status").into(), Value::from("ok").into()),
            (pathlink::label("resources").into(), metrics),
        ])))
    }

    #[cfg(feature = "http-server")]
    pub(crate) fn public_key(&self, actor_id: &str) -> TCResult<Scalar> {
        let key = self
            .inner
            .actors
            .public_key(actor_id)
            .ok_or_else(|| TCError::not_found(actor_id))?;

        Ok(Value::from(base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            key.to_bytes(),
        ))
        .into())
    }

    /// Admit a request within the remaining transport and host deadlines.
    pub(crate) async fn begin_request_at(
        &self,
        deadline: crate::Deadline,
        method: Method,
        raw_path: &str,
        bearer: Option<String>,
    ) -> TCResult<Box<super::request::BoundRequest>> {
        let deadline = crate::Deadline::at(deadline.instant().min(self.deadline().instant()));
        deadline.check()?;
        let request = self.drain.admit()?;
        let (path, txn_id) = crate::uri::split_path_and_txn_id(raw_path)?;
        let link: pathlink::Link = path
            .parse()
            .map_err(|error| TCError::bad_request(format!("invalid request target: {error}")))?;

        if link.host().is_some() {
            return Err(TCError::bad_request(
                "local requests require a host-relative path",
            ));
        }

        let target = match link.path().first().map(|root| root.as_str()) {
            _ if crate::uri::application_root(&link).is_some() => KernelTarget::Application(link),
            _ if crate::uri::is_auth_context(&link) => KernelTarget::AuthContext,
            _ if path == crate::uri::HOST_ROOT => KernelTarget::Host,
            Some("state") => KernelTarget::State(link.path()[1..].into()),
            _ => return Err(TCError::not_found(link.to_string())),
        };

        let server = &self.txn_server;
        let resources = server.resources();
        let (permit, reserve) = if txn_id.is_some()
            && bearer.is_some()
            && matches!(target, KernelTarget::Application(_))
            && matches!(method, Method::Put | Method::Delete)
        {
            resources.admit_decision_request(deadline).await?
        } else {
            (resources.admit_request(deadline).await?, false)
        };

        let token = match bearer {
            Some(bearer) => Some(
                deadline
                    .wait(self.inner.verify_bearer(bearer))
                    .await?
                    .map_err(|_| tc_error::TCError::unauthorized("invalid bearer token"))?,
            ),
            None => None,
        };

        let inner = Arc::clone(&self.inner);
        let seed = matches!(target, KernelTarget::Host) && token.is_none();
        let (txn, admission) = match txn_id {
            Some(id) if seed => (
                server.bind_seed(id, inner, deadline)?,
                Arc::new((permit, request)),
            ),
            Some(id) => {
                server
                    .bind_existing(id, token, inner, deadline, async move |locked| {
                        let permit = if reserve && !locked {
                            drop(permit);
                            resources.admit_request(deadline).await?
                        } else {
                            permit
                        };

                        Ok(Arc::new((permit, request)))
                    })
                    .await?
            }
            None if seed => {
                return Err(TCError::bad_request(
                    "GET /host bootstrap requires the original txn_id",
                ));
            }
            None => {
                let admission = Arc::new((permit, request));
                (
                    server.bind_new(token, inner, deadline, &admission).await?,
                    admission,
                )
            }
        };

        let deadline = super::ResponseDeadline::new(
            Arc::clone(&self.drain),
            txn.deadline(),
            Some(txn.expiry_deadline()),
        );

        let admission = super::ResponsePermit::new(server, Some(txn.id()), deadline, admission);

        Ok(Box::new(super::request::BoundRequest::new(
            self.clone(),
            method,
            target,
            txn,
            admission,
        )))
    }
}

pub(crate) async fn invoke_handler<'handler, 'txn>(
    handler: Box<dyn Handler<'handler, crate::State> + 'handler>,
    txn: &'txn crate::TxnHandle,
    method: Method,
    body: Option<crate::State>,
) -> TCResult<crate::State>
where
    'txn: 'handler,
{
    match method {
        Method::Get => {
            handler
                .get()
                .ok_or_else(|| TCError::method_not_allowed(method, "native handler"))?(
                txn,
                scalar_body(body)?,
            )
            .await
        }
        Method::Put => {
            txn.check_write()?;
            let (key, value) = put_body(body)?;
            handler
                .put()
                .ok_or_else(|| TCError::method_not_allowed(method, "native handler"))?(
                txn, key, value,
            )
            .await?;
            Ok(crate::State::default())
        }
        Method::Post => {
            let Some(tc_state::State::Map(params)) = body else {
                return Err(TCError::bad_request("POST route requires a map request"));
            };

            handler
                .post()
                .ok_or_else(|| TCError::method_not_allowed(method, "native handler"))?(
                txn, params
            )
            .await
        }
        Method::Delete => {
            txn.check_write()?;
            handler
                .delete()
                .ok_or_else(|| TCError::method_not_allowed(method, "native handler"))?(
                txn,
                scalar_body(body)?,
            )
            .await?;
            Ok(crate::State::default())
        }
    }
}

#[cfg(test)]
#[path = "../../tests/support/kernel.rs"]
pub(crate) mod tests;

fn scalar_body(body: Option<crate::State>) -> TCResult<Scalar> {
    Scalar::try_cast_from(body.unwrap_or_default(), |_| {
        TCError::bad_request("expected a scalar request")
    })
}

fn put_body(body: Option<crate::State>) -> TCResult<(Scalar, crate::State)> {
    let Some(tc_state::State::Tuple(mut values)) = body else {
        return Err(tc_error::TCError::bad_request(
            "PUT route requires a [key, value] tuple",
        ));
    };

    if values.len() != 2 {
        return Err(tc_error::TCError::bad_request(
            "PUT route requires a [key, value] tuple",
        ));
    }
    let value = values.pop().expect("tuple length checked");
    let key = scalar_body(Some(values.pop().expect("tuple length checked")))?;
    Ok((key, value))
}
