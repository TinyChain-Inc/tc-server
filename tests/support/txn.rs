use std::{
    str::FromStr,
    sync::Arc,
    time::{Duration, SystemTime},
};

use tc_collection::StorageContext;
use tc_ir::{NetworkTime, TxnId};
use umask::Mode;

use super::token::Authority;
use super::*;
use crate::{
    Claim,
    auth::{Actor, RjwtTokenVerifier, SignedToken, Token},
};

impl TxnHandle {
    pub(crate) fn claimed_paths(&self) -> std::collections::BTreeSet<pathlink::PathBuf> {
        self.test_authority()
            .map(|claims| claims.claimed_paths())
            .unwrap_or_default()
    }
}

pub(crate) async fn test_txn(host_id: &str) -> TxnHandle {
    let kernel = test_kernel(host_id).await;
    kernel.test_txn().await
}

pub(crate) async fn test_kernel(host_id: &str) -> crate::Kernel {
    test_kernel_with(
        host_id,
        std::time::Duration::from_secs(3),
        test_workspace(host_id),
    )
    .await
}

pub(crate) async fn test_kernel_with(
    host_id: &str,
    ttl: std::time::Duration,
    workspace: crate::Workspace,
) -> crate::Kernel {
    test_kernel_with_limits(
        host_id,
        workspace,
        crate::HostLimits {
            transaction_ttl: ttl,
            ..Default::default()
        },
    )
    .await
}

pub(crate) async fn test_kernel_with_limits(
    host_id: &str,
    workspace: crate::Workspace,
    limits: crate::HostLimits,
) -> crate::Kernel {
    let authority = workspace
        .load_or_create_protocol_authority(
            &host_id.parse().expect("test host ID"),
            crate::uri::HOST_ROOT.parse().expect("host root"),
        )
        .await
        .expect("test protocol authority");

    let storage = crate::HostStorage::new(&crate::HostLimits::default().storage);
    let application_roots = storage
        .application_roots(test_path(&format!("apps-{host_id}")))
        .await
        .expect("test application roots");

    let resources = crate::HostResources::new(limits).unwrap();
    let actors = crate::auth::KeyringActorResolver::default();

    crate::Kernel::new(
        crate::HostServices {
            application_roots,
            gateway: std::sync::Arc::new(crate::LocalGateway),
            local_origins: Vec::new(),
            resources,
            protocol: authority,
            auth_policy: None,
            actors,
            psk_keys: Vec::new(),
            bootstrap_required: false,
        },
        workspace,
    )
    .await
    .expect("construct test kernel")
}

pub(crate) fn test_path(name: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "tc-{name}-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ))
}

pub(crate) fn test_workspace(name: &str) -> crate::Workspace {
    crate::HostStorage::new(&crate::HostLimits::default().storage)
        .workspace(test_path(&format!("txn-{name}")))
        .expect("test workspace")
}

fn current_txn_id(nonce: u16) -> TxnId {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system time")
        .as_nanos() as u64;
    TxnId::from_parts(NetworkTime::from_nanos(now), nonce)
}

#[tokio::test]
async fn binding_inherits_the_transport_deadline() {
    let kernel = test_kernel("deadline-restriction").await;
    let deadline = crate::Deadline::after(Duration::from_secs(1));
    let request = kernel
        .begin_request_at(deadline, tc_ir::Method::Get, "/state", None)
        .await
        .unwrap();

    assert_eq!(request.txn().deadline().instant(), deadline.instant());
}

#[tokio::test]
async fn cluster_claims_are_request_local_and_deterministic() {
    let root =
        std::env::temp_dir().join(format!("tc-txn-resource-enlistment-{}", std::process::id()));
    std::fs::create_dir_all(&root).expect("workspace root");
    let first: pathlink::PathBuf = "/lib".parse().expect("path");
    let second: pathlink::PathBuf = "/class".parse().expect("path");
    let workspace = crate::HostStorage::new(&crate::HostLimits::default().storage)
        .workspace(&root)
        .expect("workspace");
    let kernel = test_kernel_with(
        "resource-enlistment",
        std::time::Duration::from_secs(3),
        workspace.clone(),
    )
    .await;
    let txn = kernel.test_txn().await;
    assert!(!txn.has_claims(), "allocation must be ownerless");

    kernel
        .test_libraries()
        .claim(&txn)
        .await
        .expect("first claim");
    kernel
        .test_classes()
        .claim(&txn)
        .await
        .expect("second claim");
    kernel
        .test_libraries()
        .claim(&txn)
        .await
        .expect("idempotent claim");

    assert!(txn.has_claims(), "first cluster must claim ownership");

    let resources = txn
        .claimed_paths()
        .into_iter()
        .map(|path| path.to_string())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        resources,
        std::collections::BTreeSet::from([first.to_string(), second.to_string()])
    );

    assert!(!txn.is_locked(), "claiming does not select a decision");
    let ids = workspace.transaction_ids().await.expect("transaction IDs");
    assert!(
        ids.is_empty(),
        "application claims must not create workspaces"
    );
    std::fs::remove_dir_all(root).expect("remove workspace root");
}

#[tokio::test]
async fn workspace_cleanup_removes_every_transaction_child_together() {
    let workspace = test_workspace("cleanup");
    // Allow durable ID publication to finish before the transaction expires.
    let kernel = test_kernel_with(
        "workspace-cleanup-test",
        Duration::from_secs(1),
        workspace.clone(),
    )
    .await;

    let txn = kernel.test_txn().await;
    assert!(!workspace.has_transaction(txn.id()).await.unwrap());
    let first = txn.create_dir().await.unwrap();
    let second = txn.clone().create_dir().await.unwrap();
    assert_ne!(first.read().await.path(), second.read().await.path());

    assert!(
        workspace
            .has_transaction(txn.id())
            .await
            .expect("transaction exists")
    );

    let txn_id = txn.id();
    let server = kernel.test_txn_server();
    assert!(server.contains(&txn_id));
    drop(txn);
    tokio::time::timeout(Duration::from_secs(10), async {
        while server.contains(&txn_id) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("expiry worker must retire the abandoned transaction");

    assert!(
        !workspace
            .has_transaction(txn_id)
            .await
            .expect("transaction removed")
    );
}

fn signed_claim_chain(actor: &Actor, claims: impl IntoIterator<Item = Claim>) -> SignedToken {
    let host = pathlink::Link::from_str(crate::uri::HOST_ROOT).expect("host link");
    let now = SystemTime::now();
    let mut claims = claims.into_iter();
    let first = claims.next().expect("nonempty claim chain");
    let token = Token::new(
        host.clone(),
        now,
        Duration::from_secs(30),
        actor.id().clone(),
        crate::auth::wire_claim(first),
    )
    .expect("valid token time");

    claims.fold(
        actor.sign_token(token).expect("signed token"),
        |token, claim| {
            actor
                .consume_and_sign(token, host.clone(), crate::auth::wire_claim(claim), now)
                .expect("extend signed token")
        },
    )
}

fn claim(path: &str) -> Claim {
    Claim::new(
        pathlink::Link::from_str(path).expect("claim link"),
        umask::USER_EXEC,
    )
}

fn authority_error(txn_id: TxnId, token: &SignedToken) -> tc_error::TCError {
    match Authority::parse(txn_id, Arc::new(token.clone())) {
        Ok(_) => panic!("invalid protocol claims must fail"),
        Err(error) => error,
    }
}

#[tokio::test]
async fn mints_host_signed_bearer_token_for_unauthenticated_txn() {
    let kernel = test_kernel("test-host").await;
    let server = kernel.test_txn_server();
    let handle = kernel.test_txn().await;
    assert!(!handle.has_claims(), "allocation must be ownerless");

    kernel
        .test_libraries()
        .claim(&handle)
        .await
        .expect("first cluster claims transaction ownership");

    let bearer = handle.test_bearer();
    assert!(!handle.is_locked());
    let keyring = crate::auth::KeyringActorResolver::default();
    keyring
        .insert(
            server.protocol_authority().host().clone(),
            Actor::with_verifying_key(
                server.protocol_authority().actor_id().to_string(),
                server.protocol_authority().verifying_key(),
            ),
        )
        .expect("unique protocol actor");
    let verifier = RjwtTokenVerifier::new(std::sync::Arc::new(keyring));
    let ctx = verifier
        .verify(bearer)
        .await
        .expect("host-signed protocol token verifies");

    let claims = Authority::parse(
        handle.id(),
        Arc::clone(ctx.signed().expect("verified signed token")),
    )
    .expect("protocol claims");

    assert_eq!(
        claims.owner.as_deref(),
        Some(&(
            server.protocol_authority().host().clone(),
            server.protocol_authority().actor_id().to_string(),
        ))
    );
}

#[tokio::test]
async fn automatic_rollback_requires_ownership_but_not_successful_mutation() {
    let kernel = test_kernel("automatic-rollback").await;
    let owner = kernel.test_txn().await;
    assert!(
        owner
            .lock_coordinator(TransactionOutcome::Rollback)
            .unwrap()
            .is_none()
    );

    assert!(!owner.is_locked());

    kernel.test_libraries().claim(&owner).await.unwrap();
    assert!(!owner.is_locked());
    let successful = kernel.test_txn().await;
    kernel.test_libraries().claim(&successful).await.unwrap();
    assert!(
        successful
            .lock_coordinator(TransactionOutcome::Commit)
            .unwrap()
            .is_some(),
        "successful owner execution can commit without a separate mutation flag"
    );

    let participant = kernel.test_txn().await;
    let actor = Actor::new("other-owner".into(), rjwt::AlgKind::Falcon512).unwrap();
    let resource = owner.claimed_paths().into_iter().next().unwrap();
    let token = signed_claim_chain(
        &actor,
        [
            Claim::new(
                crate::uri::transaction_path(participant.id()).into(),
                umask::USER_EXEC,
            ),
            Claim::new(resource.clone().into(), umask::USER_EXEC),
        ],
    );

    let participant = participant.with_signed_token(token).unwrap();
    assert!(
        participant
            .lock_coordinator(TransactionOutcome::Rollback)
            .unwrap()
            .is_none(),
        "a participant must report the error to its owner"
    );

    assert!(!participant.is_locked());

    assert_eq!(
        owner
            .lock_coordinator(TransactionOutcome::Rollback)
            .unwrap(),
        Some(resource)
    );

    assert!(owner.is_locked());
    assert!(
        owner
            .lock_coordinator(TransactionOutcome::Rollback)
            .unwrap()
            .is_none(),
        "automatic failure handling must not repeat a decision"
    );

    kernel.shutdown().await;
}

#[test]
fn dependency_permissions_are_scoped_to_an_exact_application_and_method() {
    use tc_error::ErrorKind;
    use tc_ir::{Method, OpRef, Scalar, Subject, TCRef};

    let members = [
        "/lib/test/math/1.0.0/add",
        "/lib/test/math/1.0.1",
        "https://example.com/lib/test/math/1.0.0",
        "/state/scalar/number",
    ]
    .map(|path| {
        Scalar::from(TCRef::Op(OpRef::Get((
            Subject::Link(path.parse().unwrap()),
            Scalar::default(),
        ))))
    });

    let scope = DependencyScope::new("/service/test/app/1.0.0".parse().unwrap(), &members);
    let authorize = |path: &str, method| scope.authorize(&path.parse().unwrap(), method, None);
    for (target, identity) in [
        ("/lib/test/math/1.0.0", "/lib/test/math/1.0.0"),
        ("/lib/test/math/1.0.0/op/2.0.0", "/lib/test/math/1.0.0"),
        (
            "https://example.com/lib/test/math/1.0.0/add",
            "https://example.com/lib/test/math/1.0.0",
        ),
    ] {
        assert_eq!(authorize(target, Method::Get).unwrap(), identity);
        assert_eq!(
            authorize(target, Method::Post).unwrap_err().code(),
            ErrorKind::Unauthorized
        );
    }

    for path in [
        "/lib/test/math/1.0.0-beta/add",
        "/lib/test/math/1.0.2",
        "https://example.org/lib/test/math/1.0.0",
    ] {
        assert_eq!(
            authorize(path, Method::Get).unwrap_err().code(),
            ErrorKind::Unauthorized
        );
    }

    assert_eq!(
        authorize("/state/scalar/number", Method::Get)
            .unwrap_err()
            .code(),
        ErrorKind::BadRequest
    );

    assert_eq!(
        authorize("/lib/test/math/1.0.0", Method::Delete)
            .unwrap_err()
            .code(),
        ErrorKind::BadRequest
    );
}

#[tokio::test]
async fn only_the_local_auth_context_is_an_application_host_dependency() {
    use tc_state::Gateway;

    let kernel = test_kernel("host-dependency").await;
    let scope = DependencyScope::new("/lib/test/app/1.0.0".parse().unwrap(), []);
    let caller = kernel.test_txn().await.with_claims(vec![]);
    let txn = caller
        .clone()
        .for_application(Arc::new(scope), tc_ir::Method::Post);

    let get = |path: &str| txn.get(path.parse().unwrap(), tc_ir::Scalar::default());
    assert!(matches!(
        get("/host/auth/context").await,
        Ok(crate::State::Map(_))
    ));

    for path in ["/host", "/host/auth/context/extra", "/host/metrics"] {
        assert_eq!(
            get(path).await.unwrap_err().code(),
            tc_error::ErrorKind::NotFound
        );
    }

    for path in [
        "https://example.com/host/auth/context",
        "https://example.com/lib/test/app/1.0.0/read",
        "/lib/test/app/1.0.0-beta/read",
    ] {
        assert_eq!(
            get(path).await.unwrap_err().code(),
            tc_error::ErrorKind::Unauthorized
        );
    }

    kernel.shutdown().await;
}

#[tokio::test]
async fn read_only_scope_is_signed_and_branch_local() {
    use pathlink::{Link, PathLabel, path_label};

    const TARGET: PathLabel = path_label(&["service", "test", "read-only", "1.0.0"]);
    let kernel = test_kernel("read-only-branch").await;
    let owner = kernel.test_txn().await;
    kernel.test_libraries().claim(&owner).await.unwrap();
    owner.check_write().unwrap();

    let read = owner.clone().read_only();
    assert_eq!(
        read.check_write().unwrap_err().code(),
        tc_error::ErrorKind::Unauthorized
    );

    let branch = read
        .branch()
        .grant_claim(Claim::new(
            TARGET.into(),
            umask::USER_READ | umask::USER_WRITE,
        ))
        .unwrap();

    let claims = branch.test_authority().unwrap();
    assert!(claims.read_only);
    assert!(
        claims.leader(Link::from(TARGET).path()).is_none(),
        "delegated permission does not select the destination leader"
    );

    assert!(!owner.test_authority().unwrap().read_only);
    assert!(
        owner
            .test_authority()
            .unwrap()
            .leader(Link::from(TARGET).path())
            .is_none()
    );

    owner.check_write().unwrap();
    assert_eq!(
        branch.check_write().unwrap_err().code(),
        tc_error::ErrorKind::Unauthorized
    );

    let peer = Actor::new("read-only-peer".into(), rjwt::AlgKind::Falcon512).unwrap();
    let txn = Claim::new(
        crate::uri::transaction_path(owner.id()).into(),
        umask::USER_EXEC,
    );

    let signed = signed_claim_chain(
        &peer,
        [
            txn.clone(),
            Claim::new(TARGET.into(), umask::USER_EXEC),
            Claim::new(txn.link, umask::USER_READ),
        ],
    );

    let context = crate::auth::AuthContext::new(peer.id().clone()).with_signed(signed);
    let inbound = kernel
        .test_bind(Some(owner.id()), Some(&context))
        .await
        .unwrap();

    assert_eq!(
        inbound.check_write().unwrap_err().code(),
        tc_error::ErrorKind::Unauthorized
    );

    assert_eq!(
        inbound.branch().check_write().unwrap_err().code(),
        tc_error::ErrorKind::Unauthorized
    );

    assert!(
        inbound
            .lock_coordinator(TransactionOutcome::Commit)
            .unwrap()
            .is_none()
    );

    kernel.shutdown().await;
}

#[tokio::test]
async fn a_leaf_decision_needs_no_additional_ancestry() {
    let mut limits = crate::HostLimits::default();
    limits.execution.max_execution_depth = 1;
    let kernel =
        test_kernel_with_limits("leaf-decision", test_workspace("leaf-decision"), limits).await;

    let txn = kernel.test_txn().await;
    let root = kernel.test_libraries();
    let leaf = kernel.test_classes();
    let (caller, call) = root.enter(&txn).await.unwrap();
    drop(leaf.enter(&txn.branch()).await.unwrap());
    caller
        .test_record_dependency(&leaf.path().clone().into())
        .unwrap();

    drop(call);

    txn.lock_coordinator(TransactionOutcome::Commit).unwrap();
    root.decide(&txn, TransactionOutcome::Commit).await.unwrap();
    kernel.shutdown().await;
}

#[tokio::test]
async fn decision_ancestry_is_outcome_bound_and_branch_local() {
    use pathlink::{PathBuf, PathLabel, path_label};

    const FIRST: PathLabel = path_label(&["service", "test", "first", "1.0.0"]);
    const SECOND: PathLabel = path_label(&["service", "test", "second", "1.0.0"]);
    let kernel = test_kernel("decision-branches").await;
    let owner = kernel.test_txn().await;
    kernel.test_libraries().claim(&owner).await.unwrap();
    let coordinator = owner
        .lock_coordinator(TransactionOutcome::Commit)
        .unwrap()
        .unwrap();

    assert_eq!(owner.decision(), Some(TransactionOutcome::Commit));
    assert_eq!(
        owner
            .lock_coordinator(TransactionOutcome::Rollback)
            .unwrap_err()
            .code(),
        tc_error::ErrorKind::Conflict
    );

    let root = owner
        .decision_branch(&coordinator, TransactionOutcome::Commit)
        .unwrap();

    let first_path = PathBuf::from(FIRST);
    let second_path = PathBuf::from(SECOND);
    let first = root
        .decision_branch(&first_path, TransactionOutcome::Commit)
        .unwrap();

    let sibling = root
        .decision_branch(&second_path, TransactionOutcome::Commit)
        .unwrap();

    let authority = kernel.test_txn_server().protocol_authority();
    let principal = (authority.host().clone(), authority.actor_id().to_string());

    for branch in [&root, &first, &sibling] {
        assert!(branch.decision_visited(&coordinator, &principal));
    }

    assert!(first.decision_visited(&first_path, &principal));
    assert!(!first.decision_visited(&second_path, &principal));
    assert!(sibling.decision_visited(&second_path, &principal));
    assert!(!sibling.decision_visited(&first_path, &principal));

    assert_eq!(
        first
            .decision_branch(&second_path, TransactionOutcome::Rollback)
            .unwrap_err()
            .code(),
        tc_error::ErrorKind::Conflict
    );

    assert_eq!(
        first
            .decision_branch(&first_path, TransactionOutcome::Commit)
            .unwrap_err()
            .code(),
        tc_error::ErrorKind::BadRequest
    );

    let child = first
        .decision_branch(&second_path, TransactionOutcome::Commit)
        .unwrap();

    assert!(child.decision_visited(&second_path, &principal));
    assert!(!first.decision_visited(&second_path, &principal));
    assert!(!owner.decision_visited(&coordinator, &principal));

    let rollback = kernel.test_txn().await;
    kernel.test_libraries().claim(&rollback).await.unwrap();
    rollback
        .lock_coordinator(TransactionOutcome::Rollback)
        .unwrap()
        .unwrap();

    assert_eq!(rollback.decision(), Some(TransactionOutcome::Rollback));
    assert_eq!(
        rollback
            .lock_coordinator(TransactionOutcome::Commit)
            .unwrap_err()
            .code(),
        tc_error::ErrorKind::Conflict
    );

    kernel.shutdown().await;
}

#[test]
fn malformed_read_scopes_and_decision_ancestry_are_rejected() {
    use pathlink::{PathLabel, path_label};

    const FIRST: PathLabel = path_label(&["service", "test", "first", "1.0.0"]);
    const SECOND: PathLabel = path_label(&["service", "test", "second", "1.0.0"]);
    let txn_id = current_txn_id(12);
    let actor = Actor::new("decision-authority".into(), rjwt::AlgKind::Falcon512).unwrap();
    let owner = Claim::new(
        crate::uri::transaction_path(txn_id).into(),
        umask::USER_EXEC,
    );

    let read = Claim::new(owner.link.clone(), umask::USER_READ);
    for early in [read.clone(), Claim::new(FIRST.into(), umask::USER_EXEC)] {
        let out_of_order = signed_claim_chain(&actor, [early.clone(), owner.clone()]);
        assert_eq!(
            authority_error(txn_id, &out_of_order).code(),
            tc_error::ErrorKind::BadRequest
        );

        let in_order = signed_claim_chain(&actor, [owner.clone(), early]);
        assert!(Authority::parse(txn_id, Arc::new(in_order)).is_ok());
    }

    let lock = Claim::new(owner.link.clone(), umask::USER_WRITE);
    let prefix = [
        owner,
        Claim::new(FIRST.into(), umask::USER_EXEC),
        lock.clone(),
    ];

    let cases = [
        (
            "authority after lock",
            vec![read],
            tc_error::ErrorKind::BadRequest,
        ),
        ("repeated lock", vec![lock], tc_error::ErrorKind::BadRequest),
        (
            "late leadership",
            vec![Claim::new(SECOND.into(), umask::USER_EXEC)],
            tc_error::ErrorKind::BadRequest,
        ),
        (
            "mixed outcomes",
            vec![
                Claim::new(FIRST.into(), umask::USER_WRITE),
                Claim::new(SECOND.into(), umask::USER_READ),
            ],
            tc_error::ErrorKind::Conflict,
        ),
        (
            "duplicate ancestor",
            vec![
                Claim::new(FIRST.into(), umask::USER_WRITE),
                Claim::new(FIRST.into(), umask::USER_WRITE),
            ],
            tc_error::ErrorKind::BadRequest,
        ),
    ];

    for (name, suffix, expected) in cases {
        let token = signed_claim_chain(&actor, prefix.clone().into_iter().chain(suffix));
        assert_eq!(authority_error(txn_id, &token).code(), expected, "{name}");
    }

    let token = signed_claim_chain(&actor, prefix);
    let ambiguous = actor
        .consume_and_sign(
            token,
            crate::uri::HOST_ROOT.parse().unwrap(),
            std::collections::BTreeMap::from([
                (FIRST.into(), u32::from(umask::USER_WRITE)),
                (SECOND.into(), u32::from(umask::USER_WRITE)),
            ]),
            SystemTime::now(),
        )
        .unwrap();

    assert_eq!(
        authority_error(txn_id, &ambiguous).code(),
        tc_error::ErrorKind::BadRequest
    );
}

#[tokio::test]
async fn preserves_an_append_only_claim_chain() {
    let handle = test_txn("test-host").await;
    let txn_id = handle.id();
    let actor = Actor::new("actor-a".to_string(), rjwt::AlgKind::Falcon512)
        .expect("generate Falcon-512 actor");

    let txn_claim = Claim::new(
        crate::uri::transaction_path(txn_id).into(),
        umask::USER_EXEC,
    );

    let signed = signed_claim_chain(&actor, [txn_claim.clone(), claim("/lib/auth")]);
    let updated = handle.with_signed_token(signed).expect("token accepted");
    assert!(updated.has_claims());
    handle
        .with_signed_token(signed_claim_chain(
            &actor,
            [txn_claim, claim("/lib/other"), claim("/lib/final")],
        ))
        .expect("later resource grants preserve the transaction owner");
}

#[tokio::test]
async fn coordinator_is_the_first_claimed_resource_not_the_first_sorted_path() {
    let handle = test_txn("claim-order").await;
    let txn_id = handle.id();
    let actor =
        Actor::new("actor-a".to_string(), rjwt::AlgKind::Falcon512).expect("generate actor");

    let signed = signed_claim_chain(
        &actor,
        [
            Claim::new(
                crate::uri::transaction_path(txn_id).into(),
                umask::USER_EXEC,
            ),
            claim("/service/z/1.0.0"),
            claim("/class/a/1.0.0"),
        ],
    );

    let claims = Authority::parse(txn_id, Arc::new(signed)).expect("transaction authority");
    assert_eq!(
        claims.coordinator.expect("coordinator").to_string(),
        "/service/z/1.0.0"
    );
}

#[tokio::test]
async fn rejects_ambiguous_owners_and_conflicting_leaders() {
    let txn_id = test_txn("ambiguous-claims").await.id();
    let actor =
        Actor::new("actor-a".to_string(), rjwt::AlgKind::Falcon512).expect("generate actor");

    let txn = Claim::new(
        crate::uri::transaction_path(txn_id).into(),
        umask::USER_EXEC,
    );

    let duplicate_owner = signed_claim_chain(&actor, [txn.clone(), txn.clone()]);
    assert!(
        authority_error(txn_id, &duplicate_owner)
            .message()
            .contains("multiple transaction owners")
    );

    let host = pathlink::Link::from_str(crate::uri::HOST_ROOT).expect("host link");
    let now = SystemTime::now();
    let grants = [txn.clone(), claim("/lib/a/1.0.0"), claim("/class/a/1.0.0")]
        .into_iter()
        .map(|claim| (claim.link.path().clone(), claim.mask.into()))
        .collect();
    let token = Token::new(
        host.clone(),
        now,
        Duration::from_secs(30),
        actor.id().clone(),
        grants,
    )
    .expect("valid token time");

    let ambiguous = actor.sign_token(token).expect("sign ambiguous claims");
    assert!(
        authority_error(txn_id, &ambiguous)
            .message()
            .contains("ambiguous")
    );

    let first = signed_claim_chain(&actor, [txn, claim("/lib/a/1.0.0")]);
    let other =
        Actor::new("actor-b".to_string(), rjwt::AlgKind::Falcon512).expect("generate other actor");

    let conflicting = other
        .consume_and_sign(
            first,
            host,
            crate::auth::wire_claim(claim("/lib/a/1.0.0")),
            now,
        )
        .expect("append conflicting leader");
    assert_eq!(
        authority_error(txn_id, &conflicting).code(),
        tc_error::ErrorKind::Conflict
    );
}

#[tokio::test]
async fn handle_construction_rejects_malformed_protocol_claims() {
    let kernel = test_kernel("constructor-claims").await;
    let unseen = current_txn_id(31);
    let actor = Actor::new("actor-a".to_string(), rjwt::AlgKind::Falcon512)
        .expect("generate Falcon-512 actor");

    let signed = signed_claim_chain(&actor, [claim("/lib/example-devco/a/1.0.0")]);
    let context = crate::auth::AuthContext::new(actor.id().clone()).with_signed(signed);

    let error = kernel
        .test_bind(Some(unseen), Some(&context))
        .await
        .expect_err("resource leadership before transaction ownership must be rejected");

    assert_eq!(error.code(), tc_error::ErrorKind::Unauthorized);
    assert!(!kernel.test_txn_server().contains(&unseen));

    let error = kernel.test_bind(None, Some(&context)).await.unwrap_err();
    assert_eq!(error.code(), tc_error::ErrorKind::BadRequest);
}

#[tokio::test]
async fn rejects_signed_token_for_different_transaction_id() {
    use std::time::{Duration, SystemTime};

    use rjwt::Actor;

    let handle = test_txn("test-host").await;
    let other_txn_id = TxnId::from_parts(NetworkTime::from_nanos(99), 1).with_trace([9; 32]);

    let host = pathlink::Link::from_str(crate::uri::HOST_ROOT).expect("host link");
    let actor = Actor::new("actor-a".to_string(), rjwt::AlgKind::Falcon512)
        .expect("generate Falcon-512 actor");

    let now = SystemTime::now();
    let token = Token::new(
        host,
        now,
        Duration::from_secs(30),
        actor.id().clone(),
        crate::auth::wire_claim(Claim::new(
            pathlink::Link::from(crate::uri::transaction_path(other_txn_id)),
            umask::USER_EXEC,
        )),
    )
    .expect("valid token time");

    let signed = actor.sign_token(token).expect("signed token");

    let err = handle
        .with_signed_token(signed)
        .expect_err("token for a different transaction must be rejected");
    assert!(err.message().contains("another transaction"));
}

#[tokio::test]
async fn unknown_txn_continuation_requires_authenticated_owner() {
    let kernel = test_kernel("test-host").await;
    let unknown = current_txn_id(7).with_trace([1; 32]);
    let rejected = kernel.test_bind(Some(unknown), None).await;
    assert!(rejected.is_err());

    let token = txn_token(unknown, "host-a", "owner-a", "/lib/test/a/1.0.0");
    let handle = kernel
        .test_bind(Some(unknown), Some(&token))
        .await
        .unwrap_or_else(|err| panic!("authenticated continuation rejected: {err:?}"));
    assert_eq!(
        handle.id(),
        unknown,
        "peer continuation must reuse the inbound txn ID"
    );
}

#[tokio::test]
async fn inbound_transaction_id_is_not_retraced() {
    let kernel = test_kernel("test-host").await;
    let server = kernel.test_txn_server();
    let inbound = current_txn_id(3);
    assert!(
        inbound.trace_bytes().iter().all(|byte| *byte == 0),
        "test fixture must exercise a zero-trace inbound ID"
    );

    let token = txn_token(inbound, "host-a", "owner-a", "/lib/test/a/1.0.0");
    let handle = kernel
        .test_bind(Some(inbound), Some(&token))
        .await
        .unwrap_or_else(|err| panic!("authenticated continuation rejected: {err:?}"));

    assert_eq!(
        handle.id(),
        inbound,
        "peer nodes must preserve the exact inbound transaction ID"
    );
    assert!(server.contains(&inbound));
}

#[tokio::test]
async fn attaches_structured_auth_context_to_txn_handle() {
    let handle = test_txn("test-host").await;

    let claim = Claim::new(
        pathlink::Link::from_str("/lib/example-devco/a/0.1.0").expect("claim link"),
        Mode::all(),
    );
    let mut token = crate::auth::AuthContext::new("http://127.0.0.1:8702::example-admin");
    token = token.with_claim(
        "http://127.0.0.1:8702".to_string(),
        "example-admin".to_string(),
        claim,
    );

    let handle = handle.with_auth_context(token);
    let auth = handle.auth_context().expect("auth context");
    assert_eq!(auth.principal, "http://127.0.0.1:8702::example-admin");
    assert_eq!(auth.claims.len(), 1);
    assert_eq!(
        auth.token_hosts(),
        vec!["http://127.0.0.1:8702".to_string()]
    );
}

#[test]
fn authentication_debug_redacts_signed_authority() {
    let txn_id = current_txn_id(11);
    let context = txn_token(
        txn_id,
        "host-redacted",
        "actor-redacted",
        "/lib/example/a/1.0.0",
    );
    let debug = format!("{context:?}");
    assert!(debug.contains("<redacted>"));
    assert!(
        !debug.contains("eyJ"),
        "debug output must not contain a JWT"
    );
}

fn txn_token(txn_id: TxnId, host: &str, actor: &str, component: &str) -> crate::auth::AuthContext {
    let signer =
        Actor::new(actor.to_string(), rjwt::AlgKind::Falcon512).expect("test transaction actor");

    let host_link: pathlink::Link = format!("http://{host}")
        .parse()
        .expect("test transaction host");

    let txn_link = pathlink::Link::from(crate::uri::transaction_path(txn_id));
    let component_link = pathlink::Link::from_str(component).expect("component claim");
    let now = SystemTime::now();
    let signed = signer
        .sign_token(
            Token::new(
                host_link.clone(),
                now,
                Duration::from_secs(30),
                signer.id().clone(),
                crate::auth::wire_claim(Claim::new(txn_link.clone(), umask::USER_EXEC)),
            )
            .expect("valid token time"),
        )
        .expect("signed transaction owner");

    let signed = signer
        .consume_and_sign(
            signed,
            host_link.clone(),
            crate::auth::wire_claim(Claim::new(component_link.clone(), umask::USER_EXEC)),
            now,
        )
        .expect("signed resource leadership");

    let signed = signer
        .consume_and_sign(
            signed,
            host_link,
            crate::auth::wire_claim(Claim::new(txn_link.clone(), umask::USER_WRITE)),
            now,
        )
        .expect("signed transaction lock");

    crate::auth::AuthContext::new(format!("{host}::{actor}"))
        .with_signed(signed)
        .with_claim(
            host.to_string(),
            actor.to_string(),
            Claim::new(txn_link, umask::USER_EXEC | umask::USER_WRITE),
        )
        .with_claim(
            host.to_string(),
            actor.to_string(),
            Claim::new(component_link, Mode::all()),
        )
}
