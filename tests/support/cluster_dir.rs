use tc_ir::{Scalar, Transact, TxnId, Typed};

use super::{Cluster, DirEntry, Resource};
use crate::replication::Replica;

#[tokio::test]
async fn root_lifecycle_delegates_to_nested_cluster_replica_state() {
    let kernel = crate::txn::test_kernel("nested-cluster-lifecycle").await;
    let identity: pathlink::Link = "/service/example/nested/resource/1.0.0"
        .parse()
        .expect("Service identity");

    let path = crate::uri::validate_identity(&identity, "service")
        .unwrap()
        .to_vec();

    let attrs: tc_ir::Map<Scalar> = [("label", "test"), ("version", "one")]
        .into_iter()
        .map(|(name, value)| (name.parse().unwrap(), tc_value::Value::from(value).into()))
        .collect();

    let expected_hash = async_hash::Hash::<async_hash::Sha256>::hash(Typed(&attrs));
    let definition = Scalar::Map(attrs);
    let create_txn = kernel.test_txn().await;
    let create_txn_id = create_txn.id();
    kernel
        .test_services()
        .create_item(&create_txn, &path, &identity, definition)
        .await
        .expect("create nested Service");

    kernel
        .test_services()
        .commit(create_txn_id)
        .await
        .expect("commit nested tree");

    let txn = kernel.test_txn().await;
    let (_, DirEntry::Item(cluster)) = kernel
        .test_services()
        .lookup(&txn, &path)
        .await
        .expect("resolve nested Service")
    else {
        panic!("expected nested Service item");
    };

    let hash = crate::cluster::Resource::hash(cluster.state(), &txn)
        .await
        .unwrap();

    assert_eq!(hash, <[u8; 32]>::from(expected_hash));

    let ([], DirEntry::Dir(parent)) = kernel
        .test_services()
        .lookup(&txn, &path[..path.len() - 1])
        .await
        .unwrap()
    else {
        panic!("expected parent directory")
    };

    let parent = &parent;
    let replica = crate::replication::test_replica("replica");

    let root = kernel.test_services();
    let (txn, call) = root.enter(&txn).await.unwrap();
    root.reserve_descendants(&txn).await.unwrap();
    insert_replica(parent, txn.id(), replica.clone()).await;
    drop(call);
    kernel
        .test_services()
        .commit(txn.id())
        .await
        .expect("recursive commit");

    assert!(has_replica(parent, txn.id(), replica.endpoint()).await);
    let rollback_txn = kernel.test_txn().await;
    let (rollback_txn, call) = root.enter(&rollback_txn).await.unwrap();
    root.reserve_descendants(&rollback_txn).await.unwrap();
    drop(call);
    parent
        .replicas
        .write(rollback_txn.id())
        .await
        .unwrap()
        .remove(replica.endpoint())
        .expect("stage replica removal");

    kernel
        .test_services()
        .rollback(&rollback_txn.id())
        .await
        .expect("recursive rollback");

    assert!(has_replica(parent, rollback_txn.id(), replica.endpoint()).await);
    let pending_txn = kernel.test_txn().await;
    let pending = Replica::new(
        "http://pending.example".into(),
        replica.host().clone(),
        replica.actor_id().to_owned(),
        replica.verifying_key().clone(),
    )
    .unwrap();

    insert_replica(parent, pending_txn.id(), pending.clone()).await;
    kernel
        .test_services()
        .finalize(&pending_txn.id())
        .await
        .expect("recursive finalization");

    assert!(!has_replica(parent, pending_txn.id(), pending.endpoint()).await);
}

async fn has_replica<T>(cluster: &Cluster<T>, txn_id: TxnId, endpoint: &str) -> bool {
    cluster
        .replicas(txn_id)
        .await
        .unwrap()
        .iter()
        .any(|known| known.endpoint() == endpoint)
}

async fn insert_replica<T>(cluster: &Cluster<T>, txn_id: TxnId, replica: Replica) {
    assert!(
        cluster
            .replicas
            .write(txn_id)
            .await
            .unwrap()
            .insert(replica.endpoint().to_owned(), replica)
            .is_none()
    );
}

async fn service_fixture(label: &str) -> (crate::Kernel, pathlink::Link) {
    let kernel = crate::txn::test_kernel(label).await;
    let root = kernel.test_services();
    let mut path = root.path().clone();
    for segment in ["example", "nested", "resource", "1.0.0"] {
        path = path.append(
            segment
                .parse::<pathlink::PathSegment>()
                .expect("identity segment"),
        );
    }

    let identity = pathlink::Link::from(path);
    let segments = crate::uri::validate_identity(&identity, "service").expect("identity");
    let txn = kernel.test_txn().await;
    let txn_id = txn.id();
    root.clone()
        .create_item(&txn, segments, &identity, Scalar::Map(tc_ir::Map::new()))
        .await
        .expect("create Service");

    root.commit(txn_id).await.expect("commit fixture");
    (kernel, identity)
}

#[tokio::test]
async fn failed_dependency_preparation_never_enlists_a_rollback_target() {
    use std::{sync::Arc, time::Duration};

    use tc_error::ErrorKind;
    use tc_ir::{Map, Method};
    use tc_state::Gateway;

    let (kernel, identity) = service_fixture("dependency-preflight").await;
    let txn = kernel.test_txn().await;
    let cluster = kernel
        .test_services()
        .lookup_item(&txn, &identity.path()[1..])
        .await
        .unwrap()
        .unwrap();

    let missing: pathlink::Link = "/service/example/missing/1.0.0".parse().unwrap();
    let remote: pathlink::Link = "https://example.com/service/test/other/1.0.0"
        .parse()
        .unwrap();

    let members = [missing.clone(), remote.clone()].map(|target| {
        Scalar::from(tc_ir::TCRef::Op(tc_ir::OpRef::Post((
            tc_ir::Subject::Link(target),
            Map::new(),
        ))))
    });

    let scope = Arc::new(crate::txn::DependencyScope::new(identity.clone(), &members));

    let (caller, call) = cluster.enter(&txn).await.unwrap();
    let restricted = caller
        .clone()
        .for_application(Arc::clone(&scope), Method::Put);

    assert_eq!(
        restricted
            .post(missing.clone(), Map::new())
            .await
            .unwrap_err()
            .code(),
        ErrorKind::BadRequest
    );

    let caller = caller.for_application(scope, Method::Post);
    assert_eq!(
        caller.post(missing, Map::new()).await.unwrap_err().code(),
        ErrorKind::NotFound
    );

    assert_eq!(
        caller
            .delete(identity, Scalar::default())
            .await
            .unwrap_err()
            .code(),
        ErrorKind::BadRequest
    );

    let expired = caller
        .clone()
        .restrict_deadline(crate::Deadline::after(Duration::ZERO));

    assert_eq!(
        expired
            .post(remote.clone(), Map::new())
            .await
            .unwrap_err()
            .code(),
        ErrorKind::Unavailable
    );

    assert_eq!(
        caller.post(remote, Map::new()).await.unwrap_err().code(),
        ErrorKind::BadGateway
    );

    drop(call);

    txn.lock_coordinator(crate::TransactionOutcome::Rollback)
        .unwrap();

    cluster
        .decide(&txn, crate::TransactionOutcome::Rollback)
        .await
        .unwrap();

    kernel.shutdown().await;
}

#[tokio::test]
async fn immutable_install_skips_preparation_and_failed_creation_is_not_published() {
    let (kernel, identity) = service_fixture("immutable-install-preparation").await;
    let root = kernel.test_services();
    let txn = kernel.test_txn().await;
    let service = root
        .clone()
        .lookup_item(&txn, &identity.path()[1..])
        .await
        .unwrap()
        .unwrap();

    let hash = crate::cluster::Resource::hash(service.state(), &txn)
        .await
        .unwrap();

    assert_eq!(hash, [0; 32]);

    for conflict in [false, true] {
        let txn = kernel
            .test_txn()
            .await
            .with_claims(vec![crate::Claim::new(identity.clone(), umask::USER_WRITE)]);

        let (txn, call) = root.enter(&txn).await.unwrap();
        let result = root
            .clone()
            .install(&txn, &identity, || {
                Ok(if conflict {
                    Scalar::default()
                } else {
                    Scalar::Map(tc_ir::Map::new())
                })
            })
            .await;

        drop(call);

        let (_, child_call) = service.enter(&txn).await.expect("no structural edit");
        let peer = crate::replication::test_replica("independent");
        insert_replica(&service, txn.id(), peer.clone()).await;
        if conflict {
            assert_eq!(result.unwrap_err().code(), tc_error::ErrorKind::Conflict);
            root.rollback(&txn.id()).await.unwrap();
        } else {
            result.unwrap();
            root.commit(txn.id()).await.unwrap();
        }

        assert!(has_replica(&service, txn.id(), peer.endpoint()).await);
        drop(child_call);
        service.rollback(&txn.id()).await.unwrap();
        assert!(!has_replica(&service, txn.id(), peer.endpoint()).await);
    }

    let failed = pathlink::Link::from(pathlink::path_label(&[
        "service", "other", "failed", "1.0.0",
    ]));

    let txn = kernel
        .test_txn()
        .await
        .with_claims(vec![crate::Claim::new(failed.clone(), umask::USER_WRITE)]);

    let (txn, call) = root.enter(&txn).await.unwrap();
    insert_replica(&root, txn.id(), crate::replication::test_replica("replica")).await;
    assert_eq!(root.replication_peers(&txn).await.unwrap().len(), 1);
    let error = root
        .clone()
        .install(&txn, &failed, || Ok(Scalar::default()))
        .await
        .unwrap_err();

    assert_eq!(error.code(), tc_error::ErrorKind::BadRequest);
    assert!(
        matches!(root.clone().lookup(&txn, &failed.path()[1..]).await.unwrap(),
        (unmatched, DirEntry::Dir(_)) if !unmatched.is_empty())
    );

    drop(call);
    root.rollback(&txn.id())
        .await
        .expect("the namespace can discard an unfinished child");

    drop(txn);
    kernel.shutdown().await;
}

#[tokio::test]
async fn ordinary_lookup_claims_only_the_selected_cluster() {
    use pathlink::{PathBuf, path_label};

    let (kernel, identity) = service_fixture("selected-cluster-ownership").await;
    let root = kernel.test_services();
    let txn = kernel.test_txn().await;

    for (case, path, consumed) in [
        ("root", path_label(&[]), 0),
        ("directory", path_label(&["example", "nested"]), 2),
        (
            "missing tail",
            path_label(&["example", "nested", "missing", "child"]),
            2,
        ),
        (
            "root replicas",
            path_label(&[crate::cluster::REPLICAS, "peer"]),
            0,
        ),
        (
            "directory replicas",
            path_label(&["example", "nested", crate::cluster::REPLICAS, "peer"]),
            2,
        ),
    ] {
        let path = PathBuf::from(path);
        let (unmatched, DirEntry::Dir(cluster)) = root
            .clone()
            .lookup(&txn, &path)
            .await
            .expect("resolve directory")
        else {
            panic!("{case}: expected a directory");
        };

        assert_eq!(
            &cluster.path()[..],
            &identity.path()[..consumed + 1],
            "{case}: wrong directory",
        );

        assert_eq!(unmatched, &path[consumed..], "{case}: wrong suffix");
    }

    let (suffix, DirEntry::Item(cluster)) = root
        .clone()
        .lookup(&txn, &identity.path()[1..])
        .await
        .expect("resolve Service")
    else {
        panic!("expected Service");
    };

    assert_eq!(cluster.path(), identity.path());
    assert!(suffix.is_empty());
    let target = identity
        .clone()
        .append(pathlink::label(crate::cluster::REPLICAS))
        .append(pathlink::label("peer"));

    let (suffix, DirEntry::Item(selected)) = root
        .lookup(&txn, &target.path()[1..])
        .await
        .expect("resolve Service suffix")
    else {
        panic!("expected Service with a suffix");
    };

    assert_eq!(selected.path(), identity.path());
    assert_eq!(suffix, &target.path()[identity.path().len()..]);

    assert!(
        txn.claimed_paths().is_empty(),
        "lookup must not claim directories"
    );

    let replicas = super::super::replicas::replicas_link(identity.path());
    for target in [
        "/service".to_owned(),
        identity.to_string(),
        replicas.to_string(),
    ] {
        let request = kernel
            .begin_request(tc_ir::Method::Get, &target, None)
            .await
            .unwrap();

        let read = request.txn().clone();
        assert!(request.execute_state(None).await.unwrap().is_some());
        assert!(!read.has_claims(), "{target} must stay ownerless");
    }

    let (first, second) = tokio::join!(cluster.claim(&txn), cluster.claim(&txn));
    let first = first.unwrap();
    let second = second.unwrap();
    assert!(std::sync::Arc::ptr_eq(&first, &second));
    assert!(std::sync::Arc::ptr_eq(
        &first,
        &cluster.claim(&txn).await.unwrap()
    ));

    let (selected, call) = cluster.enter(&txn).await.expect("enter selected Service");
    assert_eq!(
        selected.claimed_paths(),
        std::collections::BTreeSet::from([identity.path().clone()])
    );

    drop(call);
    kernel.shutdown().await;
}

#[tokio::test]
async fn namespace_structure_rejects_enlisted_descendants() {
    let (kernel, identity) = service_fixture("structural-owner-exclusion").await;
    let root = kernel.test_services();
    let txn = kernel.test_txn().await;
    let cluster = root
        .clone()
        .lookup_item(&txn, &identity.path()[1..])
        .await
        .expect("item")
        .expect("Service exists");

    let rejected = root
        .clone()
        .dispatch(
            &txn,
            &identity,
            tc_ir::Method::Delete,
            Some(crate::State::default()),
            &crate::cluster::Install::new(&root),
        )
        .await
        .unwrap_err();

    assert_eq!(rejected.code(), tc_error::ErrorKind::Unauthorized);
    let replicas = super::super::replicas::replicas_link(root.path());
    let txn = txn.with_claims(vec![crate::Claim::new(replicas.clone(), umask::USER_WRITE)]);
    root.clone()
        .dispatch(
            &txn,
            &replicas,
            tc_ir::Method::Delete,
            Some(crate::State::from(tc_value::Value::from(
                "http://absent.invalid".to_owned(),
            ))),
            &crate::cluster::Install::new(&root),
        )
        .await
        .expect("deleting an absent replica is a no-op");

    let (_, call) = cluster
        .enter(&txn)
        .await
        .expect("rejected and absent deletions leave admission open");

    let (txn, parent_call) = root.enter(&txn).await.unwrap();
    let error = root
        .reserve_descendants(&txn)
        .await
        .expect_err("a structural decision cannot cover a separately enlisted owner");

    assert_eq!(error.code(), tc_error::ErrorKind::Conflict);
    drop(parent_call);
    drop(call);

    let txn = kernel.test_txn().await;
    let (txn, _call) = root.enter(&txn).await.unwrap();
    root.reserve_descendants(&txn)
        .await
        .expect("reserve structural ownership");

    assert!(
        cluster.enter(&txn).await.is_err(),
        "enrollment cannot race past the reservation"
    );

    assert!(
        root.clone()
            .lookup_item(&txn, &identity.path()[1..])
            .await
            .expect("item lookup")
            .is_some()
    );

    kernel.shutdown().await;
}

#[tokio::test]
async fn namespace_structure_compares_complete_replica_identities() {
    let (kernel, identity) = service_fixture("structural-replica-preflight").await;
    let root = kernel.test_services();
    let txn = kernel.test_txn().await;
    let cluster = root
        .clone()
        .lookup_item(&txn, &identity.path()[1..])
        .await
        .expect("item")
        .expect("Service exists");

    let (txn, call) = root.enter(&txn).await.unwrap();
    let mut ancestors = Vec::new();
    root.clone()
        .walk(&txn, &identity.path()[1..], |dir, name| {
            ancestors.push((dir, name))
        })
        .await
        .unwrap();

    let duplicate_self = Replica::new(
        "http://alias.example".into(),
        root.protocol.host().clone(),
        root.protocol.actor_id().to_string(),
        root.protocol.verifying_key(),
    )
    .unwrap();

    insert_replica(&cluster, txn.id(), duplicate_self).await;
    assert_eq!(
        root.replica_identities(txn.id()).await.unwrap(),
        cluster.replica_identities(txn.id()).await.unwrap()
    );

    root.check_structure(&txn, &ancestors, &cluster)
        .await
        .expect("endpoint aliases do not change replica identity");

    drop(call);
    root.rollback(&txn.id()).await.expect("discard alias");

    let txn = kernel.test_txn().await;
    let (txn, call) = root.enter(&txn).await.unwrap();
    insert_replica(
        &cluster,
        txn.id(),
        Replica::new(
            "http://other.example".into(),
            root.protocol.host().clone(),
            "another-replica".into(),
            root.protocol.verifying_key(),
        )
        .unwrap(),
    )
    .await;

    let error = root
        .check_structure(&txn, &ancestors, &cluster)
        .await
        .expect_err("different replica membership must reject before deletion");

    assert_eq!(error.code(), tc_error::ErrorKind::Conflict);
    drop(call);

    assert!(
        root.clone()
            .lookup_item(&txn, &identity.path()[1..])
            .await
            .expect("item lookup")
            .is_some()
    );

    root.rollback(&txn.id())
        .await
        .expect("discard unmatched replica");

    kernel.shutdown().await;
}

#[tokio::test]
async fn whole_deletion_retains_the_namespace_decision_owner() {
    let (kernel, identity) = service_fixture("namespace-deletion-owner").await;
    let root = kernel.test_services();
    let sibling: pathlink::Link = "/service/example/nested/resource/2.0.0".parse().unwrap();
    let txn = kernel.test_txn().await.with_claims(vec![
        crate::Claim::new(identity.clone(), umask::USER_WRITE),
        crate::Claim::new(sibling.clone(), umask::USER_WRITE),
    ]);

    let (txn, call) = root.enter(&txn).await.unwrap();
    root.clone()
        .install(&txn, &sibling, || Ok(Scalar::Map(tc_ir::Map::new())))
        .await
        .unwrap();

    drop(call);
    root.clone()
        .dispatch(
            &txn,
            &sibling,
            tc_ir::Method::Delete,
            Some(crate::State::default()),
            &crate::cluster::Install::new(&root),
        )
        .await
        .unwrap();

    assert!(
        root.clone()
            .lookup_item(&txn, &identity.path()[1..])
            .await
            .unwrap()
            .is_some()
    );

    root.clone()
        .dispatch(
            &txn,
            &identity,
            tc_ir::Method::Delete,
            Some(crate::State::default()),
            &crate::cluster::Install::new(&root),
        )
        .await
        .expect("delete Service through namespace owner");

    assert_eq!(
        txn.claimed_paths(),
        std::collections::BTreeSet::from([root.path().clone()])
    );

    assert!(
        root.clone()
            .lookup_item(&txn, &identity.path()[1..])
            .await
            .expect("item lookup")
            .is_none()
    );

    let (unmatched, DirEntry::Dir(_)) = root
        .clone()
        .lookup(&txn, &[])
        .await
        .expect("resolve stable coordinator")
    else {
        panic!("namespace coordinator must remain addressable");
    };

    assert!(unmatched.is_empty());
    assert!(
        root.state()
            .entries(txn.id())
            .await
            .expect("read namespace after deletion")
            .is_empty(),
        "deleting the only item must remove its empty ancestor directories"
    );

    root.rollback(&txn.id())
        .await
        .expect("rollback namespace deletion");

    drop(txn);
    let read = kernel.test_txn().await;
    let restored = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        root.clone().lookup_item(&read, &identity.path()[1..]),
    )
    .await
    .expect("rollback must release every descendant before cutoff")
    .unwrap();

    assert!(restored.is_some());
    assert!(
        root.lookup_item(&read, &sibling.path()[1..])
            .await
            .unwrap()
            .is_none()
    );

    kernel.shutdown().await;
}

#[tokio::test]
async fn concurrent_endpoint_aliases_cannot_create_a_second_vote() {
    let kernel = crate::txn::test_kernel("replica-alias").await;
    let root = kernel.test_services();
    let txn = kernel.test_txn().await.with_claims(vec![crate::Claim::new(
        "/service/replicas".parse().unwrap(),
        umask::USER_WRITE,
    )]);

    let (txn, call) = root.enter(&txn).await.unwrap();
    let remote = crate::replication::test_replica("remote");
    let hash = root.state().hash(&txn).await.unwrap();

    {
        let _write = txn.hold_membership().unwrap();
        assert!(root.replication_peers(&txn).await.unwrap().is_empty());
        let error = root
            .put_replicas(&txn, || Ok(([remote.clone()], hash)))
            .await
            .unwrap_err();

        assert_eq!(error.code(), tc_error::ErrorKind::Conflict);
    }

    let alias = Replica::new(
        "https://alias.example".into(),
        remote.host().clone(),
        remote.actor_id().to_string(),
        remote.verifying_key().clone(),
    )
    .unwrap();

    let (first, second) = tokio::join!(
        root.add_replica(&txn, remote),
        root.add_replica(&txn, alias)
    );

    let error = match (first, second) {
        (Ok(()), Err(error)) | (Err(error), Ok(())) => error,
        result => panic!("expected one admitted endpoint, got {result:?}"),
    };

    assert_eq!(error.code(), tc_error::ErrorKind::Conflict);
    assert_eq!(root.replicas(txn.id()).await.unwrap().len(), 1);
    drop(call);
    kernel.shutdown().await;
}

#[tokio::test]
async fn claiming_a_cluster_does_not_authorize_membership_mutation() {
    let kernel = crate::txn::test_kernel("membership-authorization").await;
    let root = kernel.test_services();
    let original = kernel.test_txn().await;
    let (txn, call) = root.enter(&original).await.expect("claim local cluster");
    let path = [crate::cluster::REPLICAS
        .parse::<pathlink::PathSegment>()
        .expect("replicas segment")];

    let put = root
        .replica_handler(&path)
        .expect("replica route")
        .put()
        .expect("replica PUT");

    let error = put(&txn, Scalar::default(), crate::State::default())
        .await
        .expect_err("new leadership cannot grant user write permission");

    assert_eq!(error.code(), tc_error::ErrorKind::Unauthorized);

    let delete = root
        .replica_handler(&path)
        .expect("replica route")
        .delete()
        .expect("replica DELETE");

    let error = delete(&txn, Scalar::from(tc_value::Value::from("peer")))
        .await
        .expect_err("membership deletion also requires authorization");

    assert_eq!(error.code(), tc_error::ErrorKind::Unauthorized);

    assert!(root.replicas(txn.id()).await.unwrap().is_empty());
    drop(call);
    kernel.shutdown().await;
}

#[tokio::test]
async fn untouched_replica_decisions_require_exact_leadership_and_seal_admission() {
    use std::collections::BTreeMap;
    use std::time::{Duration, SystemTime};

    use crate::auth::{Actor, AuthContext, Token};
    use crate::txn::TransactionOutcome;

    let (kernel, identity) = service_fixture("untouched-replica-decision").await;
    let setup = kernel.test_txn().await;
    let cluster = kernel
        .test_services()
        .lookup_item(&setup, &identity.path()[1..])
        .await
        .unwrap()
        .unwrap();

    let leader = Actor::new("replica-leader".into(), rjwt::AlgKind::Falcon512).unwrap();
    let host = pathlink::Link::from(pathlink::path_label(&["peer"]));
    let key = leader.verifying_key();
    insert_replica(
        &cluster,
        setup.id(),
        Replica::new(
            "http://peer.example".into(),
            host.clone(),
            leader.id().clone(),
            key,
        )
        .unwrap(),
    )
    .await;

    cluster.commit(setup.id()).await.unwrap();

    let sign = |actor: &Actor, id: TxnId, resource: pathlink::PathBuf| {
        let txn = crate::uri::transaction_path(id);

        let now = SystemTime::now();
        let unlocked = actor
            .sign_token(
                Token::new(
                    host.clone(),
                    now,
                    Duration::from_secs(30),
                    actor.id().clone(),
                    BTreeMap::from([
                        (txn.clone(), u32::from(umask::USER_EXEC)),
                        (resource, u32::from(umask::USER_EXEC)),
                    ]),
                )
                .expect("valid token time"),
            )
            .unwrap();

        let locked = actor
            .consume_and_sign(
                unlocked.clone(),
                host.clone(),
                BTreeMap::from([(txn, u32::from(umask::USER_WRITE))]),
                now,
            )
            .unwrap();

        (unlocked, locked)
    };

    let id = kernel.test_txn().await.id();
    let rejected_id = kernel.test_txn().await.id();
    let (unlocked, locked) = sign(&leader, rejected_id, identity.path().clone());
    let rejected = kernel
        .test_bind(
            Some(rejected_id),
            Some(&AuthContext::new(leader.id().clone()).with_signed(locked)),
        )
        .await
        .unwrap();

    assert_eq!(
        cluster
            .decide(&rejected, TransactionOutcome::Rollback)
            .await
            .unwrap_err()
            .code(),
        tc_error::ErrorKind::Conflict
    );

    let ordinary = kernel
        .test_bind(
            Some(rejected_id),
            Some(&AuthContext::new(leader.id().clone()).with_signed(unlocked)),
        )
        .await
        .unwrap();

    drop(
        cluster
            .enter(&ordinary)
            .await
            .expect("rejected decision leaves admission open"),
    );

    let (unlocked, locked) = sign(&leader, id, identity.path().clone());
    let decision = kernel
        .test_bind(
            Some(id),
            Some(&AuthContext::new(leader.id().clone()).with_signed(locked)),
        )
        .await
        .unwrap();

    assert!(!cluster.participation.lock().contains_key(&id));
    cluster
        .decide(&decision, TransactionOutcome::Commit)
        .await
        .unwrap();

    let participant = cluster
        .participation
        .lock()
        .get(&id)
        .unwrap()
        .as_ref()
        .unwrap()
        .clone();

    assert!(participant.led_by(&host, leader.id()));

    let late = kernel
        .test_bind(
            Some(id),
            Some(&AuthContext::new(leader.id().clone()).with_signed(unlocked)),
        )
        .await
        .unwrap();

    assert_eq!(
        cluster.enter(&late).await.unwrap_err().code(),
        tc_error::ErrorKind::Conflict
    );

    assert_eq!(
        participant.enlist(&identity, 1).unwrap_err().code(),
        tc_error::ErrorKind::Conflict
    );

    cluster
        .decide(&decision, TransactionOutcome::Commit)
        .await
        .unwrap();

    assert!(std::sync::Arc::ptr_eq(
        &participant,
        cluster
            .participation
            .lock()
            .get(&id)
            .unwrap()
            .as_ref()
            .unwrap(),
    ));

    let forged = Actor::new("forged-leader".into(), rjwt::AlgKind::Falcon512).unwrap();
    let other = pathlink::PathBuf::from(pathlink::path_label(&[
        "service", "other", "resource", "1.0.0",
    ]));

    for (actor, resource, code) in [
        (
            &forged,
            identity.path().clone(),
            tc_error::ErrorKind::Unauthorized,
        ),
        (&leader, other, tc_error::ErrorKind::Conflict),
    ] {
        let id = kernel.test_txn().await.id();
        let (_, locked) = sign(actor, id, resource);
        let decision = kernel
            .test_bind(
                Some(id),
                Some(&AuthContext::new(actor.id().clone()).with_signed(locked)),
            )
            .await
            .unwrap();

        assert_eq!(
            cluster
                .decide(&decision, TransactionOutcome::Commit)
                .await
                .unwrap_err()
                .code(),
            code
        );

        assert!(
            !cluster.participation.lock().contains_key(&id),
            "rejected authority must not create participation"
        );
    }

    kernel.shutdown().await;
}
