use umask::USER_EXEC;

use super::*;
use crate::Claim;

fn issuer(label: &str, keys: Vec<Key<Aes256GcmSiv>>) -> ReplicationIssuer {
    let actor = Actor::new(label.to_string(), rjwt::AlgKind::Falcon512).expect("test actor");
    let authority = std::sync::Arc::new(crate::ProtocolAuthority::new(
        format!("https://{label}.example").parse().expect("host"),
        actor,
    ));
    ReplicationIssuer::new(authority, keys, KeyringActorResolver::default())
        .expect("replication issuer")
}

#[tokio::test]
async fn psk_rotation_accepts_overlap_and_rejects_a_retired_key() {
    let old = Key::<Aes256GcmSiv>::from([7; 32]);
    let new = Key::<Aes256GcmSiv>::from([8; 32]);
    let seed = issuer("seed", vec![old, new]);
    let old_client = issuer("old-client", vec![old]);
    let new_client = issuer("new-client", vec![new]);
    let txn_id = TxnId::from_parts(tc_ir::NetworkTime::from_nanos(1), 0);
    let expires = std::time::SystemTime::now() + std::time::Duration::from_secs(30);
    const RESOURCE: pathlink::PathLabel = pathlink::path_label(&["lib"]);
    let resource = pathlink::Link::from(RESOURCE);

    let owner = |client: &ReplicationIssuer| {
        client
            .authority
            .sign_until(
                expires,
                crate::auth::wire_claim(Claim::new(
                    crate::uri::transaction_path(txn_id).into(),
                    USER_EXEC,
                )),
            )
            .unwrap()
    };

    for client in [&old_client, &new_client] {
        let identity = client
            .self_identity("http://127.0.0.1:8702".to_string())
            .expect("identity");

        let encrypted = client
            .bootstrap_requests(txn_id, &owner(client), &resource, &identity)
            .await
            .expect("bootstrap request")
            .next()
            .unwrap()
            .unwrap();

        let (requested, key, peer, context) = seed
            .open_request(txn_id, &encrypted.0, &encrypted.1)
            .await
            .expect("overlapping PSK accepted");

        assert_eq!(requested, resource);
        assert_eq!(peer, identity);

        assert!(seed.keyring.public_key(peer.actor_id()).is_none());

        let signed = context.signed().unwrap();
        let owner_path = crate::uri::transaction_path(txn_id);
        let mut claims = signed.claims().iter();
        let (host, actor, grants) = claims.next().unwrap();
        assert_eq!(
            (host, actor.as_str()),
            (identity.host(), identity.actor_id())
        );

        assert_eq!(grants.get(&owner_path), Some(&u32::from(USER_EXEC)));

        assert!(claims.next().is_none());

        // The seed extends that same owner; response encryption must not create
        // a second transaction identity or replace the joining owner's claim.
        let extended = seed
            .authority
            .extend(
                (**signed).clone(),
                crate::auth::wire_claim(Claim::new(resource.clone(), USER_EXEC)),
                std::time::SystemTime::now(),
            )
            .unwrap();

        let hash = [9; 32];
        let response = seed
            .seal_response(extended.jwt(), hash, &key)
            .await
            .unwrap();

        let (replica, context, observed) = client
            .open_response("http://127.0.0.1:8701".into(), &response.0, &response.1)
            .await
            .unwrap();

        assert_eq!(replica.actor_id(), seed.authority.actor_id());
        let mut claims = context.signed().unwrap().claims().iter();
        let (host, actor, grants) = claims.next().unwrap();
        assert_eq!(
            (host, actor.as_str()),
            (seed.authority.host(), seed.authority.actor_id())
        );

        assert_eq!(grants.get(resource.path()), Some(&u32::from(USER_EXEC)));
        assert_eq!(claims.next(), signed.claims().iter().next());

        assert!(claims.next().is_none());

        assert_eq!(observed, hash);
    }

    let rotated = issuer("rotated-seed", vec![new]);
    let identity = old_client
        .self_identity("http://127.0.0.1:8703".to_string())
        .expect("identity");

    let encrypted = old_client
        .bootstrap_requests(txn_id, &owner(&old_client), &resource, &identity)
        .await
        .expect("bootstrap request")
        .next()
        .unwrap()
        .unwrap();

    assert!(
        rotated
            .open_request(txn_id, &encrypted.0, &encrypted.1)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn bootstrap_rejects_invalid_proof_or_hash_before_registering_identity() {
    let key = Key::<Aes256GcmSiv>::from([7; 32]);
    let client = issuer("client", vec![key]);
    let seed = issuer("seed", vec![key]);
    let (nonce, ciphertext) = seed.seal_response("invalid", [1; 32], &key).await.unwrap();
    assert!(
        client
            .open_response("http://127.0.0.1:8701".into(), &nonce, &ciphertext)
            .await
            .is_err()
    );

    assert!(client.keyring.public_key("seed").is_none());

    for hash in ["ab".repeat(31), "AB".repeat(32), "xy".repeat(32)] {
        let message = encode_message(&(
            "token",
            "https://seed.example",
            "seed",
            rjwt::AlgKind::Falcon512.name(),
            "invalid public key",
            hash,
        ))
        .await
        .unwrap();

        let (nonce, ciphertext) = encrypt_with_key(&message, &key).unwrap();
        let response = client
            .open_response("http://127.0.0.1:8701".into(), &nonce, &ciphertext)
            .await;

        assert!(matches!(response, Err(error) if error.code() == tc_error::ErrorKind::BadGateway));
    }
}
