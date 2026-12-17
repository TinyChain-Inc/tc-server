use std::{
    str::FromStr,
    sync::Arc,
    time::{Duration, SystemTime},
};

use base64::Engine as _;
use pathlink::Link;
use tinychain::{
    Claim,
    auth::{Actor, KeyringActorResolver, RjwtTokenVerifier},
};
use umask::{USER_READ, USER_WRITE};

#[cfg(feature = "mdns")]
use super::discovery::MdnsService;
use super::trusted_installers::{TrustedInstaller, TrustedInstallerPolicy};

#[tokio::test]
async fn discovery_requires_addresses_and_excludes_local_origins() {
    use super::discovery::{discover_k8s_peers, seed_peers};

    let bound = "[::1]:8702".parse::<std::net::SocketAddr>().unwrap();
    let local = [
        "http://[::1]:8702".parse().unwrap(),
        "http://127.0.0.2:80".parse().unwrap(),
    ];

    let timeout = Duration::from_secs(1);
    let mut peers = discover_k8s_peers("::1", bound.port(), timeout)
        .await
        .unwrap();

    let mut scheduled = std::collections::HashSet::new();
    peers.push("http://[::1]:8702/".into());
    peers.push("http://127.0.0.2/".into());
    assert_eq!(
        seed_peers(&mut peers, &local, &mut scheduled).unwrap(),
        None
    );

    assert!(peers.is_empty());

    peers.push("127.0.0.1:80".into());
    peers.push("http://127.0.0.1/".into());
    assert_eq!(
        seed_peers(&mut peers, &local, &mut scheduled)
            .unwrap()
            .unwrap(),
        "http://[::1]:8702"
    );

    assert_eq!(peers, ["http://127.0.0.1"]);

    assert!(
        discover_k8s_peers("bad\0host", bound.port(), timeout)
            .await
            .is_err()
    );
}

#[cfg(feature = "mdns")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mdns_service_advertises_and_discovers_without_detaching_its_daemon() {
    use std::net::{SocketAddr, UdpSocket};

    use mdns_sd::DaemonStatus;

    let instance = format!("tinychain-test-{}", std::process::id());
    let port = 30_000 + (std::process::id() % 20_000) as u16;
    let probe = UdpSocket::bind("0.0.0.0:0").expect("bind interface probe");
    probe
        .connect("192.0.2.1:9")
        .expect("select a multicast-capable interface");

    let address = probe.local_addr().expect("local interface").ip();

    let mut advertiser = MdnsService::new().expect("mDNS advertiser");
    let browser = MdnsService::new().expect("mDNS browser");
    let advertiser_daemon = advertiser.daemon();
    let browser_daemon = browser.daemon();
    assert_eq!(mdns_status(&advertiser_daemon), DaemonStatus::Running);
    assert_eq!(mdns_status(&browser_daemon), DaemonStatus::Running);

    advertiser
        .advertise(&instance, address, port)
        .expect("advertise TinyChain service");

    let peers = browser
        .discover(Duration::from_secs(3))
        .await
        .expect("discover TinyChain service");

    assert!(
        peers.contains(&SocketAddr::new(address, port).to_string()),
        "discovered peers did not contain the advertised endpoint: {peers:?}"
    );

    assert_eq!(mdns_status(&advertiser_daemon), DaemonStatus::Running);
    assert_eq!(mdns_status(&browser_daemon), DaemonStatus::Running);

    drop(advertiser);
    drop(browser);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(mdns_status(&advertiser_daemon), DaemonStatus::Shutdown);
    assert_eq!(mdns_status(&browser_daemon), DaemonStatus::Shutdown);
}

#[cfg(feature = "mdns")]
fn mdns_status(daemon: &mdns_sd::ServiceDaemon) -> mdns_sd::DaemonStatus {
    daemon
        .status()
        .expect("request daemon status")
        .recv_timeout(Duration::from_secs(1))
        .expect("receive daemon status")
}

#[tokio::test]
async fn verifier_rejects_opaque_unauthenticated_tokens() {
    let verifier = RjwtTokenVerifier::new(Arc::new(KeyringActorResolver::default()));

    let result = verifier
        .verify("unauthenticated-session-token".to_string())
        .await;

    assert_eq!(
        result.expect_err("opaque token must fail").code(),
        tc_error::ErrorKind::Unauthorized
    );
}

#[tokio::test]
async fn trusted_installer_policy_rejects_signed_claim_outside_its_prefix() {
    let host = Link::from_str("http://127.0.0.1:8702").expect("host");
    let actor = Actor::new("trusted-installer".to_string(), rjwt::AlgKind::Falcon512)
        .expect("generate Falcon-512 actor");

    let keyring = KeyringActorResolver::default();
    keyring
        .insert(host.clone(), actor.clone())
        .expect("unique actor");

    let policy = TrustedInstallerPolicy::from_installers(&[TrustedInstaller {
        host: host.to_string(),
        actor_id: "trusted-installer".to_string(),
        algorithm: rjwt::AlgKind::Falcon512,
        public_key_b64: base64::engine::general_purpose::STANDARD
            .encode(actor.verifying_key().to_bytes()),
        allowed_prefixes: vec!["/lib/example-devco".to_string()],
    }])
    .expect("policy");

    let verifier = RjwtTokenVerifier::new(Arc::new(keyring));

    let denied_claim = Claim::new(
        Link::from_str("/lib/otherco/private/1.0.0").expect("claim"),
        USER_WRITE,
    );

    let token = tinychain::auth::Token::new(
        host,
        SystemTime::now(),
        Duration::from_secs(30),
        actor.id().clone(),
        tinychain::auth::wire_claim(denied_claim),
    )
    .expect("valid token time");

    let signed = actor.sign_token(token).expect("signed").into_jwt();

    let context = verifier.verify(signed).await.expect("verified token");
    let result = policy.check(&context);
    assert_eq!(
        result.expect_err("denied claim must fail").code(),
        tc_error::ErrorKind::Unauthorized
    );
}

#[tokio::test]
async fn trusted_installer_policy_rejects_unconfigured_external_actor() {
    let host = Link::from_str("http://127.0.0.1:8702").expect("host");
    let actor = Actor::new("external-installer".to_string(), rjwt::AlgKind::Falcon512)
        .expect("generate Falcon-512 actor");

    let keyring = KeyringActorResolver::default();
    keyring
        .insert(host.clone(), actor.clone())
        .expect("unique actor");

    let policy = TrustedInstallerPolicy::from_installers(&[]).expect("policy");
    let verifier = RjwtTokenVerifier::new(Arc::new(keyring));

    let claim = Claim::new(
        Link::from_str("/lib/example-devco/example/1.0.0").expect("claim"),
        USER_WRITE,
    );

    let token = tinychain::auth::Token::new(
        host,
        SystemTime::now(),
        Duration::from_secs(30),
        actor.id().clone(),
        tinychain::auth::wire_claim(claim),
    )
    .expect("valid token time");

    let signed = actor.sign_token(token).expect("signed").into_jwt();

    let context = verifier.verify(signed).await.expect("verified token");
    let result = policy.check(&context);
    assert_eq!(
        result.expect_err("unconfigured actor must fail").code(),
        tc_error::ErrorKind::Unauthorized
    );
}

#[tokio::test]
async fn trusted_installer_policy_allows_host_replication_actor() {
    let host = Link::from_str("/host").expect("host");
    let actor = Actor::new("node-a".to_string(), rjwt::AlgKind::Falcon512)
        .expect("generate Falcon-512 actor");

    let keyring = KeyringActorResolver::default();
    keyring
        .insert(host.clone(), actor.clone())
        .expect("unique actor");

    let policy = TrustedInstallerPolicy::from_installers(&[]).expect("policy");
    let verifier = RjwtTokenVerifier::new(Arc::new(keyring));

    let claim = Claim::new(
        Link::from_str("/lib/example-devco/example/1.0.0").expect("claim"),
        USER_READ,
    );

    let token = tinychain::auth::Token::new(
        host,
        SystemTime::now(),
        Duration::from_secs(30),
        actor.id().clone(),
        tinychain::auth::wire_claim(claim),
    )
    .expect("valid token time");

    let signed = actor.sign_token(token).expect("signed").into_jwt();

    let context = verifier.verify(signed).await.expect("verified token");
    policy.check(&context).expect("host replication claim");
}

#[test]
fn trusted_installer_policy_accepts_service_prefixes() {
    TrustedInstallerPolicy::from_installers(&[TrustedInstaller {
        host: "http://127.0.0.1:8702".to_string(),
        actor_id: "trusted-installer".to_string(),
        algorithm: rjwt::AlgKind::Falcon512,
        public_key_b64: "AAAA".to_string(),
        allowed_prefixes: vec!["/service/example-devco".to_string()],
    }])
    .expect("policy");
}
