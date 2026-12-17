#[test]
fn bearer_header_has_one_transport_neutral_parser() {
    assert_eq!(tinychain::auth::bearer_token("Bearer token"), Some("token"));
    assert_eq!(
        tinychain::auth::bearer_token("bearer   token  "),
        Some("token")
    );
    assert_eq!(tinychain::auth::bearer_token("Basic token"), None);
    assert_eq!(tinychain::auth::bearer_token("Bearer   "), None);

    #[cfg(any(feature = "http-client", feature = "http-server"))]
    {
        use hyper::header::{AUTHORIZATION, HeaderMap};
        use tinychain::http::parse_bearer_token;

        let mut headers = HeaderMap::new();
        assert_eq!(parse_bearer_token(&headers).unwrap(), None);
        headers.insert(AUTHORIZATION, "Basic token".parse().unwrap());
        assert!(parse_bearer_token(&headers).is_err());
        headers.insert(AUTHORIZATION, "Bearer token".parse().unwrap());
        assert_eq!(parse_bearer_token(&headers).unwrap(), Some("token"));
        headers.append(AUTHORIZATION, "Bearer other".parse().unwrap());
        assert!(parse_bearer_token(&headers).is_err());
    }
}

#[test]
fn actor_directory_rejects_conflicting_keys() {
    let directory = tinychain::auth::KeyringActorResolver::default();
    let host: pathlink::Link = "/host".parse().expect("host link");
    let first =
        tinychain::auth::Actor::new("actor".into(), rjwt::AlgKind::Falcon512).expect("first actor");

    let second = tinychain::auth::Actor::new("actor".into(), rjwt::AlgKind::Falcon512)
        .expect("second actor");

    directory
        .insert(host.clone(), first)
        .expect("first key is accepted");
    assert!(directory.insert(host, second).is_err());
}
