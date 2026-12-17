pub use crate::txn::wire::split_path_and_txn_id;

pub(crate) const HOST_ROOT: &str = "/host";

#[cfg(feature = "http-server")]
pub(crate) const HOST_HEALTH: &str = "/healthz";
#[cfg(feature = "http-server")]
pub(crate) const HOST_METRICS: &str = "/host/metrics";
#[cfg(feature = "http-server")]
pub(crate) const HOST_PUBLIC_KEY: &str = "/host/public_key";
pub(crate) const HOST_AUTH_CONTEXT: pathlink::PathLabel =
    pathlink::path_label(&["host", "auth", "context"]);

pub const HOST_TXN_PREFIX: &str = "/host/txn/";

pub(crate) fn application_root(target: &pathlink::Link) -> Option<&'static str> {
    match target.path().first()?.as_str() {
        "lib" => Some("lib"),
        "class" => Some("class"),
        "service" => Some("service"),
        _ => None,
    }
}

/// The application namespace receiving an ordinary installation PUT.
pub fn installation_root(
    method: tc_ir::Method,
    target: &pathlink::Link,
) -> Option<pathlink::Label> {
    if method == tc_ir::Method::Put && target.path().len() == 1 {
        application_root(target).map(pathlink::label)
    } else {
        None
    }
}

pub(crate) fn within_application(identity: &pathlink::Link, target: &pathlink::Link) -> bool {
    target.host() == identity.host() && target.path().starts_with(identity.path())
}

pub(crate) fn reserved_segment(segment: &pathlink::PathSegment) -> bool {
    matches!(segment.as_str(), ".txfs" | ".native" | "replicas")
}

pub(crate) fn validate_identity<'a>(
    identity: &'a pathlink::Link,
    expected_root: &str,
) -> tc_error::TCResult<&'a [tc_ir::Id]> {
    if identity.host().is_some() {
        return Err(tc_error::TCError::bad_request(
            "an installed application identity must be local",
        ));
    }

    let (path, suffix) = split_application_link(identity)?;
    if path[0].as_str() != expected_root || !matches!(suffix, Some([])) {
        return Err(tc_error::TCError::bad_request(format!(
            "expected an exact /{expected_root} application identity"
        )));
    }

    Ok(&path[1..])
}

pub(crate) fn application_identity(target: &pathlink::Link) -> tc_error::TCResult<pathlink::Link> {
    let (path, suffix) = split_application_link(target)?;
    if suffix.is_none() {
        return Err(tc_error::TCError::bad_request(
            "application target has no terminal version",
        ));
    }

    let path = pathlink::PathBuf::from_slice(path);
    Ok(match target.host().cloned() {
        Some(host) => pathlink::Link::new(host, path),
        None => path.into(),
    })
}

/// Return the application path including its root, and a suffix only for versioned paths.
pub(crate) fn split_application_link(
    target: &pathlink::Link,
) -> tc_error::TCResult<(&[tc_ir::Id], Option<&[pathlink::PathSegment]>)> {
    let path = target.path();
    if application_root(target).is_none() {
        return Err(tc_error::TCError::bad_request(
            "expected an application root",
        ));
    }

    let version = path[1..]
        .iter()
        .position(|segment| semver::Version::parse(segment.as_str()).is_ok())
        .map(|offset| offset + 1);
    let structural_end = version.map_or(path.len(), |version| version + 1);
    if version.is_some_and(|version| version < 3) {
        return Err(tc_error::TCError::bad_request(
            "an application identity requires a publisher and resource before its version",
        ));
    }

    for segment in &path[1..structural_end] {
        if reserved_segment(segment) {
            return Err(tc_error::TCError::bad_request(format!(
                "{} is a reserved application segment",
                segment.as_str()
            )));
        }
    }

    let suffix = version.map(|version| &path[version + 1..]);
    Ok((&path[..structural_end], suffix))
}

pub(crate) fn transaction_path(txn_id: tc_ir::TxnId) -> pathlink::PathBuf {
    pathlink::PathBuf::from(pathlink::path_label(&["host", "txn"])).append(
        txn_id
            .to_string()
            .parse::<tc_ir::Id>()
            .expect("transaction ID"),
    )
}

#[cfg(feature = "http-client")]
pub(crate) fn append_kernel_txn_id(
    url: &mut url::Url,
    txn_id: tc_ir::TxnId,
) -> tc_error::TCResult<String> {
    if url
        .query_pairs()
        .any(|(key, _)| key.eq_ignore_ascii_case("txn_id"))
    {
        return Err(tc_error::TCError::bad_request(
            "outbound targets must not include txn_id; it is supplied by the kernel".to_string(),
        ));
    }

    url.query_pairs_mut()
        .append_pair("txn_id", &txn_id.to_string());

    Ok(url.as_str().to_string())
}

pub(crate) fn is_auth_context(target: &pathlink::Link) -> bool {
    target.host().is_none()
        && target
            .path()
            .iter()
            .map(|id| id.as_str())
            .eq(HOST_AUTH_CONTEXT[..].iter().copied())
}
