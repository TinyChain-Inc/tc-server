use std::collections::{BTreeMap, BTreeSet};

use pathlink::Link;
use tc_error::{TCError, TCResult};
use tc_ir::{Method, Scalar};

use crate::uri;

pub(crate) struct DependencyScope {
    identity: Link,
    dependencies: BTreeMap<Link, BTreeSet<Method>>,
}

impl DependencyScope {
    pub(crate) fn new<'a>(identity: Link, members: impl IntoIterator<Item = &'a Scalar>) -> Self {
        let mut scope = Self {
            identity,
            dependencies: BTreeMap::new(),
        };

        for member in members {
            member.visit_referenced_methods(&mut |target, method| {
                if !uri::within_application(&scope.identity, target)
                    && let Ok(link) = uri::application_identity(target)
                {
                    scope.dependencies.entry(link).or_default().insert(method);
                }
            });
        }

        scope
    }

    pub(crate) fn identity(&self) -> &Link {
        &self.identity
    }

    pub(super) fn restricts_writes(&self, method: Method) -> bool {
        matches!(method, Method::Put | Method::Delete)
            && uri::application_root(&self.identity) == Some("service")
    }

    pub(super) fn authorize(
        &self,
        target: &Link,
        method: Method,
        write_scope: Option<&Self>,
    ) -> TCResult<&Link> {
        if target
            .path()
            .first()
            .is_some_and(|root| root.as_str() == "host")
        {
            if target.host().is_some() {
                return Err(TCError::unauthorized(
                    "cross-host /host access is not allowed from application routes",
                ));
            }

            return Err(if uri::is_auth_context(target) {
                TCError::method_not_allowed(method, target)
            } else {
                TCError::not_found(target)
            });
        }

        // Links sort by host, then by path segments. Exact versioned identities
        // cannot nest, so only the nearest predecessor can contain this target.
        let grant = if uri::within_application(&self.identity, target) {
            Some(&self.identity)
        } else {
            self.dependencies
                .range(..=target)
                .next_back()
                .filter(|(link, methods)| {
                    uri::within_application(link, target) && methods.contains(&method)
                })
                .map(|(link, _)| link)
        };

        // Parse only denied targets to preserve malformed-target and deletion errors.
        let identity = match grant {
            Some(identity) => identity,
            None => &uri::application_identity(target)?,
        };

        if method == Method::Delete && target == identity {
            return Err(TCError::bad_request(
                "application deletion must be a top-level request",
            ));
        }

        let identity = grant
            .ok_or_else(|| TCError::unauthorized(format!("unauthorized dependency {identity}")))?;

        if method != Method::Get && write_scope.is_some_and(|scope| scope.identity() != identity) {
            return Err(TCError::bad_request(
                "Service PUT and DELETE methods may only read other applications",
            ));
        }

        Ok(identity)
    }
}
