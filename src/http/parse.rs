use futures::TryStreamExt;
use hyper::{HeaderMap, body::HttpBody, header};
use tc_error::{TCError, TCResult};
use tokio::sync::OwnedSemaphorePermit;

use super::{ContentType, Format, Request};
use crate::BodyContract;

pub(crate) fn parse_bearer_token(req: &Request) -> Option<String> {
    req.headers()
        .get(header::AUTHORIZATION)?
        .to_str()
        .ok()
        .and_then(crate::auth::bearer_token)
        .map(str::to_owned)
}

pub(super) fn accept(headers: &HeaderMap) -> Option<Format> {
    if !headers.contains_key(header::ACCEPT) {
        return Some(Format::Json);
    }

    // An exact range overrides a wildcard even when it excludes the type.
    let mut preferences = [(0, 0.0_f32); 2];
    for value in headers.get_all(header::ACCEPT) {
        for range in value.to_str().ok()?.split(',') {
            let mut parts = range.split(';').map(str::trim);
            let media = parts.next()?;
            let quality = match parts.next() {
                None => 1.0,
                Some(param) => match param.split_once('=') {
                    Some((key, value)) if key.eq_ignore_ascii_case("q") => {
                        let Ok(q) = value.parse::<f32>() else {
                            continue;
                        };

                        if !(0.0..=1.0).contains(&q) || parts.next().is_some() {
                            continue;
                        }

                        q
                    }
                    _ => continue,
                },
            };

            for (format, preferred) in [Format::Json, Format::Tbon]
                .into_iter()
                .zip(&mut preferences)
            {
                let specificity = if media.eq_ignore_ascii_case(format.media_type()) {
                    3
                } else if media.eq_ignore_ascii_case("application/*") {
                    2
                } else if media == "*/*" {
                    1
                } else {
                    continue;
                };

                if specificity > preferred.0
                    || (specificity == preferred.0 && quality > preferred.1)
                {
                    *preferred = (specificity, quality);
                }
            }
        }
    }

    let [(_, json), (_, tbon)] = preferences;
    if tbon > json {
        Some(Format::Tbon)
    } else if json > 0.0 {
        Some(Format::Json)
    } else {
        None
    }
}

/// Decode transport representations without selecting or executing an operation.
pub(crate) async fn decode_body(
    req: Request,
    request: &crate::BoundRequest,
    format: Option<ContentType>,
) -> TCResult<(Option<crate::State>, Option<OwnedSemaphorePermit>)> {
    let contract = request.body_contract();
    let (limit, admission) = match contract {
        BodyContract::Native(_) if req.body().size_hint().exact() == Some(0) => {
            return Ok((None, None));
        }
        BodyContract::Native(limit) => (limit, None),
        BodyContract::Installation(limit) => (limit, Some(request.application_admission())),
    };

    let mut body = crate::http_body::BoundedBody::new(req.into_body(), limit, admission);
    let result = match (contract, format) {
        (BodyContract::Installation(_), Some(ContentType::Wasm)) => (&mut body)
            .try_fold(Vec::new(), |mut bytes, chunk| async move {
                bytes.extend_from_slice(&chunk);
                Ok(bytes)
            })
            .await
            .map_err(|error| TCError::bad_request(error.to_string()))
            .and_then(|bytes| crate::wasm_installation(bytes.into())),
        (BodyContract::Installation(_), Some(ContentType::State(format))) => format
            .decode::<crate::Definition>((), &mut body)
            .await
            .map(Into::into)
            .map_err(TCError::bad_request),
        (BodyContract::Native(_), Some(ContentType::State(format))) => format
            .decode(request.txn().clone(), &mut body)
            .await
            .map_err(TCError::bad_request),
        _ => Err(TCError::bad_request("expected a State body")),
    };

    let state = result.map_err(|error| body.take_failure().unwrap_or(error))?;
    Ok((Some(state), body.permit.take()))
}
