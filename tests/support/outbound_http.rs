use super::*;
use crate::http::Format;

const DEFAULT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

#[tokio::test]
async fn mutation_responses_match_the_request_installation() {
    use hyper::StatusCode;

    let chunks = futures::stream::iter([Err::<bytes::Bytes, _>(std::io::Error::other(
        "response failed",
    ))]);

    let response = hyper::Response::new(hyper::Body::wrap_stream(chunks));
    let error = mutation(
        response,
        None,
        crate::Deadline::after(DEFAULT_TIMEOUT),
        1024,
    )
    .await
    .unwrap_err();

    assert_eq!(error.code(), tc_error::ErrorKind::BadGateway);

    for (installation, status, body, valid) in [
        (None, StatusCode::OK, "null", true),
        (None, StatusCode::OK, "42", false),
        (None, StatusCode::NO_CONTENT, "", false),
        (
            Some(pathlink::label("class")),
            StatusCode::OK,
            "null",
            false,
        ),
        (
            Some(pathlink::label("lib")),
            StatusCode::NO_CONTENT,
            "",
            true,
        ),
        (
            Some(pathlink::label("lib")),
            StatusCode::NO_CONTENT,
            "null",
            false,
        ),
        (
            Some(pathlink::label("class")),
            StatusCode::ACCEPTED,
            "",
            false,
        ),
    ] {
        let response = hyper::Response::builder()
            .status(status)
            .body(hyper::Body::from(body))
            .unwrap();

        let deadline = crate::Deadline::after(DEFAULT_TIMEOUT);
        let result = match check_status(response, deadline, 1024, true).await {
            Ok(response) => mutation(response, installation, deadline, 1024).await,
            Err(error) => Err(error),
        };

        if valid {
            result.unwrap();
        } else {
            assert_eq!(result.unwrap_err().code(), tc_error::ErrorKind::BadGateway);
        }
    }
}

#[tokio::test]
async fn preserves_remote_pressure_metadata() {
    let error = TCError::resource_unavailable(
        "busy",
        tc_error::Pressure::new("/host/resource/rpc", tc_error::PressureReason::Saturated)
            .with_retry_after_ms(250),
    );

    let response = hyper::Response::builder()
        .status(hyper::StatusCode::SERVICE_UNAVAILABLE)
        .header(hyper::header::CONTENT_TYPE, "Application/Tbon; version=1")
        .body(hyper::Body::wrap_stream(Format::Tbon.encode(error)))
        .unwrap();

    let decoded = match check_status(
        response,
        crate::Deadline::after(DEFAULT_TIMEOUT),
        1024,
        true,
    )
    .await
    {
        Ok(_) => panic!("expected remote error"),
        Err(error) => error,
    };

    assert_eq!(decoded.code(), tc_error::ErrorKind::Unavailable);
    let pressure = decoded.pressure().unwrap();
    assert_eq!(pressure.resource(), "/host/resource/rpc");
    assert_eq!(pressure.retry_after_ms(), Some(250));
}

#[tokio::test]
async fn rejects_noncanonical_remote_errors() {
    let response = hyper::Response::builder()
        .status(hyper::StatusCode::BAD_REQUEST)
        .body(hyper::Body::from("not JSON"))
        .unwrap();

    let error = match check_status(
        response,
        crate::Deadline::after(DEFAULT_TIMEOUT),
        1024,
        true,
    )
    .await
    {
        Ok(_) => panic!("expected malformed remote error"),
        Err(error) => error,
    };

    assert_eq!(error.code(), tc_error::ErrorKind::BadGateway);
}

#[tokio::test]
async fn protects_replica_membership_when_error_bodies_are_invalid() {
    use hyper::StatusCode;

    for (status, kind) in [
        (StatusCode::REQUEST_TIMEOUT, ErrorKind::Timeout),
        (StatusCode::GATEWAY_TIMEOUT, ErrorKind::Timeout),
        (StatusCode::CONFLICT, ErrorKind::Conflict),
        (StatusCode::PAYLOAD_TOO_LARGE, ErrorKind::PayloadTooLarge),
        (StatusCode::TOO_MANY_REQUESTS, ErrorKind::TooManyRequests),
        (StatusCode::SERVICE_UNAVAILABLE, ErrorKind::Unavailable),
    ] {
        for (body, complete) in [
            (hyper::Body::empty(), true),
            (hyper::Body::from("invalid"), false),
            (
                hyper::Body::wrap_stream(Format::Json.encode(TCError::bad_request("mismatch"))),
                true,
            ),
        ] {
            let response = hyper::Response::builder()
                .status(status)
                .body(body)
                .unwrap();

            let error = check_status(
                response,
                crate::Deadline::after(DEFAULT_TIMEOUT),
                1024,
                complete,
            )
            .await
            .unwrap_err();

            assert_eq!(error.code(), kind);
        }
    }
}
