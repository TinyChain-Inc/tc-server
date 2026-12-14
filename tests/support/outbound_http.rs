use super::*;
use crate::http::Format;

const DEFAULT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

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
        .body(Format::Tbon.body(error))
        .unwrap();

    let decoded = match check_status(response, crate::Deadline::after(DEFAULT_TIMEOUT), 1024).await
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

    let error = match check_status(response, crate::Deadline::after(DEFAULT_TIMEOUT), 1024).await {
        Ok(_) => panic!("expected malformed remote error"),
        Err(error) => error,
    };

    assert_eq!(error.code(), tc_error::ErrorKind::BadGateway);
}
