use std::{io, sync::Arc, time::Duration};

use bytes::Bytes;
use futures::stream::{self, StreamExt, TryStreamExt};
use hyper::{Body, body::HttpBody, header};
use tc_ir::Scalar;
use tc_value::class::NativeClass;

use crate::{
    Deadline, HostLimits, HostResources,
    http_body::{BoundedBody, Format},
};

fn resources(application_bytes: usize) -> HostResources {
    let mut limits = HostLimits::default();
    limits.ingress.application_in_flight_bytes = application_bytes;
    HostResources::new(limits).expect("host resources")
}

#[tokio::test]
async fn admitted_stream_decodes_fragmented_json_and_merges_capacity() {
    let encoded = br#"{"/service/example/catalog/1.0.0":"catalog"}"#;
    let resources = resources(encoded.len());

    let input = stream::iter([
        Ok::<_, io::Error>(Bytes::new()),
        Ok(Bytes::copy_from_slice(&encoded[..17])),
        Ok(Bytes::copy_from_slice(&encoded[17..])),
    ]);

    let mut body = BoundedBody::new(
        Body::wrap_stream(input),
        encoded.len(),
        Some(resources.application_admission(Deadline::after(Duration::from_secs(1)))),
    );

    let crate::literal::Definition(identity, definition) = destream_json::try_decode((), &mut body)
        .await
        .expect("streamed definition");

    assert_eq!(identity.to_string(), "/service/example/catalog/1.0.0");
    assert_eq!(definition, Scalar::from(tc_value::Value::from("catalog")));
    assert_eq!(
        body.permit.take().expect("admission").num_permits(),
        encoded.len()
    );
}

#[tokio::test]
async fn admitted_stream_preserves_payload_limit_errors() {
    let resources = resources(8);
    let input = stream::iter([Ok::<_, io::Error>(Bytes::from_static(b"abcde"))]);
    let mut body = BoundedBody::new(
        Body::wrap_stream(input),
        4,
        Some(resources.application_admission(Deadline::after(Duration::from_secs(1)))),
    );

    (&mut body)
        .try_collect::<Vec<_>>()
        .await
        .expect_err("oversized body");

    let error = body.take_failure().expect("structured body failure");
    assert_eq!(error.code(), tc_error::ErrorKind::PayloadTooLarge);
    assert!(body.permit.take().is_none());
}

#[tokio::test]
async fn admitted_stream_preserves_admission_saturation() {
    let resources = resources(1);
    let deadline = Deadline::after(Duration::from_millis(20));
    let _occupied = resources
        .admit_application_bytes(1, Deadline::after(Duration::from_secs(1)))
        .await
        .expect("occupy application admission");

    let input = stream::iter([Ok::<_, io::Error>(Bytes::from_static(b"a"))]);
    let mut body = BoundedBody::new(
        Body::wrap_stream(input),
        1,
        Some(resources.application_admission(deadline)),
    );

    (&mut body)
        .try_collect::<Vec<_>>()
        .await
        .expect_err("admission deadline");

    let error = body.take_failure().expect("structured body failure");
    assert_eq!(error.code(), tc_error::ErrorKind::Unavailable);
}

#[tokio::test]
async fn malformed_json_releases_its_admission_with_the_stream() {
    let resources = resources(1);
    {
        let input = stream::iter([Ok::<_, io::Error>(Bytes::from_static(b"{"))]);
        let mut body = BoundedBody::new(
            Body::wrap_stream(input),
            1,
            Some(resources.application_admission(Deadline::after(Duration::from_secs(1)))),
        );

        destream_json::try_decode::<_, _, crate::literal::Definition>((), &mut body)
            .await
            .expect_err("malformed definition");

        assert_eq!(body.permit.as_ref().expect("admission").num_permits(), 1);
    }

    let _released = resources
        .admit_application_bytes(1, Deadline::after(Duration::from_secs(1)))
        .await
        .expect("released admission");
}

#[tokio::test]
async fn shared_decoder_preserves_application_and_native_representations() {
    use crate::http::{ContentType, parse::decode_body};

    let kernel = crate::txn::test_kernel("shared-http-decoder").await;

    for root in ["/lib", "/class", "/service"] {
        let guard = kernel
            .begin_request(crate::Method::Put, root, false, None)
            .await
            .unwrap();

        let encoded = format!(r#"{{"{root}/example/item/1.0.0":"definition"}}"#);
        let request = hyper::Request::builder()
            .body(Body::from(encoded.clone()))
            .unwrap();

        let format = ContentType::from_headers(request.headers());
        let (state, permit) = decode_body(request, &guard, format).await.unwrap();

        assert!(
            matches!(&state.unwrap(), crate::State::Tuple(values) if values.len() == 2),
            "{root}"
        );

        assert_eq!(permit.unwrap().num_permits(), encoded.len(), "{root}");
    }

    let guard = kernel
        .begin_request(crate::Method::Put, "/lib", false, None)
        .await
        .unwrap();

    let bytes = b"\0asm\x01\0\0\0";
    let request = hyper::Request::builder()
        .header(header::CONTENT_TYPE, "Application/Wasm; version=1")
        .body(Body::from(bytes.as_slice()))
        .unwrap();

    let format = ContentType::from_headers(request.headers());
    let (state, permit) = decode_body(request, &guard, format).await.unwrap();

    assert!(matches!(&state.unwrap(), crate::State::Tuple(values) if values.len() == 2));
    assert_eq!(permit.unwrap().num_permits(), bytes.len());
    drop(guard);

    for (body, format, present) in [
        (Body::empty(), Format::Tbon, false),
        (Body::from("null"), Format::Json, true),
        (Format::Tbon.body(Scalar::default()), Format::Tbon, true),
    ] {
        let guard = kernel
            .begin_request(crate::Method::Get, "/state", !present, None)
            .await
            .unwrap();

        let request = hyper::Request::builder()
            .header(header::CONTENT_TYPE, format.media_type())
            .body(body)
            .unwrap();

        let format = ContentType::from_headers(request.headers());
        let (state, permit) = decode_body(request, &guard, format).await.unwrap();

        assert_eq!(state.is_some(), present);
        assert!(permit.is_none());
    }

    kernel.shutdown().await;
}

#[tokio::test]
async fn expired_response_rejects_ready_chunks_and_releases_request() {
    let name = "ready-response-deadline";
    let mut limits = HostLimits::default();
    limits.execution.request_deadline = Duration::from_millis(500);
    let kernel =
        crate::txn::test_kernel_with_limits(name, crate::txn::test_workspace(name), limits).await;

    let target = tc_value::ValueType::None.path().to_string();
    let deadline = Deadline::after(Duration::from_millis(150));
    let request = kernel
        .begin_request_at(deadline, crate::Method::Get, &target, true, None)
        .await
        .unwrap();

    assert_eq!(request.deadline().instant(), deadline.instant());
    let state = crate::State::Tuple(
        (0_u64..256)
            .map(|value| crate::State::from(tc_value::Value::from(value)))
            .collect(),
    );

    let mut response = super::native_state_response(request.into_response(state), Format::Tbon)
        .await
        .unwrap();

    response.body_mut().data().await.unwrap().unwrap();

    // The source can immediately produce more output after the original deadline.
    tokio::time::sleep_until(deadline.instant()).await;
    let error = response.body_mut().data().await.unwrap().unwrap_err();
    let error = std::error::Error::source(&error)
        .unwrap()
        .downcast_ref::<std::io::Error>()
        .unwrap();

    let error = error
        .get_ref()
        .unwrap()
        .downcast_ref::<tc_error::TCError>()
        .unwrap();

    assert_eq!(error.code(), tc_error::ErrorKind::Unavailable);
    assert!(response.body_mut().data().await.is_none());

    tokio::time::timeout(Duration::from_secs(2), kernel.shutdown())
        .await
        .unwrap();
}

#[tokio::test]
async fn response_delivers_a_ready_row_before_stall_and_releases_the_source() {
    let kernel = crate::txn::test_kernel("stalled-response-body").await;
    let target = tc_value::ValueType::None.path().to_string();

    for fail in [false, true] {
        let request = kernel
            .begin_request(crate::Method::Get, &target, true, None)
            .await
            .unwrap();

        let (resume, stalled) = tokio::sync::oneshot::channel();
        let guard = Arc::new(());
        let source_guard = Arc::downgrade(&guard);
        let source = stream::iter([b"[[1".as_slice(), b"],".as_slice()])
            .map(|bytes| Ok(Bytes::from_static(bytes)))
            .chain(stream::once(async move {
                let _guard = guard;
                let _ = stalled.await;
                Err(io::Error::new(io::ErrorKind::InvalidData, "source failed"))
            }));

        let stream = crate::kernel::guarded_stream(
            source.boxed(),
            request.deadline(),
            move || request.txn().check_active(),
            io::Error::other,
        );

        let mut response = super::stream_response(stream, Format::Json);
        let row = tokio::time::timeout(Duration::from_secs(1), async {
            let mut row = Vec::new();
            while row.len() < b"[[1],".len() {
                row.extend_from_slice(&response.body_mut().data().await.unwrap().unwrap());
            }

            row
        })
        .await
        .expect("the ready row must arrive before the source resumes");

        assert_eq!(row, b"[[1],");
        assert!(source_guard.upgrade().is_some());

        if fail {
            resume.send(()).unwrap();
            let error = response.body_mut().data().await.unwrap().unwrap_err();
            let source = std::error::Error::source(&error)
                .unwrap()
                .downcast_ref::<io::Error>()
                .unwrap();

            assert_eq!(source.kind(), io::ErrorKind::InvalidData);
            assert!(response.body_mut().data().await.is_none());
        }

        drop(response);
        assert!(source_guard.upgrade().is_none());
    }

    tokio::time::timeout(Duration::from_secs(2), kernel.shutdown())
        .await
        .unwrap();
}
