use std::{io, sync::Arc, time::Duration};

use bytes::Bytes;
use futures::stream::{self, StreamExt, TryStreamExt};
use hyper::{Body, body::HttpBody, header};
use tc_ir::Scalar;
use tc_value::class::NativeClass;

use crate::{
    Deadline, HostLimits,
    http_body::{Format, request_body},
};

#[tokio::test]
async fn fragmented_uploads_share_admission_before_reading() {
    use std::{
        sync::atomic::{AtomicBool, Ordering},
        task::Poll,
    };

    use crate::http::{ContentType, parse::decode_body};

    let encoded = br#"{"/service/example/catalog/1.0.0":"catalog"}"#;
    let name = "fragmented-installations";
    let mut limits = HostLimits::default();
    limits.ingress.application_in_flight_bytes = encoded.len();
    let kernel =
        crate::txn::test_kernel_with_limits(name, crate::txn::test_workspace(name), limits).await;

    let first = kernel
        .begin_request(crate::Method::Put, "/service", None)
        .await
        .unwrap();

    let second = kernel
        .begin_request(crate::Method::Put, "/service", None)
        .await
        .unwrap();

    let (resume, tail) = tokio::sync::oneshot::channel();
    let input = stream::once(async { Ok::<_, io::Error>(Bytes::from_static(&encoded[..17])) })
        .chain(stream::once(async move {
            tail.await.unwrap();
            Ok(Bytes::from_static(&encoded[17..]))
        }));

    let input = Body::wrap_stream(input);
    let format = ContentType::State(Format::Json);

    let polled = Arc::new(AtomicBool::new(false));
    let other = stream::poll_fn({
        let polled = Arc::clone(&polled);
        move |_| {
            let first = !polled.swap(true, Ordering::Relaxed);
            Poll::Ready(first.then(|| Ok::<_, io::Error>(Bytes::from_static(b"{"))))
        }
    });

    let decode =
        async |body: Body, txn: &crate::TxnHandle, limit, installation: Option<pathlink::Label>| {
            decode_body(body, txn, limit, installation, format).await
        };

    let mut upload = Box::pin(first.execute(async move |_| Ok(Some((input, None))), decode));
    assert!(futures::poll!(&mut upload).is_pending());
    let mut waiting = Box::pin(second.execute(
        async move |_| Ok(Some((Body::wrap_stream(other), None))),
        decode,
    ));

    assert!(futures::poll!(&mut waiting).is_pending());
    assert!(!polled.load(Ordering::Relaxed));

    resume.send(()).unwrap();
    // The complete definition reaches authorization, freeing admission for the malformed one.
    assert!(
        matches!(upload.await, Err(error) if error.code() == tc_error::ErrorKind::Unauthorized)
    );

    assert!(
        matches!(waiting.await, Ok(Err(error)) if error.code() == tc_error::ErrorKind::BadRequest)
    );

    assert!(polled.load(Ordering::Relaxed));

    for exact in [Some(encoded.len() + 1), None] {
        let oversized = kernel
            .begin_request(crate::Method::Put, "/service", None)
            .await
            .unwrap();

        let input = Body::wrap_stream(stream::iter([
            Ok::<_, io::Error>(Bytes::from_static(encoded)),
            Ok(Bytes::from_static(b" ")),
        ]));

        let error = match oversized
            .execute(async move |_| Ok(Some((input, exact))), decode)
            .await
        {
            Err(error) | Ok(Err(error)) => error,
            Ok(Ok(_)) => panic!("oversized application was admitted"),
        };

        assert_eq!(error.code(), tc_error::ErrorKind::PayloadTooLarge);
        assert_eq!(
            error.pressure().unwrap().resource(),
            "/host/resource/request/body"
        );
    }

    kernel.shutdown().await;
}

#[tokio::test]
async fn bounded_stream_preserves_payload_limit_errors() {
    let input = stream::iter(
        [b"".as_slice(), b"abcd", b"e"].map(|bytes| Ok::<_, io::Error>(Bytes::from_static(bytes))),
    );

    let (source, _) = request_body(Body::wrap_stream(input), None)
        .await
        .unwrap()
        .unwrap();

    let mut body = crate::http_body::BoundedBody::new(source, 4);
    assert_eq!(body.try_next().await.unwrap().unwrap(), "abcd");

    assert!(body.try_next().await.is_err());
    assert!(body.exceeded());
}

#[tokio::test]
async fn shared_decoder_preserves_application_and_native_representations() {
    use crate::http::{ContentType, parse::decode_body};

    let kernel = crate::txn::test_kernel("shared-http-decoder").await;

    for root in ["/lib", "/class", "/service"] {
        let guard = kernel
            .begin_request(crate::Method::Put, root, None)
            .await
            .unwrap();

        let encoded = format!(r#"{{"{root}/example/item/1.0.0":"definition"}}"#);
        let request = hyper::Request::builder().body(Body::from(encoded)).unwrap();

        let format = ContentType::from_headers(request.headers()).unwrap();
        let state = decode_body(
            request.into_body(),
            guard.txn(),
            1024,
            crate::uri::installation_root(crate::Method::Put, &root.parse().unwrap()),
            format,
        )
        .await
        .unwrap();

        assert!(
            matches!(&state, crate::State::Tuple(values) if values.len() == 2),
            "{root}"
        );
    }

    let guard = kernel
        .begin_request(crate::Method::Put, "/lib", None)
        .await
        .unwrap();

    let bytes = b"\0asm\x01\0\0\0";
    let request = hyper::Request::builder()
        .header(header::CONTENT_TYPE, "Application/Wasm; version=1")
        .body(Body::from(bytes.as_slice()))
        .unwrap();

    let format = ContentType::from_headers(request.headers()).unwrap();
    let state = decode_body(
        request.into_body(),
        guard.txn(),
        1024,
        Some(pathlink::label("lib")),
        format,
    )
    .await
    .unwrap();

    assert!(matches!(&state, crate::State::Tuple(values) if values.len() == 2));
    drop(guard);

    for format in [Format::Json, Format::Tbon] {
        let guard = kernel
            .begin_request(crate::Method::Get, "/state", None)
            .await
            .unwrap();

        let body = hyper::Body::wrap_stream(format.encode(Scalar::default()));
        let state = decode_body(body, guard.txn(), 1024, None, ContentType::State(format))
            .await
            .unwrap();

        assert!(matches!(
            state,
            crate::State::Scalar(Scalar::Value(tc_value::Value::None))
        ));
    }

    kernel.shutdown().await;
}

#[tokio::test]
async fn expired_response_rejects_ready_chunks_and_releases_request() {
    let name = "ready-response-deadline";
    let mut limits = HostLimits::default();
    limits.ingress.in_flight_requests = 1;
    limits.execution.request_deadline = Duration::from_millis(500);
    let kernel =
        crate::txn::test_kernel_with_limits(name, crate::txn::test_workspace(name), limits).await;

    let target = tc_value::ValueType::None.path().to_string();
    let deadline = Deadline::after(Duration::from_millis(150));
    let request = kernel
        .begin_request_at(deadline, crate::Method::Get, &target, None)
        .await
        .unwrap();

    assert_eq!(request.txn().deadline().instant(), deadline.instant());
    let state = crate::State::Tuple(
        (0_u64..256)
            .map(|value| crate::State::from(tc_value::Value::from(value)))
            .collect(),
    );

    let mut response = super::request_response(Some(request.into_response(state)), Format::Tbon)
        .await
        .unwrap();

    response.body_mut().data().await.unwrap().unwrap();

    // The source can immediately produce more output after the original deadline.
    // The idle body must release admission without another poll from Hyper.
    drop(kernel.admit_projection(kernel.deadline()).await.unwrap());
    assert!(deadline.is_expired());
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
            .begin_request(crate::Method::Get, &target, None)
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

        let stream = request
            .into_response(crate::State::default())
            .encode(|_| source.boxed())
            .await
            .unwrap();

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

    // An admitted response may reach the transport after shutdown has revoked idle cursors.
    let response = kernel
        .begin_request(crate::Method::Get, &target, None)
        .await
        .unwrap()
        .into_response(crate::State::default());

    let shutdown = kernel.shutdown();
    tokio::pin!(shutdown);

    assert!(futures::poll!(&mut shutdown).is_pending());
    let mut body = response
        .encode(|_| stream::pending::<io::Result<Bytes>>().boxed())
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(2), shutdown)
        .await
        .unwrap();

    assert!(body.next().await.unwrap().is_err());
}
