use std::time::Duration;

use hyper::{Body, Request, header, rt::Executor};
use tower::Service;

use super::{KernelService, Transport};
use crate::{Kernel, Method};

impl KernelService {
    pub(crate) async fn new(kernel: Kernel) -> Self {
        let permit = kernel.resources().admit_connection().await.unwrap();
        Self {
            kernel,
            _connection: permit,
        }
    }
}

#[tokio::test]
async fn a_decision_requires_zero_payload_bytes_even_without_a_length() {
    use hyper::StatusCode;

    let kernel = crate::txn::test_kernel("decision-body").await;
    let txn = kernel.test_txn().await;
    kernel.test_classes().claim(&txn).await.unwrap();
    let bearer = kernel.test_txn_server().test_decision_bearer(&txn);
    let mut service = KernelService::new(kernel.clone()).await;

    for (payload, content, expected) in [
        (" ", "application/json", StatusCode::CONFLICT),
        ("null", "application/json", StatusCode::CONFLICT),
        ("x", "text/plain", StatusCode::UNSUPPORTED_MEDIA_TYPE),
        ("", "text/plain", StatusCode::NO_CONTENT),
    ] {
        let chunks = futures::stream::iter(["", payload].map(Ok::<_, std::io::Error>));
        for body in [Body::wrap_stream(chunks), Body::from(payload)] {
            let request = Request::put(format!("/class?txn_id={}", txn.id()))
                .header(header::AUTHORIZATION, format!("Bearer {bearer}"))
                .header(header::CONTENT_TYPE, content)
                .body(body)
                .unwrap();

            assert_eq!(service.call(request).await.unwrap().status(), expected);
        }
    }

    kernel.shutdown().await;
}

#[tokio::test]
async fn signed_decisions_can_complete_while_ordinary_admission_is_occupied() {
    use hyper::StatusCode;

    use crate::TransactionOutcome;

    async fn host(
        name: &str,
        outcome: TransactionOutcome,
    ) -> (Kernel, KernelService, Request<Body>) {
        let mut limits = crate::HostLimits::default();
        limits.ingress.in_flight_requests = 1;
        let kernel =
            crate::txn::test_kernel_with_limits(name, crate::txn::test_workspace(name), limits)
                .await;

        let txn = kernel.test_txn().await;
        kernel.test_classes().claim(&txn).await.unwrap();
        txn.lock_coordinator(outcome).unwrap().unwrap();
        let request = Request::builder()
            .method(if outcome.commits() { "PUT" } else { "DELETE" })
            .uri(format!("/class?txn_id={}", txn.id()))
            .header(
                header::AUTHORIZATION,
                format!("Bearer {}", txn.test_bearer()),
            )
            .body(Body::empty())
            .unwrap();

        let service = KernelService::new(kernel.clone()).await;
        (kernel, service, request)
    }

    let (a, mut a_http, commit) = host("saturated-commit", TransactionOutcome::Commit).await;
    let (b, mut b_http, rollback) = host("saturated-rollback", TransactionOutcome::Rollback).await;
    let continuation = a.test_txn().await;
    a.test_classes().claim(&continuation).await.unwrap();
    let path = format!("/class?txn_id={}", continuation.id());
    let slots = (
        a.admit_projection(a.deadline()).await.unwrap(),
        b.admit_projection(b.deadline()).await.unwrap(),
    );

    let mut waiting =
        std::pin::pin!(a.begin_request(Method::Put, &path, Some(continuation.test_bearer()),));

    // An authenticated ordinary continuation must give up the reserve while
    // waiting for ordinary capacity.
    assert!(futures::poll!(&mut waiting).is_pending());
    let (commit, rollback) = tokio::join!(a_http.call(commit), b_http.call(rollback));
    drop(slots);
    assert_eq!(commit.unwrap().status(), StatusCode::NO_CONTENT);
    assert_eq!(rollback.unwrap().status(), StatusCode::NO_CONTENT);
    drop(waiting.await.unwrap());
    tokio::join!(a.shutdown(), b.shutdown());
}

#[cfg(feature = "http-client")]
#[tokio::test]
async fn enabled_http_protocols_stream_native_results_and_shutdown() {
    const ADD: pathlink::PathLabel =
        pathlink::path_label(&["state", "scalar", "value", "number", "add"]);

    let kernel = crate::txn::test_kernel("http-protocols").await;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopping) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(
        super::HttpServer::new(kernel.clone())
            .serve_listener_with_shutdown(listener, async { stopping.await.unwrap() }),
    );

    for version in [
        hyper::Version::HTTP_11,
        #[cfg(feature = "http2")]
        hyper::Version::HTTP_2,
    ] {
        let builder = hyper::Client::builder();
        #[cfg(feature = "http2")]
        let builder = {
            let mut builder = builder;
            builder.http2_only(version == hyper::Version::HTTP_2);
            builder
        };

        let client = builder.build_http();
        let path = pathlink::PathBuf::from(ADD);
        let request = Request::builder()
            .uri(format!("http://{address}{path}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("[19,23]"))
            .unwrap();

        let response = tokio::time::timeout(Duration::from_secs(5), client.request(request))
            .await
            .unwrap()
            .unwrap();

        assert_eq!(response.version(), version);
        assert_eq!(response.status(), hyper::StatusCode::OK);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        let value: tc_value::Value = tokio::time::timeout(
            Duration::from_secs(5),
            destream_json::try_decode((), response.into_body()),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(value, tc_value::Value::from(42_u64));

        let ambiguous = Request::get(format!("http://{address}{path}"))
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::CONTENT_TYPE, "application/tbon")
            .body(Body::from("[19,23]"))
            .unwrap();

        let response = tokio::time::timeout(Duration::from_secs(5), client.request(ambiguous))
            .await
            .unwrap()
            .unwrap();

        assert_eq!(response.status(), hyper::StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    kernel.shutdown().await;
}

#[tokio::test]
async fn expired_upload_releases_request_during_shutdown() {
    let name = "stalled-upload-drain";
    let mut limits = crate::HostLimits {
        transaction_ttl: Duration::from_millis(500),
        ..Default::default()
    };

    limits.execution.request_deadline = Duration::from_secs(10);
    let kernel =
        crate::txn::test_kernel_with_limits(name, crate::txn::test_workspace(name), limits).await;

    let mut service = KernelService::new(kernel.clone()).await;
    let (polled, entered) = tokio::sync::oneshot::channel();
    let mut polled = Some(polled);
    let body = Body::wrap_stream(futures::stream::poll_fn(move |_| {
        if let Some(polled) = polled.take() {
            polled.send(()).unwrap();
        }

        std::task::Poll::<Option<Result<bytes::Bytes, std::io::Error>>>::Pending
    }));

    let response = tokio::spawn(
        service.call(
            Request::builder()
                .method("PUT")
                .uri("/state")
                .header(header::CONTENT_TYPE, "application/json")
                .body(body)
                .unwrap(),
        ),
    );

    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .unwrap()
        .unwrap();

    kernel.begin_shutdown();
    let (response, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(response, kernel.shutdown())
    })
    .await
    .unwrap();

    assert_eq!(
        response.unwrap().unwrap().status(),
        hyper::StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn cancelling_transport_drops_unfinished_response_ownership() {
    let kernel: Kernel = crate::txn::test_kernel("stalled-response-drain").await;
    let request = kernel
        .begin_request(Method::Get, "/state", None)
        .await
        .unwrap();

    let transport = Transport::default();
    let (send, started) = tokio::sync::oneshot::channel();
    transport.execute(async move {
        let _request = request;
        send.send(()).unwrap();
        std::future::pending::<()>().await;
    });

    started.await.unwrap();
    kernel.begin_shutdown();
    {
        let drain = kernel.shutdown();
        tokio::pin!(drain);
        assert!(futures::poll!(&mut drain).is_pending());
    }

    transport.stop.cancel();
    transport.tasks.close();
    tokio::time::timeout(Duration::from_secs(5), async {
        transport.tasks.wait().await;
        kernel.shutdown().await;
    })
    .await
    .unwrap();

    assert!(transport.tasks.is_empty());
}

#[tokio::test]
async fn http_shutdown_waits_for_an_admitted_upload_deadline() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let name = "http-upload-drain";
    let mut limits = crate::HostLimits::default();
    limits.ingress.active_connections = 1;
    limits.execution.request_deadline = Duration::from_millis(500);
    let kernel =
        crate::txn::test_kernel_with_limits(name, crate::txn::test_workspace(name), limits).await;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopping) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(
        super::HttpServer::new(kernel.clone())
            .serve_listener_with_shutdown(listener, async { stopping.await.unwrap() }),
    );

    let mut idle = tokio::net::TcpStream::connect(address).await.unwrap();
    idle.write_all(b"GET /host/health HTTP/1.1\r\nHost: local")
        .await
        .unwrap();

    let earliest_deadline = kernel.deadline();
    let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
    client.write_all(b"PUT /service HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 1\r\nExpect: 100-continue\r\n\r\n").await.unwrap();
    // Hyper sends Continue when the admitted handler begins polling the body.
    // This coordinates shutdown with admission without sleeping or racing a send.
    let mut response = [0; b"HTTP/1.1 100 Continue\r\n\r\n".len()];
    tokio::time::timeout(Duration::from_secs(5), client.read_exact(&mut response))
        .await
        .unwrap()
        .unwrap();

    assert_eq!(&response, b"HTTP/1.1 100 Continue\r\n\r\n");
    let mut end = [0];
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), idle.read(&mut end))
            .await
            .unwrap()
            .unwrap(),
        0
    );

    stop.send(()).unwrap();
    kernel.shutdown_started().await;
    assert!(
        !task.is_finished(),
        "accepted upload must drain before transport cancellation"
    );

    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    assert!(
        earliest_deadline.is_expired(),
        "stalled upload retains its original deadline"
    );

    kernel.shutdown().await;
}

#[tokio::test]
async fn host_response_holds_admission_until_drop_or_body_expiry() {
    use hyper::body::HttpBody;

    let name = "host-response-admission";
    let mut limits = crate::HostLimits::default();
    limits.ingress.in_flight_requests = 1;
    limits.execution.request_deadline = Duration::from_millis(500);
    let kernel =
        crate::txn::test_kernel_with_limits(name, crate::txn::test_workspace(name), limits).await;

    let mut service = KernelService::new(kernel.clone()).await;
    let health = || {
        Request::get(crate::uri::HOST_HEALTH)
            .body(Body::empty())
            .unwrap()
    };

    let id = kernel.test_txn().await.id();
    for path in [
        &format!("/healthz?txn_id={id}")[..],
        "/host/metrics?txn_id=invalid",
        "/host/public_key?key=%22a%22&KEY=%22b%22",
    ] {
        let request = Request::get(path).body(Body::empty()).unwrap();
        assert_eq!(service.call(request).await.unwrap().status(), 400);
    }

    let held = service.call(health()).await.unwrap();
    assert_eq!(held.status(), 200);
    let mut waiting = service.call(health());
    assert!(futures::poll!(&mut waiting).is_pending());
    drop(held);
    let mut response = waiting.await.unwrap();
    assert_eq!(response.status(), 200);

    // Neither expiry nor shutdown can depend on another poll from Hyper.
    tokio::time::sleep_until(kernel.deadline().instant()).await;
    let mut next = service.call(health()).await.unwrap();
    assert_eq!(next.status(), 200);

    assert!(response.body_mut().data().await.unwrap().is_err());
    assert!(response.body_mut().data().await.is_none());

    tokio::time::timeout(Duration::from_secs(2), kernel.shutdown())
        .await
        .unwrap();

    assert!(next.body_mut().data().await.unwrap().is_err());
}

#[tokio::test]
async fn shared_request_errors_release_admission_before_shutdown() {
    let kernel = crate::txn::test_kernel("shared-http-errors").await;
    let mut service = KernelService::new(kernel.clone()).await;
    for prefix in ["", "["] {
        let chunks =
            futures::stream::iter([Ok(prefix), Err(std::io::Error::other("upload failed"))]);

        let request = Request::get("/state")
            .body(Body::wrap_stream(chunks))
            .unwrap();

        assert_eq!(service.call(request).await.unwrap().status(), 400);
    }

    for (path, content_type, body) in [
        ("/lib", "Application/Json; charset=utf-8", "{"),
        ("/class", "application/json", "{}"),
        ("/service", "application/json", "{}"),
        ("/lib", "application/wasm", ""),
        ("/service", "text/plain", "definition"),
        ("/state", "application/json", "{"),
    ] {
        let response = service
            .call(
                Request::builder()
                    .method(if path == "/state" { "GET" } else { "PUT" })
                    .uri(path)
                    .header(header::CONTENT_TYPE, content_type)
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(
            response.status(),
            if content_type == "text/plain" {
                hyper::StatusCode::UNSUPPORTED_MEDIA_TYPE
            } else {
                hyper::StatusCode::BAD_REQUEST
            },
            "{path}: {content_type}"
        );

        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        hyper::body::to_bytes(response.into_body()).await.unwrap();
    }

    for (accept, status, media_type) in [
        ("application/tbon", 200, Some("application/tbon")),
        (
            "application/tbon, application/json",
            200,
            Some("application/json"),
        ),
        (
            "application/json;q=0, */*;q=0.5",
            200,
            Some("application/tbon"),
        ),
        ("text/plain", 406, None),
    ] {
        let response = service
            .call(
                Request::builder()
                    .uri(crate::uri::HOST_HEALTH)
                    .header(header::ACCEPT, accept)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status().as_u16(), status, "{accept}");
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .map(|value| value.to_str().unwrap()),
            media_type,
        );

        assert_eq!(response.headers()[header::VARY], "accept");
        if media_type == Some("application/tbon") {
            tbon::de::try_decode::<_, _, tc_ir::Scalar>((), response.into_body())
                .await
                .unwrap();
        }
    }

    tokio::time::timeout(Duration::from_secs(5), kernel.shutdown())
        .await
        .unwrap();
}
