use std::time::Duration;

use hyper::{Body, Request, header, rt::Executor};
use tower::Service;

use crate::{Kernel, Method};
use super::{KernelService, Transport};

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
    let kernel = crate::txn::test_kernel("stalled-upload-drain").await;
    let mut service = KernelService::new(kernel.clone());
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
                .uri("/service")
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
        .begin_request(Method::Get, "/state", true, None)
        .await
        .unwrap();

    let transport = Transport::new();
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

    let mut service = KernelService::new(kernel.clone());
    let health = || {
        Request::get(crate::uri::HOST_HEALTH)
            .body(Body::empty())
            .unwrap()
    };

    let held = service.call(health()).await.unwrap();
    assert_eq!(held.status(), 200);
    let mut waiting = service.call(health());
    assert!(futures::poll!(&mut waiting).is_pending());
    drop(held);
    let mut response = waiting.await.unwrap();
    assert_eq!(response.status(), 200);

    let deadline = kernel.deadline();
    let shutdown = kernel.shutdown();
    tokio::pin!(shutdown);
    assert!(futures::poll!(&mut shutdown).is_pending());
    tokio::time::sleep_until(deadline.instant()).await;
    assert!(response.body_mut().data().await.unwrap().is_err());
    assert!(response.body_mut().data().await.is_none());
    tokio::time::timeout(Duration::from_secs(2), shutdown)
        .await
        .unwrap();
}

#[tokio::test]
async fn shared_request_errors_release_admission_before_shutdown() {
    let kernel = crate::txn::test_kernel("shared-http-errors").await;
    let mut service = KernelService::new(kernel.clone());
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
