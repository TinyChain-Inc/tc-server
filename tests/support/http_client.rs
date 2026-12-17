use safecast::TryCastFrom;
use tc_state::State;

use super::*;

async fn decode_state_response(
    response: hyper::Response<hyper::Body>,
    txn: &crate::TxnHandle,
) -> TCResult<crate::State> {
    crate::outbound_http::decode(
        response,
        txn.clone(),
        txn.deadline(),
        txn.request_body_limit(),
    )
    .await
}

#[tokio::test]
async fn explicit_null_is_an_ordinary_request_body() {
    let txn = crate::txn::test_txn("http-rpc-null").await;
    let body = encode_state_body(State::default(), txn)
        .await
        .expect("encode explicit null");

    let decoded: Scalar = tbon::de::try_decode((), body).await.unwrap();
    assert_eq!(decoded, Scalar::Value(tc_value::Value::None));
}

#[tokio::test]
async fn byte_responses_use_state_codec_and_encoded_bound() {
    let txn = crate::txn::test_txn("http-rpc-bytes").await;
    let bytes = std::sync::Arc::<[u8]>::from([0, 1, 255]);
    let body = encode_state_body(
        State::from(tc_value::Value::from(bytes.clone())),
        txn.clone(),
    )
    .await
    .unwrap();

    let response = |body| {
        hyper::Response::builder()
            .header(hyper::header::CONTENT_TYPE, Format::Tbon.media_type())
            .body(hyper::Body::wrap_stream(body))
            .unwrap()
    };

    let state = decode_state_response(response(body), &txn).await.unwrap();

    let value = tc_value::Value::opt_cast_from(state).unwrap();
    assert_eq!(value, tc_value::Value::from(bytes));

    // The bound covers the encoded State, not just its underlying byte payload.
    let bytes = std::sync::Arc::<[u8]>::from(vec![255; txn.request_body_limit()]);
    let body = encode_state_body(State::from(tc_value::Value::from(bytes)), txn.clone())
        .await
        .unwrap();

    let error = decode_state_response(response(body), &txn)
        .await
        .unwrap_err();

    assert_eq!(error.code(), tc_error::ErrorKind::PayloadTooLarge);
}

#[cfg(feature = "http-server")]
#[tokio::test]
async fn bootstrap_membership_comparison_ignores_wire_order_and_rejects_duplicates() {
    let record = |endpoint: &str| {
        let peer = crate::replication::test_replica(endpoint);
        vec![
            tc_value::Value::from(endpoint.to_string()),
            tc_value::Value::from("https://peer.example".to_string()),
            tc_value::Value::from(peer.actor_id().to_owned()),
            tc_value::Value::from(rjwt::AlgKind::Falcon512.name().to_string()),
            tc_value::Value::from(base64::Engine::encode(
                &base64::engine::general_purpose::STANDARD,
                peer.verifying_key().to_bytes(),
            )),
        ]
    };

    let a = record("http://a.example");
    let b = record("http://b.example");
    let mut alias = a.clone();
    alias[0] = tc_value::Value::from("http://alias.example");
    let replies = [
        vec![b.clone(), a.clone()],
        vec![a.clone(), b],
        vec![a.clone(), alias],
        vec![a.clone(), a],
    ];

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        for reply in replies {
            let (socket, _) = listener.accept().await.unwrap();
            let service = hyper::service::service_fn(move |_| {
                let body = hyper::Body::wrap_stream(Format::Json.encode(reply.clone()));
                async move { Ok::<_, std::convert::Infallible>(hyper::Response::new(body)) }
            });

            hyper::server::conn::Http::new()
                .http1_keep_alive(false)
                .serve_connection(socket, service)
                .await
                .unwrap();
        }
    });

    let kernel = crate::txn::test_kernel("bootstrap-membership-order").await;
    let txn = kernel.test_txn().await;
    let target = pathlink::Link::from(pathlink::path_label(&["lib", "replicas"]));
    let first = crate::cluster::seed_replicas(&endpoint, "test-token", &txn, &target)
        .await
        .unwrap();

    let second = crate::cluster::seed_replicas(&endpoint, "test-token", &txn, &target)
        .await
        .unwrap();

    assert_eq!(first, second);
    assert_eq!(first[0].endpoint(), "http://a.example");
    assert_eq!(first[1].endpoint(), "http://b.example");
    for _ in 0..2 {
        let error = crate::cluster::seed_replicas(&endpoint, "test-token", &txn, &target)
            .await
            .unwrap_err();

        assert_eq!(error.code(), tc_error::ErrorKind::BadGateway);
    }

    server.await.unwrap();
    drop(txn);
    kernel.shutdown().await;
}

#[test]
fn peer_transaction_url_escapes_native_paths_once() {
    let txn = TxnId::from_parts(tc_ir::NetworkTime::from_nanos(1), 1);
    for name in ["λ", "literal%name", "%2f"] {
        let path = pathlink::PathBuf::from(name.parse::<pathlink::Id>().unwrap());
        let uri = pathlink::ToUrl::from(&path[..]).to_string();
        let request =
            peer_request(Method::Get, "http://localhost:8702", &uri, txn, None, None).unwrap();

        let url = request.uri().to_string();
        let parsed = url::Url::parse(&url).unwrap();
        let link: pathlink::Link = parsed.path().parse().unwrap();
        assert_eq!(link.path(), &path);
    }
}

#[cfg(feature = "http-server")]
#[tokio::test]
async fn early_http_responses_release_the_upload_before_returning() {
    use std::{sync::Arc, time::Duration};

    use futures::stream;
    use hyper::{Body, Response, StatusCode, server::conn::Http, service::service_fn};

    let listener = Arc::new(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
    let uri = format!("http://{}/", listener.local_addr().unwrap());
    let connector = HttpClient::connector().unwrap();
    for _h2 in [false]
        .into_iter()
        .chain(cfg!(feature = "http2").then_some(true))
    {
        let mut builder = hyper::Client::builder();
        builder.pool_max_idle_per_host(1);
        if _h2 {
            #[cfg(feature = "http2")]
            builder.http2_only(true);
        }

        for (status, cancel) in [
            (Some(StatusCode::OK), false),
            (Some(StatusCode::BAD_REQUEST), false),
            (None, false),
            (None, true),
        ] {
            let client = HttpClient {
                client: builder.build(connector.clone()),
            };

            let listener = listener.clone();
            let received = Arc::new(tokio::sync::Notify::new());
            let received_by_peer = received.clone();
            let peer = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let service = service_fn(move |request: hyper::Request<Body>| {
                    let received = received_by_peer.clone();
                    async move {
                        let mut upload = request.into_body();
                        assert!(upload.next().await.unwrap().is_ok());
                        received.notify_one();
                        let Some(status) = status else {
                            return std::future::pending().await;
                        };

                        let body = if status.is_success() {
                            Body::from("null")
                        } else {
                            Body::wrap_stream(
                                Format::Json.encode(TCError::bad_request("upload rejected")),
                            )
                        };

                        Ok::<_, std::convert::Infallible>(
                            Response::builder().status(status).body(body).unwrap(),
                        )
                    }
                });

                let mut http = Http::new();
                http.http1_keep_alive(true);
                if _h2 {
                    #[cfg(feature = "http2")]
                    http.http2_only(true);
                }

                let _ = http.serve_connection(socket, service).await;
            });

            let lease = Arc::new(());
            let retained = lease.clone();
            let source = stream::once(async { Ok::<_, TCError>(Bytes::from_static(b"[")) }).chain(
                stream::poll_fn(move |_| {
                    let _retained = &retained;
                    std::task::Poll::Pending
                }),
            );

            let request = hyper::Request::put(&uri)
                .body(Some((
                    source,
                    (status == Some(StatusCode::BAD_REQUEST)).then_some(2),
                )))
                .unwrap();

            let deadline = crate::Deadline::after(if status.is_none() && !cancel {
                Duration::from_millis(500)
            } else {
                Duration::from_secs(3)
            });

            let exchange = client.request(request, deadline, 1024, std::convert::identity);
            if cancel {
                let mut exchange = std::pin::pin!(exchange);
                tokio::select! {
                    result = &mut exchange => panic!("upload completed before cancellation: {result:?}"),
                    result = deadline.wait(received.notified()) => result.unwrap(),
                }
            } else {
                let error = exchange.await.unwrap_err();
                deadline.wait(received.notified()).await.unwrap();
                assert_eq!(
                    error.code(),
                    match status {
                        Some(StatusCode::OK) => tc_error::ErrorKind::BadGateway,
                        Some(_) => tc_error::ErrorKind::BadRequest,
                        None => tc_error::ErrorKind::Unavailable,
                    },
                    "HTTP/2={_h2}, status={status:?}: {error:?}",
                );
            }

            assert_eq!(Arc::strong_count(&lease), 1);
            peer.abort();
        }
    }
}

#[cfg(feature = "http-server")]
#[tokio::test]
async fn a_fixed_length_upload_requires_producer_eof() {
    use futures::stream;
    use hyper::{Body, Response, server::conn::Http, service::service_fn};
    use tc_error::ErrorKind;

    for h2 in [false]
        .into_iter()
        .chain(cfg!(feature = "http2").then_some(true))
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}/", listener.local_addr().unwrap());
        let peer = tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let mut http = Http::new();
                #[cfg(feature = "http2")]
                http.http2_only(h2);

                tokio::spawn(async move {
                    let service = service_fn(|request: hyper::Request<Body>| async move {
                        hyper::body::to_bytes(request.into_body()).await?;
                        Ok::<_, hyper::Error>(Response::new(Body::empty()))
                    });

                    let _ = http.serve_connection(socket, service).await;
                });
            }
        });

        let mut builder = hyper::Client::builder();
        #[cfg(feature = "http2")]
        builder.http2_only(h2);

        let client = HttpClient {
            client: builder.build(HttpClient::connector().unwrap()),
        };

        let chunk = || Ok(Bytes::from_static(b"x"));
        for (len, source, expected) in [
            (0, vec![], None),
            (1, vec![chunk(), Ok(Bytes::new())], None),
            (1, vec![], Some(ErrorKind::BadRequest)),
            (1, vec![chunk(), chunk()], Some(ErrorKind::BadRequest)),
            (0, vec![chunk()], Some(ErrorKind::BadRequest)),
            (
                1,
                vec![chunk(), Err(TCError::conflict("producer error"))],
                Some(ErrorKind::Conflict),
            ),
        ] {
            let request = hyper::Request::put(&uri)
                .body(Some((stream::iter(source), Some(len))))
                .unwrap();

            let deadline = crate::Deadline::after(std::time::Duration::from_secs(3));
            let result = client
                .request(request, deadline, 1024, std::convert::identity)
                .await;

            assert_eq!(
                result.err().map(|error| error.code()),
                expected,
                "HTTP/2={h2}"
            );
        }

        peer.abort();
    }
}
