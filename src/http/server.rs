use std::{
    future::{Future, Ready, ready},
    net::TcpListener,
    task::{Context, Poll},
};

use futures::future::BoxFuture;
use tc_error::TCError;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tower::Service;

use super::{
    Body, ContentType, Format, Request, Response, StatusCode, header, parse::decode_body,
    parse_bearer_token, response::tc_error_response,
};
use crate::{Kernel, Method, http_body::request_body};

pub struct HttpServer {
    pub(super) kernel: Kernel,
}

impl HttpServer {
    pub fn new(kernel: Kernel) -> Self {
        Self { kernel }
    }

    /// Serve until failure or explicit kernel shutdown, then join host work.
    pub async fn serve_listener(self, listener: TcpListener) -> hyper::Result<()> {
        self.serve_listener_with_shutdown(listener, std::future::pending())
            .await
    }

    /// Stop admission on the signal, drain transports, then join finalization.
    /// Keep polling this future until it returns before dropping the runtime.
    pub async fn serve_listener_with_shutdown<F>(
        self,
        listener: TcpListener,
        shutdown: F,
    ) -> hyper::Result<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let kernel = self.kernel.clone();
        let transport = Transport::default();
        let result = match hyper::Server::from_tcp(listener) {
            Ok(server) => {
                let stopping = kernel.clone();
                let limits = kernel.resources().limits();
                let timeout = limits.execution.request_deadline;
                let server = server.http1_header_read_timeout(timeout);
                #[cfg(feature = "http2")]
                let server = server
                    .http2_keep_alive_interval(timeout)
                    .http2_keep_alive_timeout(timeout)
                    .http2_max_concurrent_streams(
                        u32::try_from(limits.ingress.in_flight_requests.saturating_add(1))
                            .unwrap_or(u32::MAX),
                    );

                let server = server
                    .executor(transport.clone())
                    .serve(MakeKernelService {
                        kernel: self.kernel,
                        waiting: None,
                        permit: None,
                    })
                    .with_graceful_shutdown(async move {
                        tokio::select! {
                            _ = shutdown => {},
                            _ = stopping.shutdown_started() => {},
                        }

                        stopping.begin_shutdown();
                    });

                tokio::pin!(server);
                tokio::select! {
                    result = &mut server => result,
                    deadline = kernel.shutdown_started() => {
                        // A backpressured socket may stop polling its response body.
                        // By this deadline all admitted requests have expired; cancel
                        // transport tasks, never a canonical finalization pass.
                        tokio::time::timeout_at(deadline.instant(), &mut server)
                            .await.unwrap_or(Ok(()))
                    }
                }
            }
            Err(error) => Err(error),
        };

        kernel.begin_shutdown();
        transport.tasks.close();
        // Listener failure also drains already accepted work before cancellation.
        let deadline = kernel.shutdown_started().await;
        let _ = tokio::time::timeout_at(deadline.instant(), transport.tasks.wait()).await;
        transport.stop.cancel();
        transport.tasks.wait().await;
        kernel.shutdown().await;
        result
    }
}

pub(crate) struct KernelService {
    kernel: Kernel,
    _connection: tokio::sync::OwnedSemaphorePermit,
}

impl Service<Request> for KernelService {
    type Response = Response;
    type Error = hyper::Error;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: Request) -> Self::Future {
        let deadline = self.kernel.deadline();
        let (parts, body) = req.into_parts();
        let uri = parts.uri;
        let kernel = self.kernel.clone();

        Box::pin(async move {
            let mut response = if let Some(format) = Format::negotiate(&parts.headers) {
                async {
                    let method = parts
                        .method
                        .as_str()
                        .parse::<Method>()
                        .map_err(|_| TCError::method_not_allowed("HTTP method", "host route"))?;

                    let bearer = parse_bearer_token(&parts.headers)?.map(str::to_owned);
                    if let Some(response) = kernel.host_response(method, &uri, deadline, format).await?
                    {
                        return Ok(response);
                    }

                    let content = ContentType::from_headers(&parts.headers);
                    let unsupported = || {
                        let mut response =
                            tc_error_response(TCError::bad_request("unsupported content type"), format);

                        *response.status_mut() = StatusCode::UNSUPPORTED_MEDIA_TYPE;
                        response
                    };

                    let raw_path = uri
                        .path_and_query()
                        .map_or(uri.path(), |path| path.as_str());

                    // Keep the request state on the heap: embedding it in both deadline
                    // wrappers duplicates large polling frames on ordinary worker stacks.
                    deadline
                        .run(Box::pin(async {
                            let response = kernel
                                .begin_request_at(deadline, method, raw_path, bearer)
                                .await?
                                .execute(
                                    async move |installation: Option<pathlink::Label>| {
                                        let body = request_body(body, installation)
                                            .await
                                            .map_err(|error| tc_error_response(error, format))?;

                                        if let Some((body, exact)) = body {
                                            Ok(Some(((body, content.ok_or_else(unsupported)?), exact)))
                                        } else {
                                            Ok(None)
                                        }
                                    },
                                    async move |(body, content),
                                                txn: &crate::TxnHandle,
                                                limit,
                                                installation: Option<pathlink::Label>| {
                                        decode_body(body, txn, limit, installation, content)
                                            .await
                                            .map_err(|error| tc_error_response(error, format))
                                    },
                                )
                                .await?;

                            match response {
                                Ok(response) => {
                                    super::response::request_response(response, format).await
                                }
                                Err(response) => Ok(response),
                            }
                        }))
                        .await
                }
                .await
                .unwrap_or_else(|err| tc_error_response(err, format))
            } else {
                let mut response = Response::new(Body::empty());
                *response.status_mut() = StatusCode::NOT_ACCEPTABLE;
                response
            };

            response
                .headers_mut()
                .insert(header::VARY, header::ACCEPT.into());

            Ok(response)
        })
    }
}

struct MakeKernelService {
    kernel: Kernel,
    waiting: Option<BoxFuture<'static, tc_error::TCResult<tokio::sync::OwnedSemaphorePermit>>>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl<T> Service<T> for MakeKernelService {
    type Response = KernelService;
    type Error = tc_error::TCError;
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if self.permit.is_none() {
            let wait = self.waiting.get_or_insert_with(|| {
                let resources = self.kernel.resources().clone();
                Box::pin(async move { resources.admit_connection().await })
            });

            self.permit = Some(std::task::ready!(wait.as_mut().poll(cx))?);
            self.waiting = None;
        }

        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _target: T) -> Self::Future {
        ready(Ok(KernelService {
            kernel: self.kernel.clone(),
            _connection: self.permit.take().expect("Hyper polled accept readiness"),
        }))
    }
}

/// Hyper owns connection processing; Tokio owns task completion and cancellation.
#[derive(Clone, Default)]
struct Transport {
    tasks: TaskTracker,
    stop: CancellationToken,
}

impl<F> hyper::rt::Executor<F> for Transport
where
    F: Future + Send + 'static,
    F::Output: Send,
{
    fn execute(&self, future: F) {
        let stop = self.stop.clone();
        self.tasks.spawn(async move {
            tokio::select! {
                biased;
                _ = stop.cancelled() => {},
                _ = future => {},
            }
        });
    }
}

#[cfg(test)]
#[path = "../../tests/support/http_shutdown.rs"]
mod tests;
