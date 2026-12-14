use std::{
    future::{Future, Ready, ready},
    net::TcpListener,
    task::{Context, Poll},
};

use futures::future::BoxFuture;
use tc_error::TCError;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tower::Service;

use crate::{Kernel, Method};
use super::{
    Body, ContentType, Request, Response, StatusCode, header,
    parse::{accept, decode_body, parse_bearer_token},
    response::tc_error_response,
};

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
        let transport = Transport::new();
        let result = match hyper::Server::from_tcp(listener) {
            Ok(server) => {
                let stopping = kernel.clone();
                let limits = kernel.http_resources().limits();
                let timeout = limits.execution.request_deadline;
                let server = server.http1_header_read_timeout(timeout);
                #[cfg(feature = "http2")]
                let server = server
                    .http2_keep_alive_interval(timeout)
                    .http2_keep_alive_timeout(timeout)
                    .http2_max_concurrent_streams(
                        u32::try_from(limits.ingress.in_flight_requests).unwrap_or(u32::MAX),
                    );

                let server = server
                    .executor(transport.clone())
                    .serve(MakeKernelService {
                        service: KernelService::new(self.kernel),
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

#[derive(Clone)]
pub(crate) struct KernelService {
    kernel: Kernel,
}

impl KernelService {
    pub(crate) fn new(kernel: Kernel) -> Self {
        Self { kernel }
    }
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
        let uri = req.uri().clone();
        let method = req.method().clone();
        let path = uri.path().to_owned();
        let kernel = self.kernel.clone();

        Box::pin(async move {
            let Some(format) = accept(req.headers()) else {
                let mut response = Response::new(Body::empty());
                *response.status_mut() = StatusCode::NOT_ACCEPTABLE;
                response
                    .headers_mut()
                    .insert(header::VARY, header::ACCEPT.into());

                return Ok(response);
            };

            let result = async {
                let method = to_kernel_method(&method)
                    .ok_or_else(|| TCError::method_not_allowed("HTTP method", "host route"))?;

                if path == crate::uri::HOST_HEALTH
                    || path == crate::uri::HOST_METRICS
                    || path == crate::uri::HOST_PUBLIC_KEY
                {
                    let admission = kernel.admit_projection(deadline).await?;

                    let result = match path.as_str() {
                        crate::uri::HOST_HEALTH => kernel.health(method),
                        crate::uri::HOST_METRICS => kernel.metrics(method),
                        _ => {
                            let actor = super::host::public_key_actor(&req).await?;
                            kernel.public_key(method, &actor)
                        }
                    };

                    return result.map(|value| {
                        let stream = crate::kernel::guarded_stream(
                            format.encode(value),
                            deadline,
                            move || {
                                let _admission = &admission;
                                Ok(())
                            },
                            std::io::Error::other,
                        );

                        super::codec::stream_response(stream, format)
                    });
                }

                let bearer = parse_bearer_token(&req);
                let body_is_none = hyper::body::HttpBody::size_hint(req.body()).exact() == Some(0);
                let content = ContentType::from_headers(req.headers());
                if !body_is_none && content.is_none() {
                    let mut response =
                        tc_error_response(TCError::bad_request("unsupported content type"), format);

                    *response.status_mut() = StatusCode::UNSUPPORTED_MEDIA_TYPE;
                    return Ok(response);
                }

                let raw_path = uri
                    .path_and_query()
                    .map(|path| path.as_str())
                    .unwrap_or(&path);

                // Keep the request state on the heap: embedding it in both deadline
                // wrappers duplicates large polling frames on ordinary worker stacks.
                deadline
                    .run(Box::pin(async {
                        let request = *kernel
                            .begin_request_at(deadline, method, raw_path, body_is_none, bearer)
                            .await?;

                        let (body, _admission) = decode_body(req, &request, content).await?;

                        let response = request.execute_bound(body).await?;
                        super::response::request_response(response, format).await
                    }))
                    .await
            }
            .await;

            let mut response = result.unwrap_or_else(|err| tc_error_response(err, format));
            response
                .headers_mut()
                .insert(header::VARY, header::ACCEPT.into());

            Ok(response)
        })
    }
}

type ConnectionPermit = crate::resources::CapacityPermit;

struct MakeKernelService {
    service: KernelService,
    waiting: Option<BoxFuture<'static, tc_error::TCResult<ConnectionPermit>>>,
    permit: Option<ConnectionPermit>,
}

impl<T> Service<T> for MakeKernelService {
    type Response = ConnectionService;
    type Error = tc_error::TCError;
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if self.permit.is_none() {
            let wait = self.waiting.get_or_insert_with(|| {
                let resources = self.service.kernel.http_resources().clone();
                Box::pin(async move { resources.admit_connection().await })
            });

            self.permit = Some(std::task::ready!(wait.as_mut().poll(cx))?);
            self.waiting = None;
        }

        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _target: T) -> Self::Future {
        ready(Ok(ConnectionService {
            service: self.service.clone(),
            _permit: self.permit.take().expect("Hyper polled accept readiness"),
        }))
    }
}

struct ConnectionService {
    service: KernelService,
    _permit: crate::resources::CapacityPermit,
}

impl Service<Request> for ConnectionService {
    type Response = Response;
    type Error = hyper::Error;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        <KernelService as Service<Request>>::poll_ready(&mut self.service, cx)
    }

    fn call(&mut self, request: Request) -> Self::Future {
        self.service.call(request)
    }
}

pub(crate) fn to_kernel_method(method: &hyper::Method) -> Option<Method> {
    method.as_str().parse().ok()
}

/// Hyper owns connection processing; Tokio owns task completion and cancellation.
#[derive(Clone)]
struct Transport {
    tasks: TaskTracker,
    stop: CancellationToken,
}

impl Transport {
    fn new() -> Self {
        Self {
            tasks: TaskTracker::new(),
            stop: CancellationToken::new(),
        }
    }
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
