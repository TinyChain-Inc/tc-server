use bytes::Bytes;
use futures::{FutureExt, Stream, StreamExt, future::BoxFuture, stream::BoxStream};
use tc_error::{TCError, TCResult};
use tc_ir::{Map, Scalar, TxnId};

use crate::{
    Method, State,
    gateway::{Prepared, RpcGateway},
    http::{ContentType, Format},
};

const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(500);

/// The outbound HTTP transport shared by host RPC and native clients.
pub struct HttpClient {
    client: hyper::Client<hyper_rustls::HttpsConnector<hyper::client::HttpConnector>>,
}

impl HttpClient {
    /// Hyper's HTTP/1 parser counts all fields, including framing and Host.
    pub const MAX_HEADERS: usize = 100;

    pub fn new() -> TCResult<Self> {
        Ok(Self {
            client: hyper::Client::builder().build(Self::connector()?),
        })
    }

    fn connector() -> TCResult<hyper_rustls::HttpsConnector<hyper::client::HttpConnector>> {
        let certificates = rustls_native_certs::load_native_certs().map_err(TCError::internal)?;
        let mut roots = rustls::RootCertStore::empty();
        roots.add_parsable_certificates(
            &certificates
                .into_iter()
                .map(|cert| cert.0)
                .collect::<Vec<_>>(),
        );

        let tls = rustls::ClientConfig::builder()
            .with_safe_defaults()
            .with_root_certificates(roots)
            .with_no_client_auth();

        let mut connector = hyper::client::HttpConnector::new();
        connector.enforce_http(false);
        connector.set_connect_timeout(Some(CONNECT_TIMEOUT));
        let builder = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config(tls)
            .https_or_http()
            .enable_http1();

        #[cfg(feature = "http2")]
        let builder = builder.enable_http2();

        Ok(builder.wrap_connector(connector))
    }

    /// Send an optional upload and return a successful response body unread.
    /// The caller owns the producer. A declared length must match its output.
    pub async fn request<S, E>(
        &self,
        request: hyper::Request<Option<(S, Option<usize>)>>,
        deadline: crate::Deadline,
        error_bound: usize,
        transport_error: impl Fn(TCError) -> E,
    ) -> Result<hyper::Response<hyper::Body>, E>
    where
        S: Stream<Item = Result<Bytes, E>>,
    {
        use hyper::header::{CONTENT_LENGTH, TRANSFER_ENCODING};

        deadline.check().map_err(&transport_error)?;
        let (mut parts, mut source) = request.into_parts();
        if parts.headers.contains_key(CONTENT_LENGTH)
            || parts.headers.contains_key(TRANSFER_ENCODING)
        {
            return Err(transport_error(TCError::bad_request(
                "request framing is supplied by the transport",
            )));
        }

        let length = source.as_ref().and_then(|(_, length)| *length);
        let has_upload = source.is_some() && length != Some(0);
        let host = !parts.headers.contains_key(hyper::header::HOST);
        let framing = length.is_some()
            || has_upload
            || matches!(parts.method, hyper::Method::PUT | hyper::Method::POST);

        if parts.headers.len() + usize::from(host) + usize::from(framing) > Self::MAX_HEADERS {
            return Err(transport_error(TCError::bad_request(
                "too many request headers",
            )));
        }

        if let Some(length) = length {
            parts.headers.insert(CONTENT_LENGTH, length.into());
        } else if parts.method == hyper::Method::GET && has_upload {
            // Hyper assumes that an unknown-length GET body is empty.
            parts.headers.insert(
                TRANSFER_ENCODING,
                hyper::header::HeaderValue::from_static("chunked"),
            );
        }

        if length == Some(0)
            && let Some((source, _)) = source.take()
        {
            let source = std::pin::pin!(source);
            deadline
                .wait(end_of_upload(source, deadline, &transport_error))
                .await
                .map_err(&transport_error)??;
        }

        let (mut sender, body) = if has_upload {
            let (sender, body) = hyper::Body::channel();
            (Some(Upload(Some(sender))), body)
        } else {
            (None, hyper::Body::empty())
        };

        let response = self.client.request(hyper::Request::from_parts(parts, body));
        let (response, complete) = deadline
            .wait(async {
                let Some((sender, (source, _))) = sender.as_mut().zip(source) else {
                    return Ok((response.await, true));
                };

                let upload = sender.send(source, length, deadline, &transport_error);
                let mut response = std::pin::pin!(response);
                tokio::select! {
                    biased;
                    result = &mut response => Ok((result, false)),
                    sent = upload => {
                        let complete = sent?;
                        Ok((response.await, complete))
                    }
                }
            })
            .await
            .map_err(&transport_error)??;

        let response = response.map_err(|error| transport_error(TCError::bad_gateway(error)))?;
        deadline.check().map_err(&transport_error)?;
        if !complete && response.status().is_success() {
            return Err(transport_error(TCError::bad_gateway(
                "success before the request body ended",
            )));
        }

        // Keep the byte channel open through rejection decoding. Aborting it
        // at the headers can close the connection before the error arrives.
        let result =
            crate::outbound_http::check_status(response, deadline, error_bound, complete).await;

        drop(sender);
        result.map_err(transport_error)
    }
}

struct Upload(Option<hyper::body::Sender>);

impl Drop for Upload {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            sender.abort();
        }
    }
}

impl Upload {
    async fn send<S, E>(
        &mut self,
        source: S,
        mut remaining: Option<usize>,
        deadline: crate::Deadline,
        transport_error: impl Fn(TCError) -> E,
    ) -> Result<bool, E>
    where
        S: Stream<Item = Result<Bytes, E>>,
    {
        let sender = self.0.as_mut().expect("open upload");
        let mut source = std::pin::pin!(source);
        while remaining != Some(0) {
            if std::future::poll_fn(|cx| sender.poll_ready(cx))
                .await
                .is_err()
            {
                return Ok(false);
            }

            deadline.check().map_err(&transport_error)?;
            let Some(mut chunk) = source.next().await.transpose()? else {
                if remaining.is_some() {
                    return Err(transport_error(TCError::bad_request(
                        "upload ended before its declared length",
                    )));
                }

                break;
            };

            deadline.check().map_err(&transport_error)?;
            if let Some(left) = &mut remaining {
                *left = left.checked_sub(chunk.len()).ok_or_else(|| {
                    transport_error(TCError::bad_request("upload exceeds its declared length"))
                })?;

                if *left == 0 {
                    end_of_upload(source.as_mut(), deadline, &transport_error).await?;
                }
            }

            while !chunk.is_empty() {
                deadline.check().map_err(&transport_error)?;
                let bytes = chunk.split_to(chunk.len().min(64 * 1024));
                if sender.send_data(bytes).await.is_err() {
                    return Ok(false);
                }
            }
        }

        self.0.take();
        Ok(true)
    }
}

async fn end_of_upload<S, E>(
    mut source: std::pin::Pin<&mut S>,
    deadline: crate::Deadline,
    transport_error: impl Fn(TCError) -> E,
) -> Result<(), E>
where
    S: Stream<Item = Result<Bytes, E>>,
{
    deadline.check().map_err(&transport_error)?;
    while let Some(chunk) = source.next().await.transpose()? {
        deadline.check().map_err(&transport_error)?;
        if !chunk.is_empty() {
            return Err(transport_error(TCError::bad_request(
                "upload exceeds its declared length",
            )));
        }
    }

    deadline.check().map_err(transport_error)
}

#[derive(Clone, Default)]
pub struct HttpGateway;

impl HttpGateway {
    async fn prepare_read(
        method: Method,
        target: pathlink::Link,
        txn: crate::TxnHandle,
        state: State,
    ) -> TCResult<impl Future<Output = TCResult<State>> + use<>> {
        let body = encode_state_body(state, txn.clone()).await?;
        let upload = (ContentType::State(Format::Tbon), (body, None));
        let request = rpc_request(method, target, &txn, upload)?;
        Ok(async move {
            let (deadline, bound) = (txn.deadline(), txn.request_body_limit());
            let response = txn.send_http(request, bound).await?;
            crate::outbound_http::decode(response, txn, deadline, bound).await
        })
    }
}

impl RpcGateway for HttpGateway {
    fn get(
        &self,
        target: pathlink::Link,
        txn: crate::TxnHandle,
        key: Scalar,
    ) -> BoxFuture<'static, TCResult<State>> {
        async move {
            Self::prepare_read(Method::Get, target, txn, key.into())
                .await?
                .await
        }
        .boxed()
    }

    fn prepare_write(
        &self,
        target: pathlink::Link,
        txn: crate::TxnHandle,
        key: Scalar,
        value: Option<State>,
    ) -> Prepared<()> {
        async move {
            let (method, installation, upload) = mutation_upload(&target, key, value, &txn).await?;
            let request = rpc_request(method, target, &txn, upload)?;
            let bound = txn.request_body_limit();
            Ok(async move { send_mutation(&txn, request, installation, bound).await }.boxed())
        }
        .boxed()
    }

    fn prepare_post(
        &self,
        target: pathlink::Link,
        txn: crate::TxnHandle,
        params: Map<State>,
    ) -> Prepared<State> {
        async move {
            Ok(Self::prepare_read(Method::Post, target, txn, params.into())
                .await?
                .boxed())
        }
        .boxed()
    }
}

type Wire = BoxStream<'static, std::io::Result<Bytes>>;
pub(crate) type WireUpload = (Wire, Option<usize>);

async fn mutation_upload(
    target: &pathlink::Link,
    key: Scalar,
    value: Option<State>,
    txn: &crate::TxnHandle,
) -> TCResult<(Method, Option<pathlink::Label>, (ContentType, WireUpload))> {
    let content = ContentType::State(Format::Tbon);
    let Some(value) = value else {
        let upload = (content, (Format::Tbon.encode(key), None));
        return Ok((Method::Delete, None, upload));
    };

    let installation = crate::uri::installation_root(Method::Put, target);
    let upload = match (installation, key, value) {
        (None, key, value) => {
            let body =
                encode_state_body(State::Tuple(vec![key.into(), value]), txn.clone()).await?;

            (content, (body, None))
        }
        (
            Some(root),
            Scalar::Value(tc_value::Value::None),
            State::Scalar(Scalar::Value(tc_value::Value::Bytes(module))),
        ) if root == pathlink::label("lib") => {
            let len = module.len();
            let body = futures::stream::once(async move { Ok(Bytes::from_owner(module)) }).boxed();
            (ContentType::Wasm, (body, Some(len)))
        }
        (_, key, value) => {
            let body = Format::Tbon.encode(crate::Definition::try_from((key, value))?);
            (content, (body, None))
        }
    };

    Ok((Method::Put, installation, upload))
}

#[async_trait::async_trait]
impl crate::replication::ClusterGateway for HttpGateway {
    async fn write(
        &self,
        peer: &str,
        token: &str,
        txn: &crate::TxnHandle,
        target: &pathlink::Link,
        key: Scalar,
        value: Option<State>,
    ) -> TCResult<()> {
        let (method, installation, upload) = mutation_upload(target, key, value, txn).await?;
        let request = peer_request(
            method,
            peer,
            &target.to_string(),
            txn.id(),
            Some(token),
            Some(upload),
        )?;

        send_mutation(
            txn,
            request,
            installation,
            crate::replication::MAX_PEER_RESPONSE_BYTES,
        )
        .await
    }

    async fn decide_resource(
        &self,
        peer: &str,
        token: &str,
        txn: &crate::TxnHandle,
        resource: &pathlink::PathBuf,
        outcome: crate::TransactionOutcome,
    ) -> TCResult<()> {
        let path = pathlink::ToUrl::from(&resource[..]).to_string();
        let request = peer_request(outcome.method(), peer, &path, txn.id(), Some(token), None)?;

        let response = txn
            .send_http(request, crate::replication::MAX_PEER_RESPONSE_BYTES)
            .await?;

        crate::outbound_http::acknowledge(response, txn.deadline()).await
    }
}

pub(crate) fn peer_request(
    method: Method,
    peer: &str,
    path: &str,
    txn_id: TxnId,
    token: Option<&str>,
    upload: Option<(ContentType, WireUpload)>,
) -> TCResult<http::Request<Option<WireUpload>>> {
    let mut url = crate::replication::peer_url(peer)?;
    url.set_path(path);
    let uri = crate::uri::append_kernel_txn_id(&mut url, txn_id)?;
    build_http_request(
        method,
        uri,
        token.map(|token| format!("Bearer {token}")),
        upload,
    )
}

async fn send_mutation(
    txn: &crate::TxnHandle,
    request: hyper::Request<Option<WireUpload>>,
    installation: Option<pathlink::Label>,
    bound: usize,
) -> TCResult<()> {
    let response = txn.send_http(request, bound).await?;

    crate::outbound_http::mutation(response, installation, txn.deadline(), bound).await
}

fn rpc_request(
    method: Method,
    target: pathlink::Link,
    txn: &crate::TxnHandle,
    upload: (ContentType, WireUpload),
) -> TCResult<hyper::Request<Option<WireUpload>>> {
    let mut url = url::Url::parse(&target.to_string())
        .map_err(|error| TCError::bad_request(format!("invalid RPC target: {error}")))?;

    let uri = crate::uri::append_kernel_txn_id(&mut url, txn.id())?;
    build_http_request(method, uri, txn.authorization_header(), Some(upload))
}

fn build_http_request(
    method: Method,
    uri: String,
    authorization: Option<String>,
    upload: Option<(ContentType, WireUpload)>,
) -> TCResult<http::Request<Option<WireUpload>>> {
    use http::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};

    let mut builder = http::Request::builder()
        .method(method.as_str())
        .uri(uri)
        .header(ACCEPT, ContentType::State(Format::Tbon));

    if let Some(token) = authorization {
        builder = builder.header(AUTHORIZATION, token);
    }

    let body = if let Some((content_type, body)) = upload {
        builder = builder.header(CONTENT_TYPE, content_type);
        Some(body)
    } else {
        None
    };

    builder
        .body(body)
        .map_err(|err| TCError::bad_request(err.to_string()))
}

async fn encode_state_body(state: State, txn: crate::TxnHandle) -> TCResult<Wire> {
    txn.view(state, txn.deadline())
        .await
        .map(|view| Format::Tbon.encode(view))
}

#[cfg(test)]
#[path = "../tests/support/http_client.rs"]
mod tests;
