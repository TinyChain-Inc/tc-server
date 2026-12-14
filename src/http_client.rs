use futures::{FutureExt, future::BoxFuture};
use safecast::TryCastFrom;
use tc_error::{TCError, TCResult};
use tc_ir::{Map, Scalar, TxnId};

use crate::{
    Method, State,
    gateway::RpcGateway,
    http::{ContentType, Format},
};

const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(500);

/// The outbound HTTP transport shared by host RPC and native clients.
pub struct HttpClient {
    client: hyper::Client<hyper_rustls::HttpsConnector<hyper::client::HttpConnector>>,
}

impl HttpClient {
    pub fn new() -> TCResult<Self> {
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

        Ok(Self {
            client: hyper::Client::builder().build(builder.wrap_connector(connector)),
        })
    }

    /// Return a successful response without reading its body. Errors are decoded
    /// under the supplied byte limit and the same deadline as the request.
    pub async fn request(
        &self,
        request: hyper::Request<hyper::Body>,
        deadline: crate::Deadline,
        error_bound: usize,
    ) -> TCResult<hyper::Body> {
        self.request_response(request, deadline, error_bound)
            .await
            .map(hyper::Response::into_body)
    }

    pub(crate) async fn request_response(
        &self,
        mut request: hyper::Request<hyper::Body>,
        deadline: crate::Deadline,
        error_bound: usize,
    ) -> TCResult<hyper::Response<hyper::Body>> {
        use hyper::body::HttpBody;
        use hyper::header::{CONTENT_LENGTH, TRANSFER_ENCODING};

        if request.method() == hyper::Method::GET
            && request.body().size_hint().exact().is_none()
            && !request.headers().contains_key(CONTENT_LENGTH)
        {
            // Hyper assumes that an unknown-length GET body is empty.
            request.headers_mut().insert(
                TRANSFER_ENCODING,
                hyper::header::HeaderValue::from_static("chunked"),
            );
        }

        let response = deadline
            .run(async {
                self.client
                    .request(request)
                    .await
                    .map_err(TCError::bad_gateway)
            })
            .await?;

        crate::outbound_http::check_status(response, deadline, error_bound).await
    }
}

#[derive(Clone, Default)]
pub struct HttpGateway;

impl HttpGateway {
    pub fn new() -> Self {
        Self
    }
}

impl RpcGateway for HttpGateway {
    fn get(
        &self,
        target: pathlink::Link,
        txn: crate::txn::TxnHandle,
        key: Scalar,
    ) -> BoxFuture<'static, TCResult<State>> {
        async move {
            let body = encode_state_body(State::from(key), txn.clone()).await?;
            let response = send_request(
                Method::Get,
                target,
                &txn,
                ContentType::State(Format::Tbon),
                body,
            )
            .await?;

            decode_state_response(response, &txn).await
        }
        .boxed()
    }

    fn put(
        &self,
        target: pathlink::Link,
        txn: crate::txn::TxnHandle,
        key: Scalar,
        value: State,
    ) -> BoxFuture<'static, TCResult<()>> {
        async move {
            let (content_type, body) = if crate::uri::is_application_root(&target) {
                encode_application_put(key, value)?
            } else {
                (
                    ContentType::State(Format::Tbon),
                    encode_state_body(State::from(vec![State::from(key), value]), txn.clone())
                        .await?,
                )
            };

            let response = send_request(Method::Put, target, &txn, content_type, body).await?;

            crate::outbound_http::consume(
                response.into_body(),
                txn.deadline(),
                txn.request_body_limit(),
                false,
            )
            .await
        }
        .boxed()
    }

    fn post(
        &self,
        target: pathlink::Link,
        txn: crate::txn::TxnHandle,
        params: Map<State>,
    ) -> BoxFuture<'static, TCResult<State>> {
        async move {
            let body = encode_state_body(State::from(params), txn.clone()).await?;
            let response = send_request(
                Method::Post,
                target,
                &txn,
                ContentType::State(Format::Tbon),
                body,
            )
            .await?;

            decode_state_response(response, &txn).await
        }
        .boxed()
    }

    fn delete(
        &self,
        target: pathlink::Link,
        txn: crate::txn::TxnHandle,
        key: Scalar,
    ) -> BoxFuture<'static, TCResult<()>> {
        async move {
            let body = encode_state_body(State::from(key), txn.clone()).await?;
            let response = send_request(
                Method::Delete,
                target,
                &txn,
                ContentType::State(Format::Tbon),
                body,
            )
            .await?;

            crate::outbound_http::consume(
                response.into_body(),
                txn.deadline(),
                txn.request_body_limit(),
                false,
            )
            .await
        }
        .boxed()
    }
}

fn encode_application_put(key: Scalar, value: State) -> TCResult<(ContentType, hyper::Body)> {
    match (key, value) {
        (
            Scalar::Value(tc_value::Value::None),
            State::Scalar(Scalar::Value(tc_value::Value::Bytes(module))),
        ) => Ok((
            ContentType::Wasm,
            hyper::Body::from(bytes::Bytes::from_owner(module)),
        )),
        (key, value) => {
            let Some(tc_value::Value::Link(identity)) = tc_value::Value::opt_cast_from(key) else {
                return Err(TCError::bad_request(
                    "application PUT requires an identity Link key",
                ));
            };

            let definition = Scalar::try_cast_from(value, |_| {
                TCError::bad_request("application PUT requires a scalar definition")
            })?;

            let body = Format::Tbon.body(crate::literal::Definition(identity, definition));
            Ok((ContentType::State(Format::Tbon), body))
        }
    }
}

#[async_trait::async_trait]
impl crate::replication::ClusterGateway for HttpGateway {
    async fn put(
        &self,
        peer: &str,
        token: &str,
        txn: &crate::TxnHandle,
        target: &pathlink::Link,
        key: Scalar,
        value: State,
    ) -> TCResult<()> {
        let (content_type, body) = if crate::uri::is_application_root(target) {
            encode_application_put(key, value)?
        } else {
            let value = Scalar::try_cast_from(value, |_| {
                TCError::bad_request("replicated PUT requires a scalar value")
            })?;

            let body = Format::Tbon.body(Scalar::Tuple(vec![key, value]));
            (ContentType::State(Format::Tbon), body)
        };

        send_peer_request(
            txn.http_client(),
            build_http_request(
                hyper::Method::PUT,
                peer_txn_url(peer, &target.to_string(), txn.id())?,
                Some(format!("Bearer {token}")),
                Some(content_type),
                body,
            )?,
            false,
            txn.deadline(),
        )
        .await
    }

    async fn delete(
        &self,
        peer: &str,
        token: &str,
        txn: &crate::TxnHandle,
        target: &pathlink::Link,
        key: Scalar,
    ) -> TCResult<()> {
        let body = Format::Tbon.body(key);
        send_peer_request(
            txn.http_client(),
            build_http_request(
                hyper::Method::DELETE,
                peer_txn_url(peer, &target.to_string(), txn.id())?,
                Some(format!("Bearer {token}")),
                Some(ContentType::State(Format::Tbon)),
                body,
            )?,
            false,
            txn.deadline(),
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
        send_peer_request(
            txn.http_client(),
            build_http_request(
                http_method(outcome.method()),
                peer_txn_url(
                    peer,
                    &pathlink::ToUrl::from(&resource[..]).to_string(),
                    txn.id(),
                )?,
                Some(format!("Bearer {token}")),
                None,
                hyper::Body::empty(),
            )?,
            true,
            txn.deadline(),
        )
        .await
    }
}

async fn send_peer_request(
    client: &HttpClient,
    request: http::Request<hyper::Body>,
    require_empty: bool,
    deadline: crate::Deadline,
) -> TCResult<()> {
    let bound = crate::literal::MAX_DEFINITION_BYTES;
    let response = client.request(request, deadline, bound).await?;
    crate::outbound_http::consume(response, deadline, bound, require_empty).await
}

pub(crate) fn peer_txn_url(peer: &str, path: &str, txn_id: TxnId) -> TCResult<String> {
    let peer = crate::replication::normalize_peer(peer)?;
    let mut url = url::Url::parse(&peer)
        .map_err(|error| TCError::bad_request(format!("invalid peer URL: {error}")))?;
    url.set_path(path);
    crate::uri::append_kernel_txn_id(&mut url, txn_id)
}

async fn send_request(
    method: Method,
    target: pathlink::Link,
    txn: &crate::TxnHandle,
    content_type: ContentType,
    body: hyper::Body,
) -> TCResult<hyper::Response<hyper::Body>> {
    let mut url = url::Url::parse(&target.to_string())
        .map_err(|error| TCError::bad_request(format!("invalid RPC target: {error}")))?;
    let uri = crate::uri::append_kernel_txn_id(&mut url, txn.id())?;
    let request = build_http_request(
        http_method(method),
        uri,
        txn.authorization_header(),
        Some(content_type),
        body,
    )?;

    txn.http_client()
        .request_response(request, txn.deadline(), txn.request_body_limit())
        .await
}

pub(crate) fn build_http_request(
    method: hyper::Method,
    uri: String,
    authorization: Option<String>,
    content_type: Option<ContentType>,
    body: impl Into<hyper::Body>,
) -> TCResult<http::Request<hyper::Body>> {
    use http::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderValue};

    let mut builder = http::Request::builder()
        .method(method)
        .uri(uri)
        .header(ACCEPT, ContentType::State(Format::Tbon));

    if let Some(token) = authorization {
        let value = HeaderValue::from_str(&token)
            .map_err(|err| TCError::bad_request(format!("invalid bearer token: {err}")))?;
        builder = builder.header(AUTHORIZATION, value);
    }
    if let Some(content_type) = content_type {
        builder = builder.header(CONTENT_TYPE, content_type);
    }

    builder
        .body(body.into())
        .map_err(|err| TCError::bad_request(err.to_string()))
}

fn http_method(method: Method) -> hyper::Method {
    match method {
        Method::Get => hyper::Method::GET,
        Method::Put => hyper::Method::PUT,
        Method::Post => hyper::Method::POST,
        Method::Delete => hyper::Method::DELETE,
    }
}

async fn encode_state_body(state: State, txn: crate::TxnHandle) -> TCResult<hyper::Body> {
    let view = txn.view(state, txn.deadline()).await?;
    Ok(Format::Tbon.body(view))
}

async fn decode_state_response(
    response: hyper::Response<hyper::Body>,
    txn: &crate::TxnHandle,
) -> TCResult<State> {
    crate::outbound_http::decode(
        response,
        txn.clone(),
        txn.deadline(),
        txn.request_body_limit(),
    )
    .await
}

#[cfg(test)]
#[path = "../tests/support/http_client.rs"]
mod tests;
