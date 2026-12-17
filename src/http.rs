#[cfg(feature = "http-server")]
pub use hyper::{Body, Method as HttpMethod, StatusCode, header};

#[cfg(any(feature = "http-client", feature = "http-server"))]
pub use crate::http_body::{ContentType, Format, parse_bearer_token};

#[cfg(feature = "http-server")]
pub type Request = hyper::Request<Body>;
#[cfg(feature = "http-server")]
pub type Response = hyper::Response<Body>;

#[cfg(feature = "http-server")]
mod host;
#[cfg(feature = "http-server")]
mod parse;
#[cfg(feature = "http-server")]
mod response;
#[cfg(feature = "http-server")]
mod server;

#[cfg(all(test, feature = "http-server"))]
pub(crate) use response::request_response;
#[cfg(feature = "http-server")]
pub use server::HttpServer;
