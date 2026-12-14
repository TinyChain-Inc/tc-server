use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};

use bytes::Bytes;
use destream::{FromStream, IntoStream};
use futures::{Stream, StreamExt, future::BoxFuture, stream};
use hyper::{HeaderMap, body::HttpBody, header};
use tc_error::{Pressure, PressureReason, TCError, TCResult};
use tokio::sync::OwnedSemaphorePermit;

use crate::resources::ApplicationAdmission;

/// A representation of a TinyChain State exchanged over HTTP.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Format {
    Json,
    Tbon,
}

impl Format {
    pub(crate) const fn media_type(self) -> &'static str {
        match self {
            Self::Json => "application/json",
            Self::Tbon => "application/tbon",
        }
    }

    pub(crate) fn encode<T>(
        self,
        value: T,
    ) -> futures::stream::BoxStream<'static, io::Result<Bytes>>
    where
        T: IntoStream<'static> + Send + 'static,
    {
        match self {
            Self::Json => encode(destream_json::encode(value)),
            Self::Tbon => encode(tbon::en::encode(value)),
        }
    }

    pub(crate) fn body<T>(self, value: T) -> hyper::Body
    where
        T: IntoStream<'static> + Send + 'static,
    {
        hyper::Body::wrap_stream(self.encode(value))
    }

    pub(crate) async fn decode<T: FromStream>(
        self,
        context: T::Context,
        body: &mut BoundedBody,
    ) -> io::Result<T> {
        match self {
            Self::Json => destream_json::try_decode(context, body)
                .await
                .map_err(|error| io::Error::other(error.to_string())),
            Self::Tbon => tbon::de::try_decode(context, body)
                .await
                .map_err(|error| io::Error::other(error.to_string())),
        }
    }
}

/// A supported HTTP body, including raw WASM for Library installation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ContentType {
    State(Format),
    Wasm,
}

impl ContentType {
    /// Read the media type without parameters. An absent header defaults to JSON.
    pub fn from_headers(headers: &HeaderMap) -> Option<Self> {
        let Some(value) = headers.get(header::CONTENT_TYPE) else {
            return Some(Self::State(Format::Json));
        };

        let media = value.to_str().ok()?.split(';').next()?.trim();
        [
            Self::State(Format::Json),
            Self::State(Format::Tbon),
            Self::Wasm,
        ]
        .into_iter()
        .find(|content| media.eq_ignore_ascii_case(content.media_type()))
    }

    fn media_type(self) -> &'static str {
        match self {
            Self::State(format) => format.media_type(),
            Self::Wasm => "application/wasm",
        }
    }
}

impl From<ContentType> for header::HeaderValue {
    fn from(content: ContentType) -> Self {
        Self::from_static(content.media_type())
    }
}

fn encode<E: std::fmt::Display + Send + 'static>(
    stream: Result<impl Stream<Item = Result<Bytes, E>> + Send + 'static, E>,
) -> futures::stream::BoxStream<'static, io::Result<Bytes>> {
    match stream {
        Ok(stream) => stream
            .map(|result| result.map_err(|error| io::Error::other(error.to_string())))
            .boxed(),
        Err(error) => stream::once(async move { Err(io::Error::other(error.to_string())) }).boxed(),
    }
}

/// A pull-driven HTTP body with one finite byte bound.
pub(crate) struct BoundedBody {
    body: hyper::Body,
    read: usize,
    limit: usize,
    admission: Option<ApplicationAdmission>,
    pub(crate) permit: Option<OwnedSemaphorePermit>,
    pending: Option<BoxFuture<'static, TCResult<(OwnedSemaphorePermit, Bytes)>>>,
    failure: Option<TCError>,
}

impl BoundedBody {
    pub(crate) fn new(
        body: hyper::Body,
        limit: usize,
        admission: Option<ApplicationAdmission>,
    ) -> Self {
        Self {
            body,
            read: 0,
            limit,
            admission,
            permit: None,
            pending: None,
            failure: None,
        }
    }

    pub(crate) fn take_failure(&mut self) -> Option<TCError> {
        self.failure.take()
    }

    fn fail(&mut self, error: TCError) -> Poll<Option<io::Result<Bytes>>> {
        self.failure = Some(error.clone());
        Poll::Ready(Some(Err(io::Error::other(error.to_string()))))
    }
}

impl Stream for BoundedBody {
    type Item = io::Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if let Some(pending) = self.pending.as_mut() {
                match pending.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok((permit, chunk))) => {
                        if let Some(admission) = self.permit.as_mut() {
                            admission.merge(permit);
                        } else {
                            self.permit = Some(permit);
                        }
                        self.pending = None;
                        return Poll::Ready(Some(Ok(chunk)));
                    }
                    Poll::Ready(Err(error)) => {
                        self.pending = None;
                        return self.fail(error);
                    }
                }
            }

            match Pin::new(&mut self.body).poll_data(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Ready(Some(Err(error))) => {
                    return self.fail(TCError::bad_gateway(format!(
                        "HTTP body transport failed: {error}"
                    )));
                }
                Poll::Ready(Some(Ok(chunk))) => {
                    let limit = self.limit;
                    let Some(read) = self.read.checked_add(chunk.len()) else {
                        return self.fail(body_limit_error(limit));
                    };
                    if read > limit {
                        return self.fail(body_limit_error(limit));
                    }
                    self.read = read;
                    if chunk.is_empty() || self.admission.is_none() {
                        return Poll::Ready(Some(Ok(chunk)));
                    }

                    let admission = self
                        .admission
                        .as_ref()
                        .expect("admission was checked above")
                        .clone();
                    let bytes = chunk.len();
                    self.pending = Some(Box::pin(async move {
                        let permit = admission.acquire(bytes).await?;
                        Ok((permit, chunk))
                    }));
                }
            }
        }
    }
}

pub(crate) fn body_limit_error(limit: usize) -> TCError {
    TCError::payload_too_large(
        format!("HTTP body exceeds the {limit}-byte limit"),
        Pressure::new("/host/resource/http/body", PressureReason::QuotaExceeded),
    )
}
