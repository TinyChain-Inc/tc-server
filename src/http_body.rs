use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};

use bytes::Bytes;
use destream::{FromStream, IntoStream};
use futures::{Stream, StreamExt, stream};
use hyper::{HeaderMap, header};
use tc_error::TCError;

/// Extract a bearer credential for verification at the request boundary.
pub fn parse_bearer_token(headers: &HeaderMap) -> tc_error::TCResult<Option<&str>> {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };

    if values.next().is_some() {
        return Err(TCError::bad_request("multiple Authorization headers"));
    }

    value
        .to_str()
        .ok()
        .and_then(crate::auth::bearer_token)
        .map(Some)
        .ok_or_else(|| TCError::unauthorized("expected a bearer credential"))
}

/// A representation of a TinyChain State exchanged over HTTP.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Format {
    Json,
    Tbon,
}

impl Format {
    /// Select a supported response format using the HTTP Accept preferences.
    pub fn negotiate(headers: &HeaderMap) -> Option<Format> {
        if !headers.contains_key(header::ACCEPT) {
            return Some(Format::Json);
        }

        // An exact range overrides a wildcard even when it excludes the type.
        let mut preferences = [(0, 0.0_f32); 2];
        for value in headers.get_all(header::ACCEPT) {
            for range in value.to_str().ok()?.split(',') {
                let mut parts = range.split(';').map(str::trim);
                let media = parts.next()?;
                let quality = match parts.next() {
                    None => 1.0,
                    Some(param) => match param.split_once('=') {
                        Some((key, value)) if key.eq_ignore_ascii_case("q") => {
                            let Ok(q) = value.parse::<f32>() else {
                                continue;
                            };

                            if !(0.0..=1.0).contains(&q) || parts.next().is_some() {
                                continue;
                            }

                            q
                        }
                        _ => continue,
                    },
                };

                for (format, preferred) in [Format::Json, Format::Tbon]
                    .into_iter()
                    .zip(&mut preferences)
                {
                    let specificity = if media.eq_ignore_ascii_case(format.media_type()) {
                        3
                    } else if media.eq_ignore_ascii_case("application/*") {
                        2
                    } else if media == "*/*" {
                        1
                    } else {
                        continue;
                    };

                    if specificity > preferred.0
                        || (specificity == preferred.0 && quality > preferred.1)
                    {
                        *preferred = (specificity, quality);
                    }
                }
            }
        }

        let [(_, json), (_, tbon)] = preferences;
        if tbon > json {
            Some(Format::Tbon)
        } else if json > 0.0 {
            Some(Format::Json)
        } else {
            None
        }
    }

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

    pub(crate) async fn decode<T: FromStream>(
        self,
        context: T::Context,
        body: &mut (impl Stream<Item = io::Result<Bytes>> + Send + Unpin),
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
        let mut values = headers.get_all(header::CONTENT_TYPE).iter();
        let Some(value) = values.next() else {
            return Some(Self::State(Format::Json));
        };

        if values.next().is_some() {
            return None;
        }

        let media = value.to_str().ok()?.split(';').next()?.trim();
        [
            Self::State(Format::Json),
            Self::State(Format::Tbon),
            Self::Wasm,
        ]
        .into_iter()
        .find(|content| media.eq_ignore_ascii_case(content.media_type()))
    }

    /// Raw modules are valid only when installing a Library.
    pub fn for_request(self, installation: Option<pathlink::Label>) -> tc_error::TCResult<Self> {
        if self == Self::Wasm && installation != Some(pathlink::label("lib")) {
            return Err(TCError::bad_request(
                "raw WASM requires a Library installation",
            ));
        }

        Ok(self)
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

/// Installation payloads must remain unpolled until byte admission.
#[cfg(feature = "http-server")]
pub(crate) async fn request_body(
    body: hyper::Body,
    installation: Option<pathlink::Label>,
) -> tc_error::TCResult<Option<(impl Stream<Item = hyper::Result<Bytes>>, Option<usize>)>> {
    let exact = hyper::body::HttpBody::size_hint(&body)
        .exact()
        .map(|len| usize::try_from(len).unwrap_or(usize::MAX));

    if exact == Some(0) {
        return Ok(None);
    }

    let mut body = body.peekable();
    if exact.is_none() && installation.is_none() {
        loop {
            match Pin::new(&mut body).peek().await {
                Some(Ok(chunk)) if chunk.is_empty() => {
                    body.next().await;
                }
                Some(Ok(_)) => break,
                Some(Err(error)) => return Err(TCError::bad_request(error)),
                None => return Ok(None),
            }
        }
    }

    Ok(Some((body, exact)))
}

/// Preserve quota violations across codecs which erase the source error.
pub(crate) struct BoundedBody<S> {
    body: S,
    remaining: Option<usize>,
}

impl<S> BoundedBody<S> {
    pub(crate) fn new(body: S, limit: usize) -> Self {
        Self {
            body,
            remaining: Some(limit),
        }
    }

    pub(crate) fn exceeded(&self) -> bool {
        self.remaining.is_none()
    }
}

impl<S: Stream<Item = hyper::Result<Bytes>> + Unpin> Stream for BoundedBody<S> {
    type Item = io::Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Some(remaining) = self.remaining else {
            return Poll::Ready(None);
        };

        let chunk = match std::task::ready!(Pin::new(&mut self.body).poll_next(cx)) {
            None => return Poll::Ready(None),
            Some(Err(error)) => return Poll::Ready(Some(Err(io::Error::other(error)))),
            Some(Ok(chunk)) => chunk,
        };

        self.remaining = remaining.checked_sub(chunk.len());
        if self.exceeded() {
            Poll::Ready(Some(Err(io::ErrorKind::FileTooLarge.into())))
        } else {
            Poll::Ready(Some(Ok(chunk)))
        }
    }
}
