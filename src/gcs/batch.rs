//! Batch requests: many small API calls in one `multipart/mixed` body.

use std::convert::Infallible;

use axum::Router;
use axum::body::{Body, Bytes, to_bytes};
use axum::extract::State;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Uri, header};
use axum::response::{IntoResponse, Response};
use futures::{StreamExt, stream};
use memchr::memmem;
use tower::ServiceExt;
use uuid::Uuid;

use super::error::{Error, Result};
use super::{MAX_JSON, Shared, read_body, related, router};

/// The limit of GCS.
const MAX_CALLS: usize = 100;

/// Marks the calls of a batch, whose answers are held in memory.
#[derive(Clone, Copy)]
pub struct InBatch;

struct Call {
    /// The header that lets clients match answers to calls.
    id: Option<Vec<u8>>,
    request: Request<Body>,
}

pub async fn batch(State(app): Shared, headers: HeaderMap, body: Body) -> Result<Response> {
    let boundary =
        headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).and_then(related::boundary);
    let boundary = boundary.ok_or_else(|| Error::invalid("the Content-Type has no boundary"))?;
    let body = read_body(body, MAX_JSON).await?;
    let calls = parse(&body, &boundary, &headers)
        .filter(|calls| !calls.is_empty())
        .ok_or_else(|| Error::invalid("a batch needs 1 to 100 well-formed calls"))?;

    let boundary = format!("batch_{}", Uuid::new_v4().simple());
    let end = format!("--{boundary}--\r\n");
    let content_type = format!("multipart/mixed; boundary={boundary}");
    let router = router(&app);
    // One at a time, so that at most one answer is held in memory.
    let answers = stream::iter(calls).then(move |call| {
        let (router, boundary) = (router.clone(), boundary.clone());
        async move { answer(router, call, &boundary).await }
    });
    let body = answers.chain(stream::once(async { end.into_bytes() })).map(Ok::<_, Infallible>);
    Ok(([(header::CONTENT_TYPE, content_type)], Body::from_stream(body)).into_response())
}

/// Runs one call like any other request, and formats what came back.
async fn answer(router: Router, call: Call, boundary: &str) -> Vec<u8> {
    let (method, uri) = (call.request.method().clone(), call.request.uri().clone());
    let response = if !uri.path().starts_with("/storage/v1/") {
        Error::unsupported("a batch can only contain calls below /storage/v1/").into_response()
    } else {
        router.oneshot(call.request).await.unwrap_or_else(|never| match never {})
    };
    let (parts, body) = response.into_parts();
    // The bodies are JSON documents made here, so reading them cannot fail.
    let body = to_bytes(body, usize::MAX).await.unwrap_or_default();
    tracing::info!(protocol = "gcs", %method, path = uri.path(), status = parts.status.as_u16(), "batch call");

    let mut out = format!("--{boundary}\r\nContent-Type: application/http\r\n").into_bytes();
    if let Some(id) = call.id {
        let (bracket, id) = id.strip_prefix(b"<").map_or((&b""[..], &id[..]), |rest| (b"<", rest));
        out.extend_from_slice(&[b"Content-ID: ", bracket, b"response-", id, b"\r\n"].concat());
    }
    out.extend_from_slice(format!("\r\nHTTP/1.1 {}\r\n", parts.status).as_bytes());
    for (name, value) in &parts.headers {
        out.extend_from_slice(&[name.as_str().as_bytes(), b": ", value.as_bytes(), b"\r\n"].concat());
    }
    out.extend_from_slice(&[b"\r\n", &body[..], b"\r\n"].concat());
    out
}

/// `None` if the body is malformed. `outer` are the headers of the batch request itself,
/// which apply to every call, above all the credentials.
fn parse(body: &[u8], boundary: &str, outer: &HeaderMap) -> Option<Vec<Call>> {
    // Only at the start of a line. Python separates lines by LF alone.
    let delimiter = format!("\n--{boundary}").into_bytes();
    let body = [b"\n", body].concat();
    let mut starts = memmem::find_iter(&body, &delimiter).map(|at| (at, at + delimiter.len()));
    let mut start = starts.next()?.1;
    let mut calls = Vec::new();
    while !body[start..].starts_with(b"--") {
        let (end, next) = starts.next()?;
        if calls.len() == MAX_CALLS {
            return None;
        }
        // With the line break that belongs to the boundary: it may be the only one.
        calls.push(parse_call(&body[start..=end], outer)?);
        start = next;
    }
    Some(calls)
}

fn parse_call(part: &[u8], outer: &HeaderMap) -> Option<Call> {
    // The rest of the boundary line, the headers of the part, and then the call.
    let (_, part) = split_line(part)?;
    let (part_headers, call) = split_headers(part)?;
    let id = part_headers.get("content-id").map(|v| v.as_bytes().to_vec());
    let (line, call) = split_line(call)?;
    let mut words = std::str::from_utf8(line).ok()?.split_ascii_whitespace();
    let (method, uri): (Method, Uri) = (words.next()?.parse().ok()?, words.next()?.parse().ok()?);
    let (own, body) = split_headers(call)?;

    // JSON or a query string, so white space around it has no meaning.
    let body = Body::from(Bytes::copy_from_slice(body.trim_ascii()));
    let mut request = Request::builder().method(method).uri(uri).extension(InBatch).body(body).ok()?;
    let headers = request.headers_mut();
    for name in [header::AUTHORIZATION, header::HOST, HeaderName::from_static("x-forwarded-proto")] {
        if let Some(value) = outer.get(&name) {
            headers.insert(name, value.clone());
        }
    }
    for (name, value) in own {
        // The length no longer fits.
        if let Some(name) = name.filter(|n| *n != header::CONTENT_LENGTH) {
            headers.insert(name, value);
        }
    }
    Some(Call { id, request })
}

fn split_line(text: &[u8]) -> Option<(&[u8], &[u8])> {
    let at = memchr::memchr(b'\n', text)?;
    Some((text[..at].strip_suffix(b"\r").unwrap_or(&text[..at]), &text[at + 1..]))
}

/// Reads headers up to an empty line, which may be missing if nothing follows.
fn split_headers(mut text: &[u8]) -> Option<(HeaderMap, &[u8])> {
    let mut headers = HeaderMap::new();
    while let Some((line, rest)) = split_line(text) {
        text = rest;
        if line.is_empty() {
            break;
        }
        let colon = memchr::memchr(b':', line)?;
        let name = HeaderName::from_bytes(&line[..colon]).ok()?;
        headers.try_insert(name, HeaderValue::from_bytes(line[colon + 1..].trim_ascii()).ok()?).ok()?;
    }
    Some((headers, text))
}
