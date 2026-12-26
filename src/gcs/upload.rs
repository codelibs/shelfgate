//! The three ways to upload: simple, multipart (metadata and data in one
//! request), and resumable.

use std::collections::HashMap;

use axum::Json;
use axum::body::{Body, BodyDataStream};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures::{StreamExt, future};
use serde_json::{Value, json};

use super::error::{Error, Result};
use super::model::{self, Preconditions, object_json};
use super::related::Related;
use super::{
    MAX_JSON, Params, SMALL_BODY_TIMEOUT, Shared, authorize, base_url, parse_resource, read_json,
    reject_encryption, run,
};
use crate::config::Access;
use crate::server::App;
use crate::storage::{self, Attrs, Digests, ObjectInfo, UploadKind, Written};

pub async fn start(
    State(app): Shared,
    Path(bucket): Path<String>,
    Query(params): Params,
    headers: HeaderMap,
    body: Body,
) -> Result<Response> {
    // Go clients continue resumable uploads with POST.
    if params.contains_key("upload_id") {
        return resume(State(app), Path(bucket), Query(params), headers, body).await;
    }
    authorize(&app, &headers, Some(&bucket), Access::Write).await?;
    reject_encryption(&headers, &params)?;
    let conditions = Preconditions::parse(&params)?;
    match params.get("uploadType").map(String::as_str) {
        Some("resumable") => start_resumable(&app, bucket, &params, conditions, &headers, body).await,
        Some("multipart") => {
            let (resource, written) = receive_multipart(&app, &bucket, &headers, body).await?;
            store(&app, bucket, &params, conditions, &headers, resource, written).await
        }
        Some("media") => {
            let written = app.storage.receive(&bucket, body.into_data_stream(), |_| {}).await?;
            let mut resource = Value::Object(serde_json::Map::new());
            if let Some(kind) = text(&headers, "content-type") {
                resource["contentType"] = kind.into();
            }
            store(&app, bucket, &params, conditions, &headers, resource, written).await
        }
        _ => Err(Error::invalid("uploadType must be media, multipart or resumable")),
    }
}

async fn store(
    app: &App,
    bucket: String,
    params: &HashMap<String, String>,
    conditions: Preconditions,
    headers: &HeaderMap,
    resource: Value,
    written: Written,
) -> Result<Response> {
    let name = object_name(params, &resource)?;
    model::digests(&resource, goog_hashes(headers))?.verify(&written)?;
    let attrs = attrs(params, &resource)?;
    let info = {
        let bucket = bucket.clone();
        run(app, move |s| s.commit(&bucket, &name, written, attrs, conditions.into_check())).await?
    };
    Ok(created(&bucket, &info, headers))
}

/// Reads a `multipart/related` body: a JSON resource, then the data.
async fn receive_multipart(
    app: &App,
    bucket: &str,
    headers: &HeaderMap,
    body: Body,
) -> Result<(Value, Written)> {
    let mut body = Related::new(text(headers, "content-type").unwrap_or(""), body.into_data_stream())?;
    let json = body.resource(MAX_JSON).await?;
    let mut resource = parse_resource(&json)?;
    let (kind, data) = body.data(MAX_JSON).await?;
    if resource["contentType"].is_null()
        && let Some(kind) = kind
    {
        resource["contentType"] = kind.into();
    }
    let written = app.storage.receive(bucket, data, |_| {}).await?;
    Ok((resource, written))
}

// --- resumable ---

async fn start_resumable(
    app: &App,
    bucket: String,
    params: &HashMap<String, String>,
    conditions: Preconditions,
    headers: &HeaderMap,
    body: Body,
) -> Result<Response> {
    let mut resource = read_json(body).await?;
    if resource.is_null() {
        resource = Value::Object(serde_json::Map::new());
    }
    if resource["contentType"].is_null()
        && let Some(kind) = text(headers, "x-upload-content-type")
    {
        resource["contentType"] = kind.into();
    }
    let name = object_name(params, &resource)?;
    create_session(app, bucket, name, params, conditions, headers, &resource).await
}

pub async fn create_session(
    app: &App,
    bucket: String,
    name: String,
    params: &HashMap<String, String>,
    conditions: Preconditions,
    headers: &HeaderMap,
    resource: &Value,
) -> Result<Response> {
    if !conditions.is_generation_only() {
        return Err(Error::unsupported("resumable uploads support only the condition ifGenerationMatch"));
    }
    let digests = model::digests(resource, goog_hashes(headers))?;
    let attrs = attrs(params, resource)?;
    let upload = {
        let bucket = bucket.clone();
        run(app, move |s| {
            s.create_upload(UploadKind::Resumable, &bucket, &name, attrs, conditions.if_generation, digests)
        })
        .await?
    };
    let location = format!(
        "{}/upload/storage/v1/b/{bucket}/o?uploadType=resumable&upload_id={}",
        base_url(headers),
        upload.id
    );
    let location =
        HeaderValue::from_str(&location).map_err(|_| Error::invalid("the Host header is not valid"))?;
    let mut response = StatusCode::OK.into_response();
    response.headers_mut().insert(header::LOCATION, location);
    if let Ok(id) = HeaderValue::from_str(&upload.id) {
        response.headers_mut().insert("x-guploader-uploadid", id);
    }
    Ok(response)
}

/// Continues a resumable upload. As in GCS, knowing the upload ID is enough:
/// it is random, shown only to the client that started the upload, and never listed.
pub async fn resume(
    State(app): Shared,
    Path(bucket): Path<String>,
    Query(params): Params,
    headers: HeaderMap,
    body: Body,
) -> Result<Response> {
    let id = upload_id(&params)?;
    let found = {
        let (id, bucket) = (id.clone(), bucket.clone());
        run(&app, move |s| match s.resumable(&id, &bucket) {
            Err(storage::Error::NoSuchUpload) => s.finished_resumable(&id, &bucket).map(Err),
            other => other.map(Ok),
        })
        .await?
    };
    let upload = match found {
        Ok(upload) => upload,
        // The client missed the reply and sent the end again.
        Err(info) => {
            let rest = body.into_data_stream().for_each(|_| future::ready(()));
            let _ = tokio::time::timeout(SMALL_BODY_TIMEOUT, rest).await;
            return Ok(created(&bucket, &info, &headers));
        }
    };
    let range = ContentRange::parse(text(&headers, "content-range"))?;
    let stored = match range.start {
        Some(start) => {
            let body: BodyDataStream = body.into_data_stream();
            let (stored, body_end) = app.storage.append_resumable(&id, start, body).await?;
            if range.ends_here && body_end < stored {
                return Err(Error::invalid("the body is shorter than what was already received"));
            }
            stored
        }
        None => {
            let id = id.clone();
            run(&app, move |s| s.resumable_offset(&id)).await?
        }
    };
    if range.total.is_some_and(|total| stored > total) {
        return Err(Error::invalid("more data was sent than announced"));
    }
    if range.total.map_or(!range.ends_here, |total| total != stored) {
        return Ok(incomplete(stored, &headers));
    }
    let digests: Digests = model::digests(&Value::Null, goog_hashes(&headers))?;
    let check = Preconditions::generation(upload.if_generation).into_check();
    let info = app.storage.finish_resumable(&id, digests, check).await?;
    Ok(created(&bucket, &info, &headers))
}

pub async fn cancel(
    State(app): Shared,
    Path(bucket): Path<String>,
    Query(params): Params,
) -> Result<StatusCode> {
    let id = upload_id(&params)?;
    run(&app, move |s| {
        s.resumable(&id, &bucket)?;
        s.abort_upload(&id)
    })
    .await?;
    // The status GCS uses, "client closed request".
    StatusCode::from_u16(499).map_err(|_| Error::invalid("unreachable"))
}

/// Tells the client how much arrived.
fn incomplete(stored: u64, headers: &HeaderMap) -> Response {
    let mut response = StatusCode::PERMANENT_REDIRECT.into_response();
    // Clients whose HTTP library would follow a 308 ask for a different signal.
    if text(headers, "x-guploader-no-308") == Some("yes") {
        *response.status_mut() = StatusCode::OK;
        response.headers_mut().insert("x-http-status-code-override", HeaderValue::from_static("308"));
    }
    if stored > 0
        && let Ok(range) = HeaderValue::from_str(&format!("bytes=0-{}", stored - 1))
    {
        response.headers_mut().insert(header::RANGE, range);
    }
    response
}

#[derive(Debug, PartialEq)]
struct ContentRange {
    /// Where the body starts; `None` if the client only asks for the status.
    start: Option<u64>,
    total: Option<u64>,
    /// The body is all that remains, whatever its length: there is no header, or `*` as the last byte.
    ends_here: bool,
}

impl ContentRange {
    fn parse(header: Option<&str>) -> Result<Self> {
        let Some(header) = header else { return Ok(Self { start: Some(0), total: None, ends_here: true }) };
        let parse = || {
            let (range, total) = header.strip_prefix("bytes ")?.split_once('/')?;
            let total = if total == "*" { None } else { Some(total.parse().ok()?) };
            if range == "*" {
                return Some(Self { start: None, total, ends_here: false });
            }
            let (start, last) = range.split_once('-')?;
            Some(Self { start: Some(start.parse().ok()?), total, ends_here: last == "*" })
        };
        parse().ok_or_else(|| Error::invalid("the Content-Range header is not valid"))
    }
}

// --- helpers ---

fn text<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

pub fn goog_hashes(headers: &HeaderMap) -> impl Iterator<Item = &str> {
    headers.get_all("x-goog-hash").iter().filter_map(|v| v.to_str().ok())
}

fn upload_id(params: &HashMap<String, String>) -> Result<String> {
    params.get("upload_id").cloned().ok_or_else(|| Error::invalid("the parameter upload_id is missing"))
}

fn object_name(params: &HashMap<String, String>, resource: &Value) -> Result<String> {
    let name = params.get("name").map(String::as_str).or_else(|| resource["name"].as_str());
    name.map(str::to_owned).ok_or_else(|| Error::invalid("the object has no name"))
}

pub fn attrs(params: &HashMap<String, String>, resource: &Value) -> Result<Attrs> {
    let encoding = params.get("contentEncoding");
    model::check_attrs(resource)?;
    model::check_attrs(&json!({"contentEncoding": encoding}))?;
    let mut attrs = Attrs { content_encoding: encoding.cloned(), ..Attrs::default() };
    model::patch_attrs(&mut attrs, resource);
    Ok(attrs)
}

fn created(bucket: &str, info: &ObjectInfo, headers: &HeaderMap) -> Response {
    Json(object_json(bucket, info, &base_url(headers))).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_ranges() {
        let parse = |text| ContentRange::parse(Some(text)).map_err(|_| ());
        let range = |start, total| Ok(ContentRange { start, total, ends_here: false });
        assert_eq!(parse("bytes 0-9/20"), range(Some(0), Some(20)));
        assert_eq!(parse("bytes 5-9/*"), range(Some(5), None));
        assert_eq!(parse("bytes */20"), range(None, Some(20)));
        assert_eq!(parse("bytes */*"), range(None, None));
        assert_eq!(parse("bytes 0-*/*"), Ok(ContentRange { start: Some(0), total: None, ends_here: true }));
        for bad in ["", "bytes", "bytes 1/2", "bytes a-b/3", "0-9/20"] {
            assert_eq!(parse(bad), Err(()), "{bad}");
        }
    }
}
