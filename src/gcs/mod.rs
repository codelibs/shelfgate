//! GCS front end: the JSON API, and what is needed of the XML API.

pub mod auth;
mod batch;
mod error;
mod glob;
mod model;
mod related;
mod signed;
mod upload;
mod xml;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use async_compression::tokio::bufread::GzipDecoder;
use axum::body::{Body, Bytes};
use axum::extract::{FromRequest, Path, Query, RawQuery, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use axum::{Extension, Json, Router};
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use futures::TryStreamExt;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::{ReaderStream, StreamReader};

use self::error::{Error, Result};
use self::model::{Preconditions, bucket_json, object_json};
use crate::config::Access;
use crate::server::{App, health};
use crate::storage::{self, Attrs, BucketSettings, ListQuery, Range, Storage, blocking};

type Params = Query<HashMap<String, String>>;
type Shared = State<Arc<App>>;

const MAX_PAGE: usize = 1000;
const MAX_JSON: usize = 1024 * 1024;
/// For bodies that are read as a whole. Without it, stalled clients would use up all connections.
const SMALL_BODY_TIMEOUT: Duration = Duration::from_secs(30);
const READ_BUFFER: usize = 256 * 1024;
/// Of one compose request, as in GCS.
const MAX_COMPONENTS: usize = 32;

pub fn router(app: &Arc<App>) -> Router {
    let object = get(get_object).delete(delete_object).patch(patch_object).put(update_object);
    let upload = post(upload::start).put(upload::resume).delete(upload::cancel);
    let router = Router::new()
        .route("/healthz", get(health))
        .route("/token", post(token))
        .route("/storage/v1/b", get(list_buckets).post(create_bucket))
        .route(
            "/storage/v1/b/{bucket}",
            get(get_bucket).patch(patch_bucket).put(update_bucket).delete(delete_bucket),
        )
        .route("/storage/v1/b/{bucket}/storageLayout", get(storage_layout))
        .route("/storage/v1/b/{bucket}/iam/testPermissions", get(test_permissions))
        .route("/storage/v1/b/{bucket}/managedFolders", get(list_managed_folders))
        .route("/storage/v1/b/{bucket}/o", get(list_objects))
        .route("/storage/v1/b/{bucket}/o/{object}", object)
        .route(
            "/storage/v1/b/{bucket}/o/{object}/rewriteTo/b/{to_bucket}/o/{to_object}",
            post(rewrite_object),
        )
        .route("/storage/v1/b/{bucket}/o/{object}/copyTo/b/{to_bucket}/o/{to_object}", post(copy_object))
        .route("/storage/v1/b/{bucket}/o/{object}/moveTo/o/{to_object}", post(move_object))
        .route("/storage/v1/b/{bucket}/o/{object}/compose", post(compose_object))
        .route("/download/storage/v1/b/{bucket}/o/{object}", get(download_object))
        .route("/upload/storage/v1/b/{bucket}/o", upload)
        .route("/resumable/upload/storage/v1/b/{bucket}/o", post(upload::start))
        // As narrow as possible: buckets can be called `storage` or `batch`.
        .route("/storage/v1/{*rest}", any(unsupported))
        .route("/batch/storage/v1", post(batch::batch))
        .route("/batch/storage/v1/{*rest}", any(unsupported))
        .fallback(xml::handle)
        .method_not_allowed_fallback(unsupported)
        .with_state(app.clone());
    // Around the whole router, because it can change what a request is routed to.
    Router::new().fallback_service(router).layer(middleware::from_fn(normalize))
}

/// Undoes two habits of the Java SDK: it compresses request bodies, and hides methods
/// and long URLs that some proxies cannot handle inside of POST requests.
async fn normalize(mut request: Request, next: Next) -> Response {
    let path = request.uri().path();
    let is_json = path == "/token"
        || path == "/batch/storage/v1"
        || [
            "/storage/v1/",
            "/upload/storage/v1/",
            "/download/storage/v1/",
            "/resumable/upload/storage/v1/",
            "/batch/storage/v1/",
        ]
        .iter()
        .any(|prefix| path.starts_with(prefix));
    if !is_json || request.uri().query().is_some_and(|q| q.ends_with(xml::SESSION_MARK)) {
        // Here these headers mean what they say.
        return next.run(request).await;
    }
    if request.headers().get(header::CONTENT_ENCODING).is_some_and(|v| v == "gzip") {
        request.headers_mut().remove(header::CONTENT_ENCODING);
        request.headers_mut().remove(header::CONTENT_LENGTH);
        request = request.map(|body| {
            let compressed = StreamReader::new(body.into_data_stream().map_err(std::io::Error::other));
            let mut content = GzipDecoder::new(compressed);
            content.multiple_members(true);
            Body::from_stream(ReaderStream::new(content))
        });
    }
    let hidden = request.headers_mut().remove("x-http-method-override");
    if *request.method() == Method::POST
        && let Some(method) = hidden.and_then(|v| Method::from_bytes(v.as_bytes()).ok())
    {
        if method == Method::GET {
            request = match query_from_body(request).await {
                Ok(request) => request,
                Err(e) => return e.into_response(),
            };
        }
        *request.method_mut() = method;
    }
    next.run(request).await
}

/// A GET request whose URL got too long has its query string in the body.
async fn query_from_body(request: Request) -> Result<Request> {
    let (mut parts, body) = request.into_parts();
    let query = read_body(body, MAX_JSON).await?;
    let query = std::str::from_utf8(&query).unwrap_or("").trim();
    if !query.is_empty() {
        parts.uri = format!("{}?{query}", parts.uri.path())
            .parse()
            .map_err(|_| Error::invalid("the body is not a query string"))?;
    }
    Ok(Request::from_parts(parts, Body::empty()))
}

async fn unsupported() -> Error {
    Error::unsupported("this operation is not supported by shelfgate")
}

// --- access ---

/// Fails unless the request may access `bucket` (`None`: the whole server).
async fn authorize(app: &App, headers: &HeaderMap, bucket: Option<&str>, need: Access) -> Result<()> {
    permit(app, authenticate(app, headers).await?.as_deref(), bucket, need)
}

fn permit(app: &App, user: Option<&str>, bucket: Option<&str>, need: Access) -> Result<()> {
    if app.users.allows(user, bucket, need) {
        return Ok(());
    }
    Err(if user.is_some() {
        Error::forbidden()
    } else {
        Error::unauthorized("anonymous access is not allowed")
    })
}

/// The user of a request, `None` if it is anonymous.
async fn authenticate(app: &App, headers: &HeaderMap) -> Result<Option<String>> {
    let Some(value) = headers.get(header::AUTHORIZATION) else { return Ok(None) };
    let token =
        value.to_str().ok().and_then(|v| v.split_once(' ')).filter(|v| v.0.eq_ignore_ascii_case("bearer"));
    let token = token.ok_or_else(|| Error::unauthorized("a bearer token is required"))?.1.trim().to_owned();
    let storage = app.storage.clone();
    let verified = blocking(move || Ok(auth::verify(&storage, &token))).await?;
    let verified = verified.ok_or_else(|| Error::unauthorized("the token is not valid"))?;
    Ok(Some(verified.user))
}

async fn token(State(app): Shared, request: Request) -> Response {
    let form = axum::Form::<HashMap<String, String>>::from_request(request, &());
    let form = match tokio::time::timeout(SMALL_BODY_TIMEOUT, form).await {
        Ok(Ok(form)) => form,
        Ok(Err(rejection)) => return rejection.into_response(),
        Err(_) => return Error::from(storage::Error::BodyTimeout).into_response(),
    };
    let assertion = form.get("assertion").cloned().unwrap_or_default();
    let storage = app.storage.clone();
    let verified = {
        let assertion = assertion.clone();
        blocking(move || Ok(auth::verify(&storage, &assertion))).await.ok().flatten()
    };
    match verified {
        Some(token) => Json(json!({
            "access_token": assertion,
            "expires_in": token.expires_in,
            "token_type": "Bearer",
        }))
        .into_response(),
        None => {
            let body = json!({"error": "invalid_grant", "error_description": "the assertion is not valid"});
            (StatusCode::BAD_REQUEST, Json(body)).into_response()
        }
    }
}

/// Runs a storage operation on a thread that may block.
async fn run<T, F>(app: &App, f: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce(&Storage) -> storage::Result<T> + Send + 'static,
{
    let storage = app.storage.clone();
    Ok(blocking(move || f(&storage)).await?)
}

/// The URL the client used, for links in responses.
fn base_url(headers: &HeaderMap) -> String {
    let text = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    let scheme = text("x-forwarded-proto").filter(|s| *s == "https").unwrap_or("http");
    format!("{scheme}://{}", text("host").unwrap_or("localhost"))
}

fn reject_params(params: &HashMap<String, String>, names: &[&str]) -> Result<()> {
    // The Go SDK always sends some parameters, empty or false when unused.
    match names
        .iter()
        .find(|n| params.get(**n).is_some_and(|v| !v.is_empty() && !v.eq_ignore_ascii_case("false")))
    {
        Some(name) => Err(Error::unsupported(format!("the parameter {name} is not supported"))),
        None => Ok(()),
    }
}

fn is_true(params: &HashMap<String, String>, name: &str) -> bool {
    params.get(name).is_some_and(|v| v.eq_ignore_ascii_case("true"))
}

fn reject_encryption(headers: &HeaderMap, params: &HashMap<String, String>) -> Result<()> {
    reject_params(params, &["kmsKeyName", "destinationKmsKeyName"])?;
    if headers.contains_key("x-goog-encryption-key")
        || headers.contains_key("x-goog-copy-source-encryption-key")
    {
        return Err(Error::unsupported("customer-supplied encryption keys are not supported"));
    }
    Ok(())
}

async fn read_body(body: Body, limit: usize) -> Result<Bytes> {
    tokio::time::timeout(SMALL_BODY_TIMEOUT, axum::body::to_bytes(body, limit))
        .await
        .map_err(|_| storage::Error::BodyTimeout)?
        .map_err(|_| Error::invalid("the request body is incomplete or too large"))
}

async fn read_json(body: Body) -> Result<Value> {
    let bytes = read_body(body, MAX_JSON).await?;
    if bytes.is_empty() {
        return Ok(Value::Null);
    }
    parse_resource(&bytes)
}

fn parse_resource(json: &[u8]) -> Result<Value> {
    let value: Value = serde_json::from_slice(json)
        .map_err(|e| Error::invalid(format!("the metadata is not valid JSON: {e}")))?;
    if value.is_object() || value.is_null() {
        Ok(value)
    } else {
        Err(Error::invalid("the metadata is not a JSON object"))
    }
}

// --- buckets ---

async fn list_buckets(State(app): Shared, Query(params): Params, headers: HeaderMap) -> Result<Json<Value>> {
    let user = authenticate(&app, &headers).await?;
    if user.is_none() {
        return Err(Error::unauthorized("anonymous access is not allowed"));
    }
    let base = base_url(&headers);
    let prefix = params.get("prefix").map_or("", String::as_str);
    let items: Vec<_> = run(&app, Storage::list_buckets)
        .await?
        .iter()
        .filter(|b| {
            b.name.starts_with(prefix) && app.users.allows(user.as_deref(), Some(&b.name), Access::Read)
        })
        .map(|b| bucket_json(b, &base))
        .collect();
    Ok(Json(json!({"kind": "storage#buckets", "items": items})))
}

async fn create_bucket(
    State(app): Shared,
    Query(params): Params,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<Value>> {
    authorize(&app, &headers, None, Access::Write).await?;
    reject_params(&params, &["enableObjectRetention"])?;
    let body = read_json(body).await?;
    let name = body["name"].as_str().ok_or_else(|| Error::invalid("the bucket has no name"))?.to_owned();
    model::check_bucket(&body)?;
    let location = body["location"].as_str().filter(|l| !l.is_empty()).map(str::to_uppercase);
    let mut settings = BucketSettings { location, ..BucketSettings::default() };
    model::patch_labels(&mut settings.labels, &body)?;
    let bucket = run(&app, move |s| s.create_bucket(&name, &settings)).await?;
    Ok(Json(bucket_json(&bucket, &base_url(&headers))))
}

async fn get_bucket(
    State(app): Shared,
    Path(name): Path<String>,
    Query(params): Params,
    headers: HeaderMap,
) -> Result<Json<Value>> {
    authorize(&app, &headers, Some(&name), Access::Read).await?;
    let bucket = run(&app, move |s| s.head_bucket(&name)).await?;
    Preconditions::parse(&params)?.check_bucket_read(&bucket)?;
    Ok(Json(bucket_json(&bucket, &base_url(&headers))))
}

async fn delete_bucket(
    State(app): Shared,
    Path(name): Path<String>,
    Query(params): Params,
    headers: HeaderMap,
) -> Result<StatusCode> {
    authorize(&app, &headers, None, Access::Write).await?;
    authorize(&app, &headers, Some(&name), Access::Write).await?;
    let conditions = Preconditions::parse(&params)?;
    run(&app, move |s| {
        conditions.check_bucket(&s.head_bucket(&name)?)?;
        s.delete_bucket(&name)
    })
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn patch_bucket(
    State(app): Shared,
    Path(name): Path<String>,
    Query(params): Params,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<Value>> {
    change_bucket(&app, name, &params, &headers, body, false).await
}

async fn update_bucket(
    State(app): Shared,
    Path(name): Path<String>,
    Query(params): Params,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<Value>> {
    change_bucket(&app, name, &params, &headers, body, true).await
}

/// Labels are the only setting that can change. As when creating a bucket,
/// settings that would matter are refused.
async fn change_bucket(
    app: &App,
    name: String,
    params: &HashMap<String, String>,
    headers: &HeaderMap,
    body: Body,
    replace: bool,
) -> Result<Json<Value>> {
    authorize(app, headers, Some(&name), Access::Write).await?;
    let conditions = Preconditions::parse(params)?;
    let body = read_json(body).await?;
    model::check_bucket(&body)?;
    let bucket = run(app, move |s| {
        Ok(s.update_labels(&name, |bucket| {
            conditions.check_bucket(bucket)?;
            let mut labels = if replace { BTreeMap::new() } else { bucket.settings.labels.clone() };
            model::patch_labels(&mut labels, &body)?;
            Ok::<_, Error>(labels)
        }))
    })
    .await??;
    Ok(Json(bucket_json(&bucket, &base_url(headers))))
}

/// Clients ask whether directories are real, as in buckets with a hierarchical namespace.
async fn storage_layout(
    State(app): Shared,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Result<Json<Value>> {
    authorize(&app, &headers, Some(&name), Access::Read).await?;
    let bucket = run(&app, move |s| s.head_bucket(&name)).await?;
    Ok(Json(json!({
        "kind": "storage#storageLayout",
        "bucket": bucket.name,
        "location": model::location(&bucket),
        "locationType": "region",
        "hierarchicalNamespace": {"enabled": false},
    })))
}

/// There are none, but gcloud looks for them before it deletes a bucket.
async fn list_managed_folders(
    State(app): Shared,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Result<Json<Value>> {
    authorize(&app, &headers, Some(&name), Access::Read).await?;
    run(&app, move |s| s.head_bucket(&name)).await?;
    Ok(Json(json!({"kind": "storage#managedFolders", "items": []})))
}

async fn test_permissions(
    State(app): Shared,
    Path(name): Path<String>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
) -> Result<Json<Value>> {
    let user = authenticate(&app, &headers).await?;
    let has = |bucket, need| app.users.allows(user.as_deref(), bucket, need);
    let access = [Access::Write, Access::Read].into_iter().find(|need| has(Some(&name), *need));
    let access = access.unwrap_or(Access::None);
    let may_delete = access == Access::Write && has(None, Access::Write);
    // Without any access, not even whether the bucket exists.
    if access != Access::None {
        run(&app, move |s| s.head_bucket(&name)).await?;
    }
    let mut body = json!({"kind": "storage#testIamPermissionsResponse"});
    let permissions = model::permissions(query.as_deref().unwrap_or(""), access, may_delete);
    if !permissions.is_empty() {
        body["permissions"] = permissions.into();
    }
    Ok(Json(body))
}

// --- objects ---

async fn list_objects(
    State(app): Shared,
    Path(bucket): Path<String>,
    Query(params): Params,
    headers: HeaderMap,
) -> Result<Json<Value>> {
    authorize(&app, &headers, Some(&bucket), Access::Read).await?;
    // `versions` asks for all versions, but there is only one of each object.
    reject_params(&params, &["filter", "softDeleted"])?;
    let max = match params.get("maxResults") {
        Some(text) => text.parse::<usize>().map_err(|_| Error::invalid("maxResults is not a number"))?,
        None => MAX_PAGE,
    };
    let after = match params.get("pageToken").filter(|t| !t.is_empty()) {
        Some(token) => {
            let name = BASE64_STANDARD.decode(token).ok().and_then(|b| String::from_utf8(b).ok());
            Some(name.ok_or_else(|| Error::invalid("pageToken is not valid"))?)
        }
        None => None,
    };
    let query = ListQuery {
        prefix: params.get("prefix").cloned().unwrap_or_default(),
        delimiter: params.get("delimiter").cloned(),
        after,
        // Zero means "no preference" here.
        max: if max == 0 { MAX_PAGE } else { max.min(MAX_PAGE) },
        start: params.get("startOffset").cloned().unwrap_or_default(),
        end: params.get("endOffset").filter(|v| !v.is_empty()).cloned(),
        glob: params.get("matchGlob").filter(|v| !v.is_empty()).map(|v| glob::parse(v)).transpose()?,
        trailing_delimiter: is_true(&params, "includeTrailingDelimiter"),
    };
    let name = bucket.clone();
    let listing = run(&app, move |s| s.list(&name, &query)).await?;
    let base = base_url(&headers);
    let mut body = json!({
        "kind": "storage#objects",
        "items": listing.objects.iter().map(|o| object_json(&bucket, o, &base)).collect::<Vec<_>>(),
    });
    if !listing.prefixes.is_empty() {
        body["prefixes"] = listing.prefixes.into();
    }
    if let Some(next) = listing.next {
        body["nextPageToken"] = BASE64_STANDARD.encode(next).into();
    }
    Ok(Json(body))
}

async fn get_object(
    State(app): Shared,
    Path((bucket, name)): Path<(String, String)>,
    Query(params): Params,
    method: Method,
    headers: HeaderMap,
    in_batch: Option<Extension<batch::InBatch>>,
) -> Result<Response> {
    if params.get("alt").is_some_and(|alt| alt == "media") {
        if in_batch.is_some() {
            return Err(Error::unsupported("a batch cannot transfer objects"));
        }
        let user = authenticate(&app, &headers).await?;
        return download(&app, user.as_deref(), bucket, name, &params, &method, &headers).await;
    }
    authorize(&app, &headers, Some(&bucket), Access::Read).await?;
    let preconditions = Preconditions::parse(&params)?;
    let info = {
        let bucket = bucket.clone();
        run(&app, move |s| s.head(&bucket, &name)).await?
    };
    preconditions.check_read(&info)?;
    Ok(Json(object_json(&bucket, &info, &base_url(&headers))).into_response())
}

async fn download_object(
    State(app): Shared,
    Path((bucket, name)): Path<(String, String)>,
    Query(params): Params,
    method: Method,
    headers: HeaderMap,
) -> Result<Response> {
    let user = authenticate(&app, &headers).await?;
    download(&app, user.as_deref(), bucket, name, &params, &method, &headers).await
}

async fn download(
    app: &App,
    user: Option<&str>,
    bucket: String,
    name: String,
    params: &HashMap<String, String>,
    method: &Method,
    headers: &HeaderMap,
) -> Result<Response> {
    permit(app, user, Some(&bucket), Access::Read)?;
    reject_encryption(headers, params)?;
    let preconditions = Preconditions::parse_xml(params, headers)?;
    let (info, file) = run(app, move |s| s.open_object(&bucket, &name)).await?;
    preconditions.check_read(&info)?;
    model::check_http(headers, &info)?;

    // A client that continues a download wants everything if the object changed.
    let is_current = headers.get(header::IF_RANGE).is_none_or(|v| {
        *v == format!("\"{}\"", info.etag).as_str() || *v == model::http_date(info.mtime_ns).as_str()
    });
    let range = match headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        Some(text) if is_current => parse_range(text, info.size)?,
        _ => None,
    };
    let (start, end) = range.as_ref().map_or((0, info.size), |r| (r.start, r.end));
    let body = match file {
        Some(file) if *method != Method::HEAD => {
            let mut file = tokio::fs::File::from_std(file);
            file.seek(std::io::SeekFrom::Start(start)).await.map_err(storage::Error::from)?;
            Body::from_stream(ReaderStream::with_capacity(file.take(end - start), READ_BUFFER))
        }
        _ => Body::empty(),
    };
    let mut response = Response::new(body);
    if range.is_some() {
        *response.status_mut() = StatusCode::PARTIAL_CONTENT;
    }
    let out = response.headers_mut();
    let mut set = |name: &str, value: String| {
        // Metadata from sidecars may hold characters that headers cannot carry.
        if let (Ok(name), Ok(value)) = (HeaderName::try_from(name), HeaderValue::from_bytes(value.as_bytes()))
        {
            out.append(name, value);
        }
    };
    if range.is_some() {
        set("content-range", format!("bytes {start}-{}/{}", end - 1, info.size));
    }
    set("content-length", (end - start).to_string());
    set("content-type", info.content_type());
    set("accept-ranges", "bytes".into());
    set("etag", format!("\"{}\"", info.etag));
    set("last-modified", model::http_date(info.mtime_ns));
    set("x-goog-generation", model::generation(&info).to_string());
    set("x-goog-metageneration", info.metageneration.to_string());
    set("x-goog-storage-class", "STANDARD".into());
    set("x-goog-stored-content-length", info.size.to_string());
    set(
        "x-goog-stored-content-encoding",
        info.attrs.content_encoding.clone().unwrap_or_else(|| "identity".into()),
    );
    if let Some(crc32c) = info.crc32c {
        set("x-goog-hash", format!("crc32c={}", BASE64_STANDARD.encode(crc32c.to_be_bytes())));
    }
    if let Some(md5) = info.md5() {
        set("x-goog-hash", format!("md5={}", BASE64_STANDARD.encode(md5)));
    }
    let attrs = info.attrs;
    for (name, value) in [
        ("cache-control", attrs.cache_control),
        ("content-disposition", attrs.content_disposition),
        ("content-encoding", attrs.content_encoding),
        ("content-language", attrs.content_language),
        ("expires", attrs.expires),
    ] {
        if let Some(value) = value {
            set(name, value);
        }
    }
    for (name, value) in attrs.metadata {
        set(&format!("x-goog-meta-{name}"), value);
    }
    Ok(response)
}

/// A single byte range. Anything else is ignored, as HTTP allows.
fn parse_range(header: &str, size: u64) -> Result<Option<Range>> {
    let Some((first, last)) = header.strip_prefix("bytes=").and_then(|r| r.split_once('-')) else {
        return Ok(None);
    };
    let range = match (first.parse::<u64>(), last.parse::<u64>()) {
        (Ok(first), Ok(last)) if first <= last => first..size.min(last.saturating_add(1)),
        (Ok(first), Err(_)) if last.is_empty() => first..size,
        (Err(_), Ok(count)) if first.is_empty() => size.saturating_sub(count)..size,
        _ => return Ok(None),
    };
    if range.is_empty() { Err(Error::range_not_satisfiable(size)) } else { Ok(Some(range)) }
}

async fn delete_object(
    State(app): Shared,
    Path((bucket, name)): Path<(String, String)>,
    Query(params): Params,
    headers: HeaderMap,
) -> Result<StatusCode> {
    authorize(&app, &headers, Some(&bucket), Access::Write).await?;
    let check = Preconditions::parse(&params)?.into_check();
    if run(&app, move |s| s.delete(&bucket, &name, check)).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(storage::Error::NoSuchKey.into())
    }
}

async fn patch_object(
    State(app): Shared,
    Path((bucket, name)): Path<(String, String)>,
    Query(params): Params,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<Value>> {
    change_attrs(&app, bucket, name, &params, &headers, body, false).await
}

async fn update_object(
    State(app): Shared,
    Path((bucket, name)): Path<(String, String)>,
    Query(params): Params,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<Value>> {
    change_attrs(&app, bucket, name, &params, &headers, body, true).await
}

async fn change_attrs(
    app: &App,
    bucket: String,
    name: String,
    params: &HashMap<String, String>,
    headers: &HeaderMap,
    body: Body,
    replace: bool,
) -> Result<Json<Value>> {
    authorize(app, headers, Some(&bucket), Access::Write).await?;
    let check = Preconditions::parse(params)?.into_check();
    let body = read_json(body).await?;
    model::check_attrs(&body)?;
    let info = {
        let bucket = bucket.clone();
        run(app, move |s| {
            s.update_attrs(&bucket, &name, check, |attrs| {
                if replace {
                    *attrs = attrs.only_s3();
                }
                model::patch_attrs(attrs, &body);
            })
        })
        .await?
    };
    Ok(Json(object_json(&bucket, &info, &base_url(headers))))
}

type CopyPath = Path<(String, String, String, String)>;

async fn copy_object(
    State(app): Shared,
    Path(path): CopyPath,
    Query(params): Params,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<Value>> {
    copy(&app, path, &params, &headers, body).await.map(Json)
}

/// Always finishes in one call, so clients never see a rewrite token.
async fn rewrite_object(
    State(app): Shared,
    Path(path): CopyPath,
    Query(params): Params,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<Value>> {
    let resource = copy(&app, path, &params, &headers, body).await?;
    Ok(Json(json!({
        "kind": "storage#rewriteResponse",
        "totalBytesRewritten": resource["size"],
        "objectSize": resource["size"],
        "done": true,
        "resource": resource,
    })))
}

async fn copy(
    app: &App,
    (bucket, name, to_bucket, to_name): (String, String, String, String),
    params: &HashMap<String, String>,
    headers: &HeaderMap,
    body: Body,
) -> Result<Value> {
    authorize(app, headers, Some(&bucket), Access::Read).await?;
    authorize(app, headers, Some(&to_bucket), Access::Write).await?;
    reject_encryption(headers, params)?;
    let source_check = Preconditions::parse_source(params)?.into_check();
    let check = Preconditions::parse(params)?.into_check();
    let body = read_json(body).await?;
    model::check_attrs(&body)?;
    let info = {
        let to_bucket = to_bucket.clone();
        run(app, move |s| {
            let opened = s.open_object(&bucket, &name)?;
            if let Some(check) = source_check {
                check(Some(&opened.0))?;
            }
            let written = s.stage_copies(std::slice::from_ref(&opened), &to_bucket)?;
            let source = opened.0;
            // Metadata in the request replaces that of the source as a whole.
            let mut attrs = source.attrs.only_s3();
            model::patch_attrs(&mut attrs, &body);
            if attrs == source.attrs.only_s3() {
                attrs = source.attrs;
            } else if attrs.content_type.is_none() {
                attrs.content_type = source.attrs.content_type;
            }
            s.commit(&to_bucket, &to_name, written, attrs, check)
        })
        .await?
    };
    Ok(object_json(&to_bucket, &info, &base_url(headers)))
}

async fn move_object(
    State(app): Shared,
    Path((bucket, name, to_name)): Path<(String, String, String)>,
    Query(params): Params,
    headers: HeaderMap,
) -> Result<Json<Value>> {
    authorize(&app, &headers, Some(&bucket), Access::Write).await?;
    let source_check = Preconditions::parse_source(&params)?.into_check();
    let check = Preconditions::parse(&params)?.into_check();
    let info = {
        let bucket = bucket.clone();
        run(&app, move |s| s.move_object(&bucket, &name, &to_name, source_check, check)).await?
    };
    Ok(Json(object_json(&bucket, &info, &base_url(&headers))))
}

/// Joins up to 32 objects of a bucket. Clients use this to upload large files in parallel.
async fn compose_object(
    State(app): Shared,
    Path((bucket, name)): Path<(String, String)>,
    Query(params): Params,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<Value>> {
    authorize(&app, &headers, Some(&bucket), Access::Write).await?;
    reject_encryption(&headers, &params)?;
    let check = Preconditions::parse(&params)?.into_check();
    let body = read_json(body).await?;
    let sources = body["sourceObjects"].as_array().filter(|s| (1..=MAX_COMPONENTS).contains(&s.len()));
    let sources = sources.ok_or_else(|| Error::invalid("sourceObjects needs 1 to 32 objects"))?;
    let mut components = Vec::with_capacity(sources.len());
    for source in sources {
        let name = source["name"].as_str().ok_or_else(|| Error::invalid("a source object has no name"))?;
        components.push((name.to_owned(), Preconditions::parse_component(source)?.into_check()));
    }
    let delete_sources = body["deleteSourceObjects"].as_bool().unwrap_or(false);
    model::check_attrs(&body["destination"])?;
    let mut attrs = Attrs::default();
    model::patch_attrs(&mut attrs, &body["destination"]);
    let info = {
        let bucket = bucket.clone();
        run(&app, move |s| {
            let mut opened = Vec::with_capacity(components.len());
            for (source, source_check) in components {
                let object = s.open_object(&bucket, &source)?;
                if let Some(check) = source_check {
                    check(Some(&object.0))?;
                }
                opened.push(object);
            }
            let written = s.stage_copies(&opened, &bucket)?;
            let info = s.commit(&bucket, &name, written, attrs, check)?;
            if delete_sources {
                // The target may be one of them. By now it is another version.
                for source in opened {
                    s.delete_opened(&bucket, source)?;
                }
            }
            Ok(info)
        })
        .await?
    };
    Ok(Json(object_json(&bucket, &info, &base_url(&headers))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges() {
        let parse = |text| parse_range(text, 10).map_err(|_| ());
        assert_eq!(parse("bytes=0-3"), Ok(Some(0..4)));
        assert_eq!(parse("bytes=8-99"), Ok(Some(8..10)));
        assert_eq!(parse("bytes=4-"), Ok(Some(4..10)));
        assert_eq!(parse("bytes=-3"), Ok(Some(7..10)));
        assert_eq!(parse("bytes=-99"), Ok(Some(0..10)));
        assert_eq!(parse("bytes=10-"), Err(()));
        assert_eq!(parse("bytes=-0"), Err(()));
        for ignored in ["bytes=3-1", "bytes=0-1,3-4", "lines=1-2", "bytes=x-y"] {
            assert_eq!(parse(ignored), Ok(None), "{ignored}");
        }
        assert!(parse_range("bytes=0-0", 0).is_err());
    }
}
