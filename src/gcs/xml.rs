//! The part of the XML API that signed URLs and the Go SDK need:
//! requests for a single object at `/<bucket>/<object>`.

use std::collections::HashMap;

use axum::body::Body;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use percent_encoding::percent_decode_str;
use serde_json::{Map, Value, json};

use super::error::{Error, Result};
use super::model::{self, Preconditions};
use super::{App, Params, Shared, authenticate, download, permit, reject_encryption, run, signed, upload};
use crate::config::Access;
use crate::storage;

/// Headers that are obeyed, or ignored in the JSON API as well.
const KNOWN_HEADERS: [&str; 10] = [
    "x-goog-hash",
    "x-goog-if-generation-match",
    "x-goog-if-metageneration-match",
    "x-goog-resumable",
    "x-goog-acl",
    "x-goog-storage-class",
    "x-goog-date",
    "x-goog-project-id",
    "x-goog-user-project",
    "x-goog-api-client",
];

/// At the end of the URLs of resumable uploads that started here.
pub const SESSION_MARK: &str = "&api=xml";

pub async fn handle(
    State(app): Shared,
    uri: Uri,
    Query(params): Params,
    method: Method,
    headers: HeaderMap,
    body: Body,
) -> Result<Response> {
    let path =
        percent_decode_str(uri.path()).decode_utf8().map_err(|_| Error::invalid("the path is not UTF-8"))?;
    let (bucket, name) = match path.trim_start_matches('/').split_once('/') {
        Some((bucket, name)) if !name.is_empty() => (bucket.to_owned(), name.to_owned()),
        _ => return Err(super::unsupported().await),
    };
    // Such as `?acl`. Without this, a PUT would replace the object with the access list.
    if params
        .iter()
        .any(|(name, value)| value.is_empty() || matches!(name.as_str(), "uploadId" | "partNumber"))
    {
        return Err(super::unsupported().await);
    }
    let user = user(&app, &method, &uri, &params, &headers).await?;
    match method {
        Method::GET | Method::HEAD => {
            let mut response =
                download(&app, user.as_deref(), bucket, name, &params, &method, &headers).await?;
            // As in S3, not for everybody: it would let others decide how a public object is shown.
            if user.is_some() {
                override_headers(&params, &mut response)?;
            }
            Ok(response)
        }
        Method::PUT => {
            permit(&app, user.as_deref(), Some(&bucket), Access::Write)?;
            let (resource, conditions) = upload_headers(&params, &headers)?;
            let written = app.storage.receive(&bucket, body.into_data_stream(), |_| {}).await?;
            let digests = model::digests(&resource, upload::goog_hashes(&headers))?;
            digests.verify(&written)?;
            let attrs = upload::attrs(&HashMap::new(), &resource)?;
            let check = conditions.into_check();
            let info = run(&app, move |s| s.commit(&bucket, &name, written, attrs, check)).await?;
            let generation = model::generation(&info);
            let headers =
                [("etag", format!("\"{}\"", info.etag)), ("x-goog-generation", generation.to_string())];
            Ok((StatusCode::OK, headers).into_response())
        }
        Method::POST if headers.get("x-goog-resumable").is_some_and(|v| v == "start") => {
            permit(&app, user.as_deref(), Some(&bucket), Access::Write)?;
            let (resource, conditions) = upload_headers(&params, &headers)?;
            let mut response =
                upload::create_session(&app, bucket, name, &HashMap::new(), conditions, &headers, &resource)
                    .await?;
            *response.status_mut() = StatusCode::CREATED;
            if let Some(location) = response.headers_mut().get_mut(header::LOCATION) {
                let marked = [location.as_bytes(), SESSION_MARK.as_bytes()].concat();
                *location = HeaderValue::from_bytes(&marked)
                    .map_err(|_| Error::invalid("the Host header is not valid"))?;
            }
            Ok(response)
        }
        Method::DELETE => {
            permit(&app, user.as_deref(), Some(&bucket), Access::Write)?;
            let check = Preconditions::parse_xml(&params, &headers)?.into_check();
            if !run(&app, move |s| s.delete(&bucket, &name, check)).await? {
                return Err(storage::Error::NoSuchKey.into());
            }
            Ok(StatusCode::NO_CONTENT.into_response())
        }
        _ => Err(super::unsupported().await),
    }
}

/// Who sent a request, or signed its URL.
async fn user(
    app: &App,
    method: &Method,
    uri: &Uri,
    params: &HashMap<String, String>,
    headers: &HeaderMap,
) -> Result<Option<String>> {
    if !signed::is_signed(params) {
        return authenticate(app, headers).await;
    }
    let (method, uri, params, headers) = (method.clone(), uri.clone(), params.clone(), headers.clone());
    let user = run(app, move |s| Ok(signed::verify(s, &method, &uri, &params, &headers))).await?;
    user.map(Some).ok_or_else(Error::bad_signature)
}

/// Describes an upload like the JSON API does.
fn upload_headers(params: &HashMap<String, String>, headers: &HeaderMap) -> Result<(Value, Preconditions)> {
    reject_encryption(headers, params)?;
    let mut resource = Map::new();
    let mut metadata = Map::new();
    for name in headers.keys() {
        // A repeated header is one with several values, also for the signature.
        let values: Vec<_> = headers.get_all(name).iter().map(HeaderValue::as_bytes).collect();
        let text = String::from_utf8(values.join(&b','))
            .map_err(|_| Error::invalid(format!("the header {name} is not UTF-8")))?;
        let field = match name.as_str() {
            "content-type" => "contentType",
            "cache-control" => "cacheControl",
            "content-disposition" => "contentDisposition",
            "content-encoding" => "contentEncoding",
            "content-language" => "contentLanguage",
            "content-md5" => "md5Hash",
            "x-goog-content-sha256" if text == "UNSIGNED-PAYLOAD" => continue,
            name => {
                if let Some(name) = name.strip_prefix("x-goog-meta-") {
                    metadata.insert(name.to_owned(), text.into());
                } else if name.starts_with("x-goog-") && !KNOWN_HEADERS.contains(&name) {
                    return Err(Error::unsupported(format!("the header {name} is not supported")));
                }
                continue;
            }
        };
        resource.insert(field.to_owned(), text.into());
    }
    resource.insert("metadata".to_owned(), metadata.into());
    Ok((json!(resource), Preconditions::parse_xml(params, headers)?))
}

fn override_headers(params: &HashMap<String, String>, response: &mut Response) -> Result<()> {
    for (param, name) in [
        ("response-content-disposition", header::CONTENT_DISPOSITION),
        ("response-content-type", header::CONTENT_TYPE),
    ] {
        if let Some(value) = params.get(param) {
            let value = HeaderValue::from_bytes(value.as_bytes()).map_err(|_| {
                Error::invalid(format!("{param} has characters that are not allowed in a header"))
            })?;
            response.headers_mut().insert(name, value);
        }
    }
    Ok(())
}
