//! Signed URLs: a service-account key signs one request, and whoever has the
//! URL can send it. Verified as described in the GCS documentation.

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use aws_lc_rs::digest::{SHA256, digest};
use axum::http::{HeaderMap, Method, Uri};
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use time::PrimitiveDateTime;
use time::macros::format_description;

use super::auth::verify_signature;
use crate::storage::Storage;

const ALGORITHM: &str = "GOOG4-RSA-SHA256";
const MAX_LIFETIME: f64 = 7.0 * 24.0 * 60.0 * 60.0;
/// How far the clock of a client may be ahead.
const MAX_SKEW: f64 = 15.0 * 60.0;

pub fn is_signed(params: &HashMap<String, String>) -> bool {
    ["X-Goog-Signature", "X-Goog-Algorithm", "Signature", "GoogleAccessId"]
        .iter()
        .any(|name| params.contains_key(*name))
}

/// Returns the user who signed a request.
pub fn verify(
    storage: &Storage,
    method: &Method,
    uri: &Uri,
    params: &HashMap<String, String>,
    headers: &HeaderMap,
) -> Option<String> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs_f64();
    if params.contains_key("Signature") {
        verify_v2(storage, method, uri, params, headers, now)
    } else {
        verify_v4(storage, method, uri, params, headers, now)
    }
}

/// The older scheme, still the default of the Python and Node SDKs.
fn verify_v2(
    storage: &Storage,
    method: &Method,
    uri: &Uri,
    params: &HashMap<String, String>,
    headers: &HeaderMap,
    now: f64,
) -> Option<String> {
    let expires = params.get("Expires")?;
    if now > expires.parse().ok()? {
        return None;
    }
    let md5 = header(headers, "content-md5").unwrap_or_default();
    let kind = header(headers, "content-type").unwrap_or_default();
    let mut text = format!("{method}\n{md5}\n{kind}\n{expires}\n");
    for name in extension_headers(headers) {
        text += &format!("{name}:{}\n", header(headers, name)?);
    }
    text += uri.path();
    let signature = BASE64_STANDARD.decode(params.get("Signature")?).ok()?;
    verify_signature(storage, params.get("GoogleAccessId")?, text.as_bytes(), &signature)
}

fn verify_v4(
    storage: &Storage,
    method: &Method,
    uri: &Uri,
    params: &HashMap<String, String>,
    headers: &HeaderMap,
    now: f64,
) -> Option<String> {
    let param = |name: &str| params.get(name).map(String::as_str);
    if param("X-Goog-Algorithm") != Some(ALGORITHM) {
        return None;
    }
    let date = param("X-Goog-Date")?;
    let format = format_description!("[year][month][day]T[hour][minute][second]Z");
    let start = PrimitiveDateTime::parse(date, &format).ok()?.assume_utc().unix_timestamp() as f64;
    // The Node SDK sends fractions of seconds.
    let lifetime: f64 = param("X-Goog-Expires")?.parse().ok()?;
    if !(0.0..=MAX_LIFETIME).contains(&lifetime) || now < start - MAX_SKEW || now > start + lifetime {
        return None;
    }
    let (client_email, scope) = param("X-Goog-Credential")?.split_once('/')?;

    let signed_headers = param("X-Goog-SignedHeaders")?;
    let names: Vec<_> = signed_headers.split(';').collect();
    // Or whoever has the URL could change what it does.
    if !names.contains(&"host") || extension_headers(headers).iter().any(|name| !names.contains(name)) {
        return None;
    }
    let mut query: Vec<_> = uri.query()?.split('&').map(|p| p.split_once('=').unwrap_or((p, ""))).collect();
    query.retain(|(name, _)| *name != "X-Goog-Signature");
    query.sort_unstable();
    let query: Vec<_> = query.iter().map(|(name, value)| format!("{name}={value}")).collect();
    let query = query.join("&");
    let payload = header(headers, "x-goog-content-sha256").unwrap_or_else(|| "UNSIGNED-PAYLOAD".into());
    let signature = hex::decode(param("X-Goog-Signature")?).ok()?;

    let host = header(headers, "host")?;
    // The Node SDK signs the host without the port.
    let without_port = host.rsplit_once(':').map(|(name, _)| name.to_owned());
    [Some(host), without_port].into_iter().flatten().find_map(|host| {
        let mut request = format!("{method}\n{}\n{query}\n", uri.path());
        for name in &names {
            let value = if *name == "host" { host.clone() } else { header(headers, name)? };
            request += &format!("{name}:{value}\n");
        }
        request += &format!("\n{signed_headers}\n{payload}");
        let hash = hex::encode(digest(&SHA256, request.as_bytes()));
        let text = format!("{ALGORITHM}\n{date}\n{scope}\n{hash}");
        verify_signature(storage, client_email, text.as_bytes(), &signature)
    })
}

/// Names of the headers that change what a request does, in order.
fn extension_headers(headers: &HeaderMap) -> Vec<&str> {
    let mut names: Vec<_> = headers.keys().map(|name| name.as_str()).collect();
    names.retain(|name| name.starts_with("x-goog-") && *name != "x-goog-content-sha256");
    names.sort_unstable();
    names
}

/// The value of a header in the form that is signed, `None` if it is missing or not text.
fn header(headers: &HeaderMap, name: &str) -> Option<String> {
    let mut values = Vec::new();
    for value in headers.get_all(name) {
        let value = std::str::from_utf8(value.as_bytes()).ok()?;
        values.push(value.split_ascii_whitespace().collect::<Vec<_>>().join(" "));
    }
    (!values.is_empty()).then(|| values.join(","))
}
