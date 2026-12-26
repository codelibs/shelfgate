//! Conversions between stored objects and GCS resources.

use std::collections::{BTreeMap, HashMap};

use axum::http::{HeaderMap, HeaderValue, header};
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use serde_json::{Map, Value, json};
use time::format_description::BorrowedFormatItem;
use time::format_description::well_known::Rfc3339;
use time::macros::format_description;
use time::{OffsetDateTime, PrimitiveDateTime};

use super::error::{Error, Result};
use crate::config::Access;
use crate::storage::{self, Attrs, BucketInfo, Check, Digests, ObjectInfo};

const HTTP_DATE: &[BorrowedFormatItem] =
    format_description!("[weekday repr:short], [day] [month repr:short] [year] [hour]:[minute]:[second] GMT");

/// Every write gets a new mtime, so it can serve as the generation.
pub fn generation(info: &ObjectInfo) -> i64 {
    info.mtime_ns.max(1)
}

fn datetime(ns: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp_nanos(ns.into()).unwrap_or(OffsetDateTime::UNIX_EPOCH)
}

fn rfc3339(ns: i64) -> String {
    // Some clients cannot parse more than milliseconds.
    datetime(ns / 1_000_000 * 1_000_000).format(&Rfc3339).unwrap_or_default()
}

pub fn http_date(ns: i64) -> String {
    datetime(ns).format(HTTP_DATE).unwrap_or_default()
}

/// The conditions every HTTP server knows, in the order that HTTP gives them.
pub fn check_http(headers: &HeaderMap, info: &ObjectInfo) -> Result<()> {
    let text = |name| headers.get(name).and_then(|v| v.to_str().ok());
    let names_it = |list: &str| {
        let mut tags = list.split(',').map(|tag| tag.trim().trim_start_matches("W/").trim_matches('"'));
        tags.any(|tag| tag == "*" || tag == info.etag)
    };
    // Dates that cannot be parsed do not count.
    let is_newer = |date: &str| {
        let date = PrimitiveDateTime::parse(date, HTTP_DATE).ok()?.assume_utc();
        Some(info.mtime_ns.div_euclid(1_000_000_000) > date.unix_timestamp())
    };
    let failed = match text(header::IF_MATCH) {
        Some(list) => !names_it(list),
        None => text(header::IF_UNMODIFIED_SINCE).and_then(is_newer) == Some(true),
    };
    if failed {
        return Err(storage::Error::PreconditionFailed.into());
    }
    let not_modified = match text(header::IF_NONE_MATCH) {
        Some(list) => names_it(list),
        None => text(header::IF_MODIFIED_SINCE).and_then(is_newer) == Some(false),
    };
    if not_modified { Err(Error::not_modified()) } else { Ok(()) }
}

pub fn bucket_json(bucket: &BucketInfo, base: &str) -> Value {
    let created = rfc3339(bucket.created_ns);
    let metageneration = bucket.settings.metageneration.to_string();
    let mut resource = json!({
        "kind": "storage#bucket",
        "id": bucket.name,
        "name": bucket.name,
        "selfLink": format!("{base}/storage/v1/b/{}", bucket.name),
        "projectNumber": "0",
        "metageneration": metageneration,
        "location": location(bucket),
        "storageClass": "STANDARD",
        "etag": BASE64_STANDARD.encode(&metageneration),
        "timeCreated": created,
        "updated": created,
    });
    if !bucket.settings.labels.is_empty() {
        resource["labels"] = json!(bucket.settings.labels);
    }
    resource
}

pub fn location(bucket: &BucketInfo) -> &str {
    bucket.settings.location.as_deref().unwrap_or("LOCAL")
}

/// Applies the labels in a bucket resource; `null` removes one, or all of them.
/// Fails if there would be more or longer ones than GCS allows.
pub fn patch_labels(labels: &mut BTreeMap<String, String>, body: &Value) -> Result<()> {
    let changes = match &body["labels"] {
        Value::Null => {
            if body.get("labels").is_some() {
                labels.clear();
            }
            return Ok(());
        }
        Value::Object(changes) => changes,
        _ => return Err(Error::invalid("labels is not an object")),
    };
    for (name, value) in changes {
        match value {
            Value::Null => {
                labels.remove(name);
            }
            Value::String(value)
                if !name.is_empty() && [name, value].iter().all(|t| t.chars().count() <= 63) =>
            {
                labels.insert(name.clone(), value.clone());
            }
            _ => return Err(Error::invalid(format!("the label {name:?} is not valid"))),
        }
    }
    if labels.len() > 64 { Err(Error::invalid("a bucket can have 64 labels")) } else { Ok(()) }
}

/// Which of the requested permissions a user with this access has.
pub fn permissions(query: &str, access: Access, may_delete_bucket: bool) -> Vec<String> {
    let wanted = form_urlencoded::parse(query.as_bytes()).filter(|(name, _)| name == "permissions");
    let is_granted = |permission: &str| match permission {
        "storage.buckets.get" | "storage.buckets.list" | "storage.objects.get" | "storage.objects.list" => {
            access >= Access::Read
        }
        "storage.buckets.update"
        | "storage.objects.create"
        | "storage.objects.delete"
        | "storage.objects.update" => access >= Access::Write,
        "storage.buckets.delete" => may_delete_bucket,
        _ => false,
    };
    wanted.map(|(_, permission)| permission.into_owned()).filter(|p| is_granted(p)).collect()
}

pub fn object_json(bucket: &str, info: &ObjectInfo, base: &str) -> Value {
    let name = utf8_percent_encode(&info.key, NON_ALPHANUMERIC);
    let generation = generation(info);
    let time = rfc3339(info.mtime_ns);
    let mut object = json!({
        "kind": "storage#object",
        "id": format!("{bucket}/{}/{generation}", info.key),
        "selfLink": format!("{base}/storage/v1/b/{bucket}/o/{name}"),
        "mediaLink": format!("{base}/download/storage/v1/b/{bucket}/o/{name}?alt=media"),
        "name": info.key,
        "bucket": bucket,
        "generation": generation.to_string(),
        "metageneration": info.metageneration.to_string(),
        "contentType": info.content_type(),
        "storageClass": "STANDARD",
        "size": info.size.to_string(),
        "etag": info.etag,
        "timeCreated": time,
        "updated": time,
    });
    if let Some(md5) = info.md5() {
        object["md5Hash"] = BASE64_STANDARD.encode(md5).into();
    }
    if let Some(crc32c) = info.crc32c {
        object["crc32c"] = BASE64_STANDARD.encode(crc32c.to_be_bytes()).into();
    }
    let attrs = &info.attrs;
    for (name, value) in [
        ("cacheControl", &attrs.cache_control),
        ("contentDisposition", &attrs.content_disposition),
        ("contentEncoding", &attrs.content_encoding),
        ("contentLanguage", &attrs.content_language),
    ] {
        if let Some(value) = value {
            object[name] = value.as_str().into();
        }
    }
    if !attrs.metadata.is_empty() {
        object["metadata"] =
            attrs.metadata.iter().map(|(k, v)| (k.clone(), v.clone().into())).collect::<Map<_, _>>().into();
    }
    object
}

/// Refuses bucket settings that would otherwise be silently missing.
pub fn check_bucket(body: &Value) -> Result<()> {
    fn is_set(value: &Value) -> bool {
        match value {
            Value::Null | Value::Bool(false) => false,
            Value::String(s) => !s.is_empty() && s != "0",
            Value::Number(n) => n.as_f64() != Some(0.0),
            Value::Array(items) => !items.is_empty(),
            Value::Object(fields) => fields.values().any(is_set),
            _ => true,
        }
    }
    for name in [
        "versioning",
        "retentionPolicy",
        "softDeletePolicy",
        "lifecycle",
        "encryption",
        "cors",
        "defaultEventBasedHold",
        "autoclass",
        "hierarchicalNamespace",
        "website",
        "logging",
        "billing",
        "ipFilter",
    ] {
        if is_set(&body[name]) {
            return Err(Error::unsupported(format!("{name} is not supported")));
        }
    }
    Ok(())
}

/// Refuses what would be lost, and values that could not be sent back as HTTP headers.
pub fn check_attrs(body: &Value) -> Result<()> {
    for name in ["temporaryHold", "eventBasedHold", "retention", "customTime", "contexts", "acl"] {
        let is_empty = match &body[name] {
            Value::Null | Value::Bool(false) => true,
            Value::Array(items) => items.is_empty(),
            _ => false,
        };
        if !is_empty {
            return Err(Error::unsupported(format!("{name} is not supported")));
        }
    }
    for name in ["contentType", "cacheControl", "contentDisposition", "contentEncoding", "contentLanguage"] {
        if body[name].as_str().is_some_and(|v| HeaderValue::from_bytes(v.as_bytes()).is_err()) {
            return Err(Error::invalid(format!("{name} has characters that are not allowed in a header")));
        }
    }
    for (name, value) in body["metadata"].as_object().into_iter().flatten() {
        let value = if value.is_null() { Some("") } else { value.as_str() };
        let value = value.ok_or_else(|| Error::invalid(format!("the metadata {name:?} is not a string")))?;
        // Names that are not header names are left out of downloads.
        let is_valid = !name.is_empty() && !name.chars().any(char::is_control);
        if !is_valid || HeaderValue::from_bytes(value.as_bytes()).is_err() {
            return Err(Error::invalid(format!("the metadata {name:?} is empty or has control characters")));
        }
    }
    Ok(())
}

/// Applies the fields that are present; `null` removes a value.
pub fn patch_attrs(attrs: &mut Attrs, body: &Value) {
    for (name, field) in [
        ("contentType", &mut attrs.content_type),
        ("cacheControl", &mut attrs.cache_control),
        ("contentDisposition", &mut attrs.content_disposition),
        ("contentEncoding", &mut attrs.content_encoding),
        ("contentLanguage", &mut attrs.content_language),
    ] {
        if let Some(value) = body.get(name) {
            *field = value.as_str().filter(|v| !v.is_empty()).map(str::to_owned);
        }
    }
    match body.get("metadata") {
        Some(Value::Null) => attrs.metadata.clear(),
        Some(Value::Object(changes)) => {
            for (name, value) in changes {
                match value.as_str() {
                    Some(value) => attrs.metadata.insert(name.clone(), value.to_owned()),
                    None => attrs.metadata.remove(name),
                };
            }
        }
        _ => {}
    }
}

/// Checksums in an object resource and in `x-goog-hash` headers.
pub fn digests<'a>(body: &Value, headers: impl Iterator<Item = &'a str>) -> Result<Digests> {
    let mut digests = Digests::default();
    let from_body = [("md5", body["md5Hash"].as_str()), ("crc32c", body["crc32c"].as_str())];
    let from_body = from_body.into_iter().filter_map(|(name, value)| Some((name, value?)));
    let from_headers = headers.flat_map(|h| h.split(',')).filter_map(|h| h.trim().split_once('='));
    for (name, value) in from_body.chain(from_headers) {
        let bytes =
            BASE64_STANDARD.decode(value).map_err(|_| Error::invalid("a checksum is not valid base64"))?;
        let wrong_size = |_| Error::invalid("a checksum has the wrong length");
        match name {
            "md5" => digests.md5 = Some(bytes.try_into().map_err(wrong_size)?),
            "crc32c" => digests.crc32c = Some(u32::from_be_bytes(bytes.try_into().map_err(wrong_size)?)),
            _ => {}
        }
    }
    Ok(digests)
}

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Preconditions {
    /// The client asks for this version, and only the current one exists.
    generation: Option<i64>,
    pub if_generation: Option<i64>,
    if_not_generation: Option<i64>,
    if_metageneration: Option<i64>,
    if_not_metageneration: Option<i64>,
}

impl Preconditions {
    pub fn parse(params: &HashMap<String, String>) -> Result<Self> {
        Ok(Self {
            generation: number(params, "generation")?,
            if_generation: number(params, "ifGenerationMatch")?,
            if_not_generation: number(params, "ifGenerationNotMatch")?,
            if_metageneration: number(params, "ifMetagenerationMatch")?,
            if_not_metageneration: number(params, "ifMetagenerationNotMatch")?,
        })
    }

    /// The XML API has conditions in headers.
    pub fn parse_xml(params: &HashMap<String, String>, headers: &HeaderMap) -> Result<Self> {
        let mut all = params.clone();
        for (header, name) in [
            ("x-goog-if-generation-match", "ifGenerationMatch"),
            ("x-goog-if-metageneration-match", "ifMetagenerationMatch"),
        ] {
            if let Some(value) = headers.get(header) {
                all.insert(name.to_owned(), String::from_utf8_lossy(value.as_bytes()).into_owned());
            }
        }
        Self::parse(&all)
    }

    /// The conditions of one source of a compose request.
    pub fn parse_component(source: &Value) -> Result<Self> {
        let number = |value: &Value| match value {
            Value::Null => Ok(None),
            Value::String(text) => {
                text.parse().map(Some).map_err(|_| Error::invalid("a generation is not a number"))
            }
            value => value.as_i64().map(Some).ok_or_else(|| Error::invalid("a generation is not a number")),
        };
        Ok(Self {
            generation: number(&source["generation"])?,
            if_generation: number(&source["objectPreconditions"]["ifGenerationMatch"])?,
            ..Self::default()
        })
    }

    /// Conditions on the source of a copy.
    pub fn parse_source(params: &HashMap<String, String>) -> Result<Self> {
        Ok(Self {
            generation: number(params, "sourceGeneration")?,
            if_generation: number(params, "ifSourceGenerationMatch")?,
            if_not_generation: number(params, "ifSourceGenerationNotMatch")?,
            if_metageneration: number(params, "ifSourceMetagenerationMatch")?,
            if_not_metageneration: number(params, "ifSourceMetagenerationNotMatch")?,
        })
    }

    pub fn generation(if_generation: Option<i64>) -> Self {
        Self { if_generation, ..Self::default() }
    }

    /// Whether there is nothing to check besides `if_generation`.
    pub fn is_generation_only(&self) -> bool {
        *self == Self::generation(self.if_generation)
    }

    pub fn check_bucket(&self, bucket: &BucketInfo) -> storage::Result<()> {
        let current = Some(bucket.settings.metageneration);
        if (self.if_metageneration.is_some() && self.if_metageneration != current)
            || self.if_not_metageneration == current
        {
            return Err(storage::Error::PreconditionFailed);
        }
        Ok(())
    }

    pub fn check_bucket_read(&self, bucket: &BucketInfo) -> Result<()> {
        if self.if_not_metageneration == Some(bucket.settings.metageneration) {
            return Err(Error::not_modified());
        }
        Ok(self.check_bucket(bucket)?)
    }

    pub fn check_read(&self, info: &ObjectInfo) -> Result<()> {
        if self.if_not_generation == Some(generation(info))
            || self.if_not_metageneration == Some(info.metageneration)
        {
            return Err(Error::not_modified());
        }
        Ok(self.check(Some(info))?)
    }

    pub fn into_check(self) -> Option<Check> {
        (self != Self::default())
            .then(|| Box::new(move |info: Option<&ObjectInfo>| self.check(info)) as Check)
    }

    fn check(&self, info: Option<&ObjectInfo>) -> storage::Result<()> {
        // Generation 0 stands for "does not exist".
        let current = info.map_or(0, generation);
        let meta = info.map_or(0, |i| i.metageneration);
        // Generation 0 of a request, on the other hand, is whatever there is; gcsfuse deletes like that.
        if self.generation.is_some_and(|g| g != 0 && g != current) {
            return Err(storage::Error::NoSuchKey);
        }
        let holds = self.if_generation.is_none_or(|g| g == current)
            && self.if_not_generation.is_none_or(|g| g != current)
            && self.if_metageneration.is_none_or(|g| g == meta)
            && self.if_not_metageneration.is_none_or(|g| g != meta);
        if holds { Ok(()) } else { Err(storage::Error::PreconditionFailed) }
    }
}

fn number(params: &HashMap<String, String>, name: &str) -> Result<Option<i64>> {
    params
        .get(name)
        .map(|v| v.parse().map_err(|_| Error::invalid(format!("{name} is not a number"))))
        .transpose()
}
