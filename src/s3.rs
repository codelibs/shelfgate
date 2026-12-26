//! S3 front end. `s3s` handles signatures, parsing and XML; this maps its
//! operations to [`Storage`]. No other module depends on `s3s`.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use axum::Router;
use axum::error_handling::HandleError;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use base64::prelude::{BASE64_STANDARD, BASE64_URL_SAFE_NO_PAD};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use s3s::access::{S3Access, S3AccessContext};
use s3s::auth::{S3Auth, SecretKey};
use s3s::checksum::ChecksumHasher;
use s3s::config::{S3Config, StaticConfigProvider};
use s3s::dto::*;
use s3s::host::SingleDomain;
use s3s::path::S3Path;
use s3s::service::S3ServiceBuilder;
use s3s::validation::NameValidation;
use s3s::{
    BodySizeLimitExceeded, HttpError, S3, S3Error, S3ErrorCode, S3Request, S3Response, S3Result,
    TrailingHeaders, s3_error,
};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::ReaderStream;

use crate::config::Access;
use crate::server::{App, health};
use crate::storage::{
    self, Attrs, BucketSettings, Check, ListQuery, ObjectInfo, Storage, UploadKind, blocking, multipart_etag,
};

const MAX_PAGE: i32 = 1000;
const MAX_PARTS: i32 = 10_000;
/// Signed chunks are held in memory until verified. SDKs use far less.
const MAX_SIGNED_CHUNK: usize = 16 * 1024 * 1024;
const META_PREFIX: &str = "x-amz-meta-";
const TAGGING: &str = "x-amz-tagging";
const READ_BUFFER: usize = 256 * 1024;

pub fn router(app: &Arc<App>) -> Result<Router, String> {
    let mut config = S3Config::default();
    config.aws_chunked_stream_max_chunk_size = MAX_SIGNED_CHUNK;

    let mut builder = S3ServiceBuilder::new(Backend { app: app.clone() });
    builder.set_config(Arc::new(StaticConfigProvider::new(Arc::new(config))));
    builder.set_auth(Auth { app: app.clone() });
    builder.set_access(Authorizer { app: app.clone() });
    builder.set_validation(AnyName);
    if let Some(domain) = &app.domain {
        builder.set_host(SingleDomain::new(domain).map_err(|e| format!("SHELFGATE_DOMAIN: {e}"))?);
    }
    let service = HandleError::new(builder.build(), async |e: HttpError| {
        tracing::error!(error = ?e, "could not produce a response");
        StatusCode::INTERNAL_SERVER_ERROR
    });
    Ok(Router::new().fallback_service(service).layer(middleware::from_fn_with_state(app.clone(), intercept)))
}

/// Handles what must not reach `s3s`: HTML form uploads, whose fields and file it
/// holds in memory before it checks who is asking, and `/healthz`, unless the
/// host name says that this is an object in a bucket.
async fn intercept(State(app): State<Arc<App>>, request: Request, next: Next) -> Response {
    let content_type = request.headers().get(header::CONTENT_TYPE).map_or(&b""[..], HeaderValue::as_bytes);
    if *request.method() == Method::POST
        && content_type.to_ascii_lowercase().trim_ascii_start().starts_with(b"multipart/form-data")
    {
        let body = "<Error><Code>NotImplemented</Code>\
            <Message>uploads from HTML forms are not supported</Message></Error>";
        return (StatusCode::NOT_IMPLEMENTED, [(header::CONTENT_TYPE, "application/xml")], body)
            .into_response();
    }
    let host = request.headers().get(header::HOST).and_then(|h| h.to_str().ok()).unwrap_or("");
    let host = host.rsplit_once(':').map_or(host, |(name, _)| name);
    let in_bucket = app.domain.as_ref().is_some_and(|d| {
        let domain = d.rsplit_once(':').map_or(d.as_str(), |(name, _)| name);
        host.strip_suffix(domain).is_some_and(|rest| rest.ends_with('.'))
    });
    if request.uri().path() == "/healthz"
        && matches!(*request.method(), Method::GET | Method::HEAD)
        && !in_bucket
    {
        return health(State(app)).await.into_response();
    }
    next.run(request).await
}

/// Storage decides which names exist, so that directories like `My_Photos` work.
struct AnyName;

impl NameValidation for AnyName {
    fn validate_bucket_name(&self, name: &str) -> bool {
        !name.is_empty()
    }
}

struct Auth {
    app: Arc<App>,
}

#[async_trait::async_trait]
impl S3Auth for Auth {
    async fn get_secret_key(&self, access_key: &str) -> S3Result<SecretKey> {
        self.app
            .users
            .secret_key(access_key)
            .map(SecretKey::from)
            .ok_or_else(|| s3_error!(InvalidAccessKeyId))
    }
}

struct Authorizer {
    app: Arc<App>,
}

impl Authorizer {
    fn require(&self, user: Option<&str>, bucket: Option<&str>, need: Access) -> S3Result<()> {
        if self.app.users.allows(user, bucket, need) { Ok(()) } else { Err(s3_error!(AccessDenied)) }
    }

    fn require_source<T>(&self, request: &S3Request<T>, source: &CopySource) -> S3Result<()> {
        let (bucket, _) = copy_source(source)?;
        let user = request.credentials.as_ref().map(|c| c.access_key.as_str());
        self.require(user, Some(bucket), Access::Read)
    }
}

#[async_trait::async_trait]
impl S3Access for Authorizer {
    async fn check(&self, cx: &mut S3AccessContext<'_>) -> S3Result<()> {
        let user = cx.credentials().map(|c| c.access_key.as_str());
        let operation = cx.s3_op().name();
        reject_query(cx.uri().query(), matches!(operation, "PutObject" | "CreateMultipartUpload"))?;
        // Anything not known to only read needs write access. Unfinished uploads
        // are the business of those who can finish them.
        let need = if matches!(operation, "ListMultipartUploads" | "ListParts") {
            Access::Write
        } else if ["Get", "Head", "List"].iter().any(|verb| operation.starts_with(verb)) {
            Access::Read
        } else {
            Access::Write
        };
        match (operation, cx.s3_path()) {
            // The result is filtered per bucket.
            ("ListBuckets", _) if user.is_some() => Ok(()),
            ("DeleteBucket", S3Path::Bucket { bucket }) => {
                self.require(user, None, need)?;
                self.require(user, Some(bucket), need)
            }
            ("CreateBucket" | "DeleteBucket", _) | (_, S3Path::Root) => self.require(user, None, need),
            (_, S3Path::Bucket { bucket } | S3Path::Object { bucket, .. }) => {
                self.require(user, Some(bucket), need)
            }
        }
    }

    async fn copy_object(&self, request: &mut S3Request<CopyObjectInput>) -> S3Result<()> {
        self.require_source(request, &request.input.copy_source)
    }

    async fn upload_part_copy(&self, request: &mut S3Request<UploadPartCopyInput>) -> S3Result<()> {
        self.require_source(request, &request.input.copy_source)
    }
}

/// For the three requests that create objects; their inputs share field names but no type.
macro_rules! reject_unsupported {
    ($input:expr) => {
        reject(
            "object lock",
            $input.object_lock_mode.is_some()
                || $input.object_lock_legal_hold_status.is_some()
                || $input.object_lock_retain_until_date.is_some(),
        )?;
        reject(
            "server-side encryption",
            $input.server_side_encryption.is_some()
                || $input.sse_customer_algorithm.is_some()
                || $input.ssekms_key_id.is_some(),
        )?;
        reject("redirecting", $input.website_redirect_location.is_some())?;
    };
}

struct Backend {
    app: Arc<App>,
}

impl Backend {
    /// Runs a storage operation on a thread that may block.
    async fn run<T, F>(&self, f: F) -> S3Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Storage) -> storage::Result<T> + Send + 'static,
    {
        let storage = self.app.storage.clone();
        Ok(blocking(move || f(&storage)).await?)
    }
}

impl From<storage::Error> for S3Error {
    fn from(e: storage::Error) -> Self {
        use storage::Error as E;
        let code = match &e {
            E::NoSuchBucket => S3ErrorCode::NoSuchBucket,
            E::BucketExists => S3ErrorCode::BucketAlreadyOwnedByYou,
            E::BucketNotEmpty => S3ErrorCode::BucketNotEmpty,
            E::InvalidBucketName => S3ErrorCode::InvalidBucketName,
            E::NoSuchKey => S3ErrorCode::NoSuchKey,
            E::InvalidKey(_) => S3ErrorCode::InvalidArgument,
            E::MetadataTooLarge => S3ErrorCode::MetadataTooLarge,
            E::KeyConflict => {
                let mut error =
                    S3Error::with_message(S3ErrorCode::Custom("ObjectNameConflict".into()), e.to_string());
                error.set_status_code(StatusCode::CONFLICT);
                return error;
            }
            E::PreconditionFailed => S3ErrorCode::PreconditionFailed,
            E::NoSuchUpload => S3ErrorCode::NoSuchUpload,
            // Clients retry this one.
            E::UploadBusy => S3ErrorCode::ServiceUnavailable,
            E::InvalidPart => S3ErrorCode::InvalidPart,
            E::InvalidPartOrder => S3ErrorCode::InvalidPartOrder,
            E::PartTooSmall => S3ErrorCode::EntityTooSmall,
            E::BadDigest => S3ErrorCode::BadDigest,
            E::Body(source) if source.is::<BodySizeLimitExceeded>() => S3ErrorCode::EntityTooLarge,
            E::Body(_) => S3ErrorCode::IncompleteBody,
            E::BodyTimeout => S3ErrorCode::RequestTimeout,
            E::Io(io) => {
                tracing::error!(error = %io, "storage failure");
                if io.kind() == std::io::ErrorKind::StorageFull {
                    let mut error = S3Error::with_message(
                        S3ErrorCode::Custom("InsufficientStorage".into()),
                        "the disk is full",
                    );
                    error.set_status_code(StatusCode::INSUFFICIENT_STORAGE);
                    return error;
                }
                // Paths and other details stay in the log.
                return s3_error!(InternalError);
            }
        };
        S3Error::with_message(code, e.to_string())
    }
}

#[async_trait::async_trait]
impl S3 for Backend {
    // --- buckets ---

    async fn list_buckets(
        &self,
        req: S3Request<ListBucketsInput>,
    ) -> S3Result<S3Response<ListBucketsOutput>> {
        let user = req.credentials.map(|c| c.access_key);
        let prefix = req.input.prefix.clone().unwrap_or_default();
        let buckets = self.run(Storage::list_buckets).await?;
        let buckets = buckets
            .into_iter()
            .filter(|b| b.name.starts_with(&prefix))
            .filter(|b| self.app.users.allows(user.as_deref(), Some(&b.name), Access::Read))
            .map(|b| Bucket {
                name: Some(b.name),
                creation_date: Some(timestamp(b.created_ns)),
                ..Default::default()
            })
            .collect();
        Ok(S3Response::new(ListBucketsOutput {
            buckets: Some(buckets),
            owner: user.map(|u| Owner { display_name: Some(u.clone()), id: Some(u) }),
            prefix: req.input.prefix,
            ..Default::default()
        }))
    }

    async fn create_bucket(
        &self,
        req: S3Request<CreateBucketInput>,
    ) -> S3Result<S3Response<CreateBucketOutput>> {
        if req.input.object_lock_enabled_for_bucket == Some(true) {
            return Err(s3_error!(NotImplemented, "object lock is not supported"));
        }
        let configuration = req.input.create_bucket_configuration;
        reject("tagging buckets", configuration.and_then(|c| c.tags).is_some_and(|t| !t.is_empty()))?;
        let location = format!("/{}", req.input.bucket);
        self.run(move |s| s.create_bucket(&req.input.bucket, &BucketSettings::default())).await?;
        Ok(S3Response::new(CreateBucketOutput { location: Some(location), ..Default::default() }))
    }

    async fn head_bucket(&self, req: S3Request<HeadBucketInput>) -> S3Result<S3Response<HeadBucketOutput>> {
        self.run(move |s| s.head_bucket(&req.input.bucket)).await?;
        Ok(S3Response::new(HeadBucketOutput::default()))
    }

    async fn delete_bucket(
        &self,
        req: S3Request<DeleteBucketInput>,
    ) -> S3Result<S3Response<DeleteBucketOutput>> {
        self.run(move |s| s.delete_bucket(&req.input.bucket)).await?;
        Ok(S3Response::new(DeleteBucketOutput::default()))
    }

    async fn get_bucket_location(
        &self,
        req: S3Request<GetBucketLocationInput>,
    ) -> S3Result<S3Response<GetBucketLocationOutput>> {
        self.run(move |s| s.head_bucket(&req.input.bucket)).await?;
        Ok(S3Response::new(GetBucketLocationOutput::default()))
    }

    /// An empty answer means that versioning was never enabled.
    async fn get_bucket_versioning(
        &self,
        req: S3Request<GetBucketVersioningInput>,
    ) -> S3Result<S3Response<GetBucketVersioningOutput>> {
        self.run(move |s| s.head_bucket(&req.input.bucket)).await?;
        Ok(S3Response::new(GetBucketVersioningOutput::default()))
    }

    // --- objects ---

    async fn get_object(&self, req: S3Request<GetObjectInput>) -> S3Result<S3Response<GetObjectOutput>> {
        let input = req.input;
        reject_version(input.version_id.as_deref())?;
        reject("server-side encryption", input.sse_customer_algorithm.is_some())?;
        let overrides_headers = input.response_cache_control.is_some()
            || input.response_content_disposition.is_some()
            || input.response_content_encoding.is_some()
            || input.response_content_language.is_some()
            || input.response_content_type.is_some()
            || input.response_expires.is_some();
        if overrides_headers && req.credentials.is_none() {
            // Or a link could turn any public file into a web page on this origin.
            return Err(s3_error!(InvalidRequest, "only signed requests can change response headers"));
        }
        let (bucket, key) = (input.bucket, input.key);
        let (mut info, file) = self.run(move |s| s.open_object(&bucket, &key)).await?;
        let conditions = Conditions {
            if_match: input.if_match,
            if_none_match: input.if_none_match,
            if_modified_since: input.if_modified_since,
            if_unmodified_since: input.if_unmodified_since,
        };
        conditions.check_read(&info)?;
        let range = select_range(&info, input.range, input.part_number)?;
        let (start, end) = range.as_ref().map_or((0, info.size), |r| (r.start, r.end));

        let body = match file {
            Some(file) => {
                let mut file = tokio::fs::File::from_std(file);
                file.seek(std::io::SeekFrom::Start(start)).await.map_err(storage::Error::from)?;
                StreamingBlob::wrap(ReaderStream::with_capacity(file.take(end - start), READ_BUFFER))
            }
            None => StreamingBlob::from_bytes(bytes::Bytes::new()),
        };
        let headers = take_non_ascii(&mut info.attrs);
        let (metadata, missing_meta) = metadata(&mut info.attrs);
        let checksum = full_checksum(&info, input.checksum_mode.as_ref(), range.is_some());
        let is_partial = range.is_some();
        let output = GetObjectOutput {
            accept_ranges: Some("bytes".into()),
            body: Some(body),
            content_length: Some(signed(end - start)),
            content_range: range.map(|_| content_range(start, end, info.size)),
            content_type: Some(info.content_type()),
            checksum_type: checksum.as_ref().map(|_| ChecksumType::from_static(ChecksumType::FULL_OBJECT)),
            checksum_crc32c: checksum,
            e_tag: Some(ETag::Strong(info.etag.clone())),
            last_modified: Some(timestamp(info.mtime_ns)),
            parts_count: input.part_number.and(count(info.parts.len())),
            cache_control: info.attrs.cache_control,
            content_disposition: info.attrs.content_disposition,
            content_encoding: info.attrs.content_encoding,
            content_language: info.attrs.content_language,
            expires: info.attrs.expires,
            missing_meta,
            metadata: Some(metadata),
            tag_count: count(info.attrs.tags.len()),
            ..Default::default()
        };
        let status = if is_partial { StatusCode::PARTIAL_CONTENT } else { StatusCode::OK };
        let mut response = S3Response::with_status(output, status);
        response.headers = headers;
        Ok(response)
    }

    async fn head_object(&self, req: S3Request<HeadObjectInput>) -> S3Result<S3Response<HeadObjectOutput>> {
        let input = req.input;
        reject_version(input.version_id.as_deref())?;
        reject("server-side encryption", input.sse_customer_algorithm.is_some())?;
        let (bucket, key) = (input.bucket, input.key);
        let mut info = self.run(move |s| s.head(&bucket, &key)).await?;
        let conditions = Conditions {
            if_match: input.if_match,
            if_none_match: input.if_none_match,
            if_modified_since: input.if_modified_since,
            if_unmodified_since: input.if_unmodified_since,
        };
        conditions.check_read(&info)?;
        let range = select_range(&info, input.range, input.part_number)?;
        let (start, end) = range.as_ref().map_or((0, info.size), |r| (r.start, r.end));
        let headers = take_non_ascii(&mut info.attrs);
        let (metadata, missing_meta) = metadata(&mut info.attrs);
        let checksum = full_checksum(&info, input.checksum_mode.as_ref(), range.is_some());
        let is_partial = range.is_some();
        let output = HeadObjectOutput {
            accept_ranges: Some("bytes".into()),
            content_length: Some(signed(end - start)),
            content_range: range.map(|_| content_range(start, end, info.size)),
            content_type: Some(info.content_type()),
            checksum_type: checksum.as_ref().map(|_| ChecksumType::from_static(ChecksumType::FULL_OBJECT)),
            checksum_crc32c: checksum,
            e_tag: Some(ETag::Strong(info.etag.clone())),
            last_modified: Some(timestamp(info.mtime_ns)),
            parts_count: input.part_number.and(count(info.parts.len())),
            cache_control: info.attrs.cache_control,
            content_disposition: info.attrs.content_disposition,
            content_encoding: info.attrs.content_encoding,
            content_language: info.attrs.content_language,
            expires: info.attrs.expires,
            missing_meta,
            metadata: Some(metadata),
            tag_count: count(info.attrs.tags.len()),
            ..Default::default()
        };
        let status = if is_partial { StatusCode::PARTIAL_CONTENT } else { StatusCode::OK };
        let mut response = S3Response::with_status(output, status);
        response.headers = headers;
        Ok(response)
    }

    async fn put_object(&self, req: S3Request<PutObjectInput>) -> S3Result<S3Response<PutObjectOutput>> {
        let mut expected =
            Expected::new(&req.headers, req.trailing_headers, req.input.content_md5.as_deref())?;
        let input = req.input;
        reject_unsupported!(input);
        if input.write_offset_bytes.is_some() {
            return Err(s3_error!(NotImplemented, "appending to objects is not supported"));
        }
        let (metadata, tagging) = settings_in_query(&req.uri, input.metadata, input.tagging)?;
        let attrs = Attrs {
            content_type: input.content_type,
            cache_control: input.cache_control,
            content_disposition: input.content_disposition,
            content_encoding: input.content_encoding.and_then(without_aws_chunked),
            content_language: input.content_language,
            expires: input.expires,
            metadata: metadata.into_iter().collect(),
            tags: parse_tags(tagging.as_deref())?,
        };
        let body = input.body.unwrap_or_else(|| StreamingBlob::from_bytes(bytes::Bytes::new()));
        let written = self.app.storage.receive(&input.bucket, body, |chunk| expected.update(chunk)).await?;
        let checksum = expected.verify(&written, input.content_length)?;
        let check = write_check(input.if_match, input.if_none_match);
        let (bucket, key) = (input.bucket, input.key);
        let info = self.run(move |s| s.commit(&bucket, &key, written, attrs, check)).await?;
        Ok(S3Response::new(PutObjectOutput {
            e_tag: Some(ETag::Strong(info.etag)),
            checksum_crc32: checksum.checksum_crc32,
            checksum_crc32c: checksum.checksum_crc32c,
            checksum_crc64nvme: checksum.checksum_crc64nvme,
            checksum_sha1: checksum.checksum_sha1,
            checksum_sha256: checksum.checksum_sha256,
            ..Default::default()
        }))
    }

    async fn delete_object(
        &self,
        req: S3Request<DeleteObjectInput>,
    ) -> S3Result<S3Response<DeleteObjectOutput>> {
        let input = req.input;
        reject_version(input.version_id.as_deref())?;
        let check = delete_check(input.if_match, input.if_match_size, input.if_match_last_modified_time);
        self.run(move |s| s.delete(&input.bucket, &input.key, check)).await?;
        // Deleting what does not exist is a success in S3.
        Ok(S3Response::new(DeleteObjectOutput::default()))
    }

    async fn delete_objects(
        &self,
        req: S3Request<DeleteObjectsInput>,
    ) -> S3Result<S3Response<DeleteObjectsOutput>> {
        let DeleteObjectsInput { bucket, delete, .. } = req.input;
        if delete.objects.len() > 1000 {
            return Err(s3_error!(MalformedXML, "at most 1000 objects can be deleted at once"));
        }
        let quiet = delete.quiet == Some(true);
        let (deleted, errors) = self
            .run(move |s| {
                s.head_bucket(&bucket)?;
                let (mut deleted, mut errors) = (Vec::new(), Vec::new());
                for object in delete.objects {
                    let key = Some(object.key.clone());
                    let result = reject_version(object.version_id.as_deref()).and_then(|()| {
                        let etag = object.e_tag.map(ETagCondition::ETag);
                        let check = delete_check(etag, object.size, object.last_modified_time);
                        Ok(s.delete(&bucket, &object.key, check)?)
                    });
                    match result {
                        Ok(_) if quiet => {}
                        Ok(_) => deleted.push(DeletedObject { key, ..Default::default() }),
                        Err(e) => errors.push(Error {
                            code: Some(e.code().as_str().to_owned()),
                            message: e.message().map(str::to_owned),
                            key,
                            ..Default::default()
                        }),
                    }
                }
                Ok((deleted, errors))
            })
            .await?;
        Ok(S3Response::new(DeleteObjectsOutput {
            deleted: Some(deleted),
            errors: (!errors.is_empty()).then_some(errors),
            ..Default::default()
        }))
    }

    async fn copy_object(&self, req: S3Request<CopyObjectInput>) -> S3Result<S3Response<CopyObjectOutput>> {
        let input = req.input;
        reject_unsupported!(input);
        let (source_bucket, source_key) = copy_source(&input.copy_source)?;
        let (source_bucket, source_key) = (source_bucket.to_owned(), source_key.to_owned());
        let replace =
            input.metadata_directive.as_ref().is_some_and(|d| d.as_str() == MetadataDirective::REPLACE);
        if !replace && source_bucket == input.bucket && source_key == input.key {
            return Err(s3_error!(
                InvalidRequest,
                "copying an object to itself requires the metadata directive REPLACE"
            ));
        }
        let replacement = replace.then(|| Attrs {
            content_type: input.content_type,
            cache_control: input.cache_control,
            content_disposition: input.content_disposition,
            content_encoding: input.content_encoding,
            content_language: input.content_language,
            expires: input.expires,
            metadata: input.metadata.unwrap_or_default().into_iter().collect(),
            tags: BTreeMap::new(),
        });
        let replace_tags =
            input.tagging_directive.as_ref().is_some_and(|d| d.as_str() == TaggingDirective::REPLACE);
        if !replace_tags && input.tagging.is_some() {
            return Err(s3_error!(InvalidRequest, "tags require the tagging directive REPLACE"));
        }
        let new_tags = if replace_tags { Some(parse_tags(input.tagging.as_deref())?) } else { None };
        let conditions = Conditions {
            if_match: input.copy_source_if_match,
            if_none_match: input.copy_source_if_none_match,
            if_modified_since: input.copy_source_if_modified_since,
            if_unmodified_since: input.copy_source_if_unmodified_since,
        };
        let check = write_check(input.if_match, input.if_none_match);
        let info = self
            .run(move |s| {
                let opened = s.open_object(&source_bucket, &source_key)?;
                let source = &opened.0;
                conditions.check_copy(source)?;
                let written = s.stage_copies(std::slice::from_ref(&opened), &input.bucket)?;
                let tags = new_tags.unwrap_or_else(|| source.attrs.tags.clone());
                let attrs = Attrs { tags, ..replacement.unwrap_or(source.attrs.clone()) };
                s.commit(&input.bucket, &input.key, written, attrs, check)
            })
            .await?;
        Ok(S3Response::new(CopyObjectOutput {
            copy_object_result: Some(CopyObjectResult {
                e_tag: Some(ETag::Strong(info.etag)),
                last_modified: Some(timestamp(info.mtime_ns)),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn get_object_tagging(
        &self,
        req: S3Request<GetObjectTaggingInput>,
    ) -> S3Result<S3Response<GetObjectTaggingOutput>> {
        reject_version(req.input.version_id.as_deref())?;
        let info = self.run(move |s| s.head(&req.input.bucket, &req.input.key)).await?;
        let tags = info.attrs.tags.into_iter();
        let tag_set = tags.map(|(key, value)| Tag { key: Some(key), value: Some(value) }).collect();
        Ok(S3Response::new(GetObjectTaggingOutput { tag_set, version_id: None }))
    }

    async fn put_object_tagging(
        &self,
        req: S3Request<PutObjectTaggingInput>,
    ) -> S3Result<S3Response<PutObjectTaggingOutput>> {
        let input = req.input;
        reject_version(input.version_id.as_deref())?;
        let tags = input.tagging.tag_set.into_iter();
        let tags = check_tags(tags.map(|t| (t.key.unwrap_or_default(), t.value.unwrap_or_default())))?;
        self.run(move |s| s.update_attrs(&input.bucket, &input.key, None, |a| a.tags = tags)).await?;
        Ok(S3Response::new(PutObjectTaggingOutput::default()))
    }

    async fn delete_object_tagging(
        &self,
        req: S3Request<DeleteObjectTaggingInput>,
    ) -> S3Result<S3Response<DeleteObjectTaggingOutput>> {
        let input = req.input;
        reject_version(input.version_id.as_deref())?;
        self.run(move |s| s.update_attrs(&input.bucket, &input.key, None, |a| a.tags.clear())).await?;
        Ok(S3Response::new(DeleteObjectTaggingOutput::default()))
    }

    // --- listing ---

    async fn list_objects(
        &self,
        req: S3Request<ListObjectsInput>,
    ) -> S3Result<S3Response<ListObjectsOutput>> {
        let input = req.input;
        let max = page_size(input.max_keys, MAX_PAGE)?;
        let query = ListQuery {
            prefix: input.prefix.clone().unwrap_or_default(),
            delimiter: input.delimiter.clone(),
            after: input.marker.clone(),
            max: usize::try_from(max).unwrap_or_default(),
            ..ListQuery::default()
        };
        let encode = encoder(input.encoding_type.as_ref());
        let bucket = input.bucket.clone();
        let listing = self.run(move |s| s.list(&bucket, &query)).await?;
        Ok(S3Response::new(ListObjectsOutput {
            name: Some(input.bucket),
            max_keys: Some(max),
            is_truncated: Some(listing.next.is_some()),
            next_marker: listing.next.map(encode),
            contents: Some(listing.objects.into_iter().map(|o| object(o, encode)).collect()),
            common_prefixes: Some(common_prefixes(listing.prefixes, encode)),
            prefix: Some(encode(input.prefix.unwrap_or_default())),
            marker: Some(encode(input.marker.unwrap_or_default())),
            delimiter: input.delimiter.map(encode),
            encoding_type: input.encoding_type,
            ..Default::default()
        }))
    }

    async fn list_objects_v2(
        &self,
        req: S3Request<ListObjectsV2Input>,
    ) -> S3Result<S3Response<ListObjectsV2Output>> {
        let input = req.input;
        let max = page_size(input.max_keys, MAX_PAGE)?;
        let after = match &input.continuation_token {
            Some(token) => Some(
                decode_token(token).ok_or_else(|| s3_error!(InvalidArgument, "bad continuation token"))?,
            ),
            None => input.start_after.clone(),
        };
        let query = ListQuery {
            prefix: input.prefix.clone().unwrap_or_default(),
            delimiter: input.delimiter.clone(),
            after,
            max: usize::try_from(max).unwrap_or_default(),
            ..ListQuery::default()
        };
        let encode = encoder(input.encoding_type.as_ref());
        let bucket = input.bucket.clone();
        let listing = self.run(move |s| s.list(&bucket, &query)).await?;
        let count = listing.objects.len() + listing.prefixes.len();
        Ok(S3Response::new(ListObjectsV2Output {
            name: Some(input.bucket),
            max_keys: Some(max),
            key_count: i32::try_from(count).ok(),
            is_truncated: Some(listing.next.is_some()),
            next_continuation_token: listing.next.map(|n| BASE64_URL_SAFE_NO_PAD.encode(n)),
            continuation_token: input.continuation_token,
            contents: Some(listing.objects.into_iter().map(|o| object(o, encode)).collect()),
            common_prefixes: Some(common_prefixes(listing.prefixes, encode)),
            prefix: Some(encode(input.prefix.unwrap_or_default())),
            start_after: input.start_after.map(encode),
            delimiter: input.delimiter.map(encode),
            encoding_type: input.encoding_type,
            ..Default::default()
        }))
    }

    // --- multipart ---

    async fn create_multipart_upload(
        &self,
        req: S3Request<CreateMultipartUploadInput>,
    ) -> S3Result<S3Response<CreateMultipartUploadOutput>> {
        let input = req.input;
        reject_unsupported!(input);
        let (metadata, tagging) = settings_in_query(&req.uri, input.metadata, input.tagging)?;
        let attrs = Attrs {
            content_type: input.content_type,
            cache_control: input.cache_control,
            content_disposition: input.content_disposition,
            content_encoding: input.content_encoding.and_then(without_aws_chunked),
            content_language: input.content_language,
            expires: input.expires,
            metadata: metadata.into_iter().collect(),
            tags: parse_tags(tagging.as_deref())?,
        };
        let (bucket, key) = (input.bucket, input.key);
        let upload = self
            .run(move |s| {
                s.create_upload(
                    UploadKind::Multipart,
                    &bucket,
                    &key,
                    attrs,
                    None,
                    storage::Digests::default(),
                )
            })
            .await?;
        Ok(S3Response::new(CreateMultipartUploadOutput {
            bucket: Some(upload.bucket),
            key: Some(upload.key),
            upload_id: Some(upload.id),
            ..Default::default()
        }))
    }

    async fn upload_part(&self, req: S3Request<UploadPartInput>) -> S3Result<S3Response<UploadPartOutput>> {
        let mut expected =
            Expected::new(&req.headers, req.trailing_headers, req.input.content_md5.as_deref())?;
        let input = req.input;
        reject("server-side encryption", input.sse_customer_algorithm.is_some())?;
        let number = part_number(input.part_number)?;
        let (id, bucket, key) = (input.upload_id.clone(), input.bucket, input.key);
        self.run(move |s| s.multipart(&id, &bucket, &key)).await?;
        let id = input.upload_id;
        let body = input.body.unwrap_or_else(|| StreamingBlob::from_bytes(bytes::Bytes::new()));
        let written = self.app.storage.receive_part(&id, body, |chunk| expected.update(chunk)).await?;
        let checksum = expected.verify(&written, input.content_length)?;
        let part = self.run(move |s| s.commit_part(&id, number, written)).await?;
        Ok(S3Response::new(UploadPartOutput {
            e_tag: Some(ETag::Strong(part.etag)),
            checksum_crc32: checksum.checksum_crc32,
            checksum_crc32c: checksum.checksum_crc32c,
            checksum_crc64nvme: checksum.checksum_crc64nvme,
            checksum_sha1: checksum.checksum_sha1,
            checksum_sha256: checksum.checksum_sha256,
            ..Default::default()
        }))
    }

    async fn upload_part_copy(
        &self,
        req: S3Request<UploadPartCopyInput>,
    ) -> S3Result<S3Response<UploadPartCopyOutput>> {
        let input = req.input;
        reject("server-side encryption", input.sse_customer_algorithm.is_some())?;
        let number = part_number(input.part_number)?;
        let (source_bucket, source_key) = copy_source(&input.copy_source)?;
        let (source_bucket, source_key) = (source_bucket.to_owned(), source_key.to_owned());
        let range = input
            .copy_source_range
            .as_deref()
            .map(Range::parse)
            .transpose()
            .map_err(|_| s3_error!(InvalidArgument, "bad copy source range"))?;
        let conditions = Conditions {
            if_match: input.copy_source_if_match,
            if_none_match: input.copy_source_if_none_match,
            if_modified_since: input.copy_source_if_modified_since,
            if_unmodified_since: input.copy_source_if_unmodified_since,
        };
        let storage = self.app.storage.clone();
        let part = tokio::task::spawn_blocking(move || -> S3Result<_> {
            storage.multipart(&input.upload_id, &input.bucket, &input.key)?;
            let (source, file) = storage.open_object(&source_bucket, &source_key)?;
            conditions.check_copy(&source)?;
            let range =
                range.map(|r| r.check(source.size)).transpose().map_err(|_| s3_error!(InvalidRange))?;
            let written = storage.stage_part_copy(&input.upload_id, file, range.unwrap_or(0..source.size))?;
            Ok(storage.commit_part(&input.upload_id, number, written)?)
        })
        .await
        .map_err(S3Error::internal_error)??;
        Ok(S3Response::new(UploadPartCopyOutput {
            copy_part_result: Some(CopyPartResult {
                e_tag: Some(ETag::Strong(part.etag)),
                last_modified: Some(timestamp(part.mtime_ns)),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn complete_multipart_upload(
        &self,
        req: S3Request<CompleteMultipartUploadInput>,
    ) -> S3Result<S3Response<CompleteMultipartUploadOutput>> {
        // A checksum with a part count is one of the parts' checksums, which were
        // verified when they arrived.
        let of_content = |value: &HeaderValue| !value.as_bytes().contains(&b'-');
        let checksums: HeaderMap =
            req.headers.iter().filter(|h| of_content(h.1)).map(|(n, v)| (n.clone(), v.clone())).collect();
        let mut expected = Expected::new(&checksums, None, None)?;
        let input = req.input;
        let size = input.mpu_object_size;
        let mut parts = Vec::new();
        for part in input.multipart_upload.and_then(|u| u.parts).unwrap_or_default() {
            let number = part.part_number.ok_or_else(|| s3_error!(MalformedXML, "a part has no number"))?;
            let etag = part.e_tag.ok_or_else(|| s3_error!(MalformedXML, "a part has no ETag"))?;
            parts.push((part_number(number)?, etag.value().to_owned()));
        }
        let check = write_check(input.if_match, input.if_none_match);
        let output = CompleteMultipartUploadOutput {
            bucket: Some(input.bucket.clone()),
            key: Some(input.key.clone()),
            location: Some(format!("/{}/{}", input.bucket, input.key)),
            ..Default::default()
        };
        let (bucket, key, id) = (input.bucket, input.key, input.upload_id);
        let started = self
            .run(move |s| {
                let begin = s.multipart(&id, &bucket, &key).and_then(|_| {
                    if let Some(check) = &check {
                        // Checked again when the object is replaced; this one avoids the work.
                        check(optional(s.head(&bucket, &key))?.as_ref())?;
                    }
                    s.begin_complete(&id, &parts)
                });
                match begin {
                    Ok(completion) => Ok(Started::Joining(Box::new(completion), check)),
                    // A client that lost the reply asks again. The ETag shows that the work is done.
                    Err(storage::Error::NoSuchUpload) => {
                        if s.is_completing(&id)? {
                            return Err(storage::Error::UploadBusy);
                        }
                        let etags: Vec<_> = parts.iter().map(|p| p.1.as_str()).collect();
                        match optional(s.head(&bucket, &key))? {
                            Some(o) if multipart_etag(&etags).as_ref() == Some(&o.etag) => {
                                Ok(Started::Done(o.etag))
                            }
                            _ => Err(storage::Error::NoSuchUpload),
                        }
                    }
                    Err(e) => Err(e),
                }
            })
            .await?;
        let (completion, check) = match started {
            Started::Done(etag) => {
                return Ok(S3Response::new(CompleteMultipartUploadOutput {
                    e_tag: Some(ETag::Strong(etag)),
                    ..output
                }));
            }
            Started::Joining(completion, check) => (completion, check),
        };
        // Joining many gigabytes takes longer than clients wait for a reply, so
        // `s3s` keeps the connection alive until this future is done.
        let storage = self.app.storage.clone();
        let future = async move {
            let info = tokio::task::spawn_blocking(move || -> S3Result<_> {
                let joined = storage.join_parts(&completion, |chunk| expected.update(chunk))?;
                expected.verify(&joined, size)?;
                Ok(storage.finish_complete(*completion, joined, check)?)
            })
            .await
            .map_err(S3Error::internal_error)??;
            Ok(CompleteMultipartUploadOutput { e_tag: Some(ETag::Strong(info.etag)), ..output })
        };
        Ok(S3Response::new(CompleteMultipartUploadOutput {
            future: Some(Box::pin(future)),
            ..Default::default()
        }))
    }

    async fn abort_multipart_upload(
        &self,
        req: S3Request<AbortMultipartUploadInput>,
    ) -> S3Result<S3Response<AbortMultipartUploadOutput>> {
        let input = req.input;
        self.run(move |s| {
            s.multipart(&input.upload_id, &input.bucket, &input.key)?;
            s.abort_upload(&input.upload_id)
        })
        .await?;
        Ok(S3Response::new(AbortMultipartUploadOutput::default()))
    }

    async fn list_parts(&self, req: S3Request<ListPartsInput>) -> S3Result<S3Response<ListPartsOutput>> {
        let input = req.input;
        let max = page_size(input.max_parts, MAX_PAGE)?;
        let marker = input.part_number_marker.unwrap_or(0);
        let (id, bucket, key) = (input.upload_id.clone(), input.bucket.clone(), input.key.clone());
        let parts = self
            .run(move |s| {
                s.multipart(&id, &bucket, &key)?;
                s.list_parts(&id)
            })
            .await?;
        let mut parts: Vec<Part> = parts
            .into_iter()
            .filter(|p| i64::from(p.number) > i64::from(marker))
            .map(|p| Part {
                part_number: i32::try_from(p.number).ok(),
                e_tag: Some(ETag::Strong(p.etag)),
                size: Some(signed(p.size)),
                last_modified: Some(timestamp(p.mtime_ns)),
                ..Default::default()
            })
            .collect();
        let limit = usize::try_from(max).unwrap_or_default();
        let is_truncated = parts.len() > limit;
        parts.truncate(limit);
        Ok(S3Response::new(ListPartsOutput {
            bucket: Some(input.bucket),
            key: Some(input.key),
            upload_id: Some(input.upload_id),
            max_parts: Some(max),
            part_number_marker: Some(marker),
            is_truncated: Some(is_truncated),
            next_part_number_marker: parts.last().and_then(|p| p.part_number),
            parts: Some(parts),
            ..Default::default()
        }))
    }

    async fn list_multipart_uploads(
        &self,
        req: S3Request<ListMultipartUploadsInput>,
    ) -> S3Result<S3Response<ListMultipartUploadsOutput>> {
        let input = req.input;
        let encode = encoder(input.encoding_type.as_ref());
        let prefix = input.prefix.unwrap_or_default();
        let bucket = input.bucket.clone();
        let uploads = self.run(move |s| s.list_multipart(&bucket)).await?;
        // There are few unfinished uploads, so they all fit on one page.
        let uploads = uploads
            .into_iter()
            .filter(|u| u.key.starts_with(&prefix))
            .map(|u| MultipartUpload {
                key: Some(encode(u.key)),
                upload_id: Some(u.id),
                initiated: Some(timestamp(u.started_ns)),
                ..Default::default()
            })
            .collect();
        Ok(S3Response::new(ListMultipartUploadsOutput {
            bucket: Some(input.bucket),
            prefix: Some(encode(prefix)),
            is_truncated: Some(false),
            uploads: Some(uploads),
            encoding_type: input.encoding_type,
            ..Default::default()
        }))
    }
}

enum Started {
    Joining(Box<storage::Completion>, Option<Check>),
    Done(String),
}

// --- conditions ---

struct Conditions {
    if_match: Option<ETagCondition>,
    if_none_match: Option<ETagCondition>,
    if_modified_since: Option<Timestamp>,
    if_unmodified_since: Option<Timestamp>,
}

impl Conditions {
    /// Precedence follows RFC 9110, section 13.2.2.
    fn check_read(&self, info: &ObjectInfo) -> S3Result<()> {
        // HTTP dates have whole seconds.
        let modified = timestamp(info.mtime_ns.div_euclid(1_000_000_000) * 1_000_000_000);
        let failed = match (&self.if_match, &self.if_unmodified_since) {
            (Some(condition), _) => !matches_etag(condition, info),
            (None, Some(time)) => modified > *time,
            (None, None) => false,
        };
        if failed {
            return Err(s3_error!(PreconditionFailed));
        }
        let unchanged = match (&self.if_none_match, &self.if_modified_since) {
            (Some(condition), _) => matches_etag(condition, info),
            (None, Some(time)) => modified <= *time,
            (None, None) => false,
        };
        if unchanged {
            let mut error = s3_error!(NotModified);
            if let Ok(etag) = HeaderValue::from_str(&format!("\"{}\"", info.etag)) {
                error.set_headers(HeaderMap::from_iter([(header::ETAG, etag)]));
            }
            return Err(error);
        }
        Ok(())
    }

    fn check_copy(&self, info: &ObjectInfo) -> storage::Result<()> {
        self.check_read(info).map_err(|_| storage::Error::PreconditionFailed)
    }
}

fn matches_etag(condition: &ETagCondition, info: &ObjectInfo) -> bool {
    condition.as_etag().is_none_or(|e| e.value() == info.etag)
}

fn write_check(if_match: Option<ETagCondition>, if_none_match: Option<ETagCondition>) -> Option<Check> {
    if if_match.is_none() && if_none_match.is_none() {
        return None;
    }
    Some(Box::new(move |current| {
        if if_match.is_some() && current.is_none() {
            return Err(storage::Error::NoSuchKey);
        }
        let allowed = current.is_none_or(|info| {
            if_match.as_ref().is_none_or(|c| matches_etag(c, info))
                && if_none_match.as_ref().is_none_or(|c| !matches_etag(c, info))
        });
        if allowed { Ok(()) } else { Err(storage::Error::PreconditionFailed) }
    }))
}

fn delete_check(
    if_match: Option<ETagCondition>,
    size: Option<i64>,
    modified: Option<Timestamp>,
) -> Option<Check> {
    if size.is_none() && modified.is_none() {
        return write_check(if_match, None);
    }
    let etag_check = write_check(if_match, None);
    // Listings and headers show the time with different precision.
    let modified = modified.map(|t| time::OffsetDateTime::from(t).unix_timestamp());
    Some(Box::new(move |current| {
        if let Some(check) = &etag_check {
            check(current)?;
        }
        let holds = current.is_none_or(|info| {
            size.is_none_or(|s| s == signed(info.size))
                && modified.is_none_or(|t| t == info.mtime_ns.div_euclid(1_000_000_000))
        });
        if holds { Ok(()) } else { Err(storage::Error::PreconditionFailed) }
    }))
}

fn optional(result: storage::Result<ObjectInfo>) -> storage::Result<Option<ObjectInfo>> {
    match result {
        Ok(info) => Ok(Some(info)),
        Err(storage::Error::NoSuchKey) => Ok(None),
        Err(e) => Err(e),
    }
}

// --- checksums ---

const CHECKSUM_PREFIX: &str = "x-amz-checksum-";
const CHECKSUMS: [&str; 5] = ["crc32", "crc32c", "crc64nvme", "sha1", "sha256"];

/// Checksums a client sent with an upload, in headers or in trailers after the body.
struct Expected {
    hasher: ChecksumHasher,
    headers: HeaderMap,
    trailers: Option<TrailingHeaders>,
    announced: Vec<&'static str>,
    digests: storage::Digests,
}

impl Expected {
    fn new(headers: &HeaderMap, trailers: Option<TrailingHeaders>, md5: Option<&str>) -> S3Result<Self> {
        let trailer_names =
            headers.get("x-amz-trailer").and_then(|v| v.to_str().ok()).unwrap_or("").to_lowercase();
        let mut hasher = ChecksumHasher::default();
        let mut announced = Vec::new();
        for name in CHECKSUMS {
            let header = format!("{CHECKSUM_PREFIX}{name}");
            if !headers.contains_key(&header) && !trailer_names.split(',').any(|t| t.trim() == header) {
                continue;
            }
            announced.push(name);
            match name {
                "crc32" => hasher.crc32 = Some(Default::default()),
                "crc32c" => hasher.crc32c = Some(Default::default()),
                "crc64nvme" => hasher.crc64nvme = Some(Default::default()),
                "sha1" => hasher.sha1 = Some(Default::default()),
                _ => hasher.sha256 = Some(Default::default()),
            }
        }
        let md5 = match md5 {
            Some(text) => {
                let bytes = BASE64_STANDARD.decode(text).ok().and_then(|b| b.try_into().ok());
                Some(bytes.ok_or_else(|| s3_error!(InvalidDigest))?)
            }
            None => None,
        };
        let headers = headers
            .iter()
            .filter(|(name, _)| name.as_str().starts_with(CHECKSUM_PREFIX))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        Ok(Self { hasher, headers, trailers, announced, digests: storage::Digests { md5, crc32c: None } })
    }

    fn update(&mut self, chunk: &[u8]) {
        self.hasher.update(chunk);
    }

    /// Compares everything the client announced with what arrived.
    fn verify(self, written: &storage::Written, length: Option<i64>) -> S3Result<Checksum> {
        if length.is_some_and(|l| l != signed(written.size)) {
            return Err(s3_error!(IncompleteBody));
        }
        self.digests.verify(written)?;
        let computed = self.hasher.finalize();
        let trailers = self.trailers.and_then(|t| t.take()).unwrap_or_default();
        for name in self.announced {
            let header = format!("{CHECKSUM_PREFIX}{name}");
            let sent = self.headers.get(&header).or_else(|| trailers.get(&header));
            let actual = match name {
                "crc32" => &computed.checksum_crc32,
                "crc32c" => &computed.checksum_crc32c,
                "crc64nvme" => &computed.checksum_crc64nvme,
                "sha1" => &computed.checksum_sha1,
                _ => &computed.checksum_sha256,
            };
            if sent.map(HeaderValue::as_bytes) != actual.as_ref().map(String::as_bytes) {
                return Err(s3_error!(BadDigest, "the data does not match its {name} checksum"));
            }
        }
        Ok(computed)
    }
}

fn full_checksum(info: &ObjectInfo, mode: Option<&ChecksumMode>, is_partial: bool) -> Option<String> {
    mode.filter(|m| m.as_str() == ChecksumMode::ENABLED && !is_partial)?;
    info.crc32c.map(|c| BASE64_STANDARD.encode(c.to_be_bytes()))
}

// --- small conversions ---

fn reject(feature: &str, is_used: bool) -> S3Result<()> {
    if is_used { Err(s3_error!(NotImplemented, "{feature} is not supported")) } else { Ok(()) }
}

/// Presigned URLs can carry headers in the query, where `s3s` does not read them.
/// Only [`settings_in_query`] does, for the requests that create objects.
fn reject_query(query: Option<&str>, creates: bool) -> S3Result<()> {
    let prefixes = [
        "x-amz-server-side-encryption",
        "x-amz-object-lock-",
        "x-amz-website-redirect-location",
        "x-amz-copy-source",
    ];
    for (name, _) in form_urlencoded::parse(query.unwrap_or("").as_bytes()) {
        let name = name.to_ascii_lowercase();
        let is_setting = name.starts_with(TAGGING) || name.starts_with(META_PREFIX);
        reject(
            &format!("{name} in the URL"),
            is_setting && !creates || prefixes.iter().any(|prefix| name.starts_with(prefix)),
        )?;
    }
    Ok(())
}

/// Adds the metadata and tags that the JavaScript SDK moves into presigned URLs.
fn settings_in_query(
    uri: &Uri,
    metadata: Option<Metadata>,
    mut tagging: Option<String>,
) -> S3Result<(Metadata, Option<String>)> {
    let mut metadata = metadata.unwrap_or_default();
    for (name, value) in form_urlencoded::parse(uri.query().unwrap_or("").as_bytes()) {
        let name = name.to_ascii_lowercase();
        if name == TAGGING {
            tagging = Some(value.into_owned());
        } else if let Some(name) = name.strip_prefix(META_PREFIX) {
            if HeaderName::try_from(name).is_err() || value.chars().any(char::is_control) {
                return Err(s3_error!(InvalidArgument, "{name:?} in the URL is not valid metadata"));
            }
            metadata.insert(name.to_owned(), value.into_owned());
        }
    }
    Ok((metadata, tagging))
}

/// Tags in a header have the form of a query string.
fn parse_tags(header: Option<&str>) -> S3Result<BTreeMap<String, String>> {
    let pairs = form_urlencoded::parse(header.unwrap_or("").as_bytes());
    check_tags(pairs.map(|(key, value)| (key.into_owned(), value.into_owned())))
}

/// The limits of S3, except that any printable character is allowed.
fn check_tags(tags: impl Iterator<Item = (String, String)>) -> S3Result<BTreeMap<String, String>> {
    let mut checked = BTreeMap::new();
    for (key, value) in tags {
        if key.is_empty() || key.chars().count() > 128 || value.chars().count() > 256 {
            return Err(s3_error!(InvalidTag, "a tag has 1 to 128 characters, and its value at most 256"));
        }
        if key.chars().chain(value.chars()).any(char::is_control) {
            return Err(s3_error!(InvalidTag, "tags cannot contain control characters"));
        }
        if checked.insert(key, value).is_some() {
            return Err(s3_error!(InvalidTag, "a tag is given twice"));
        }
    }
    if checked.len() > 10 {
        return Err(s3_error!(InvalidTag, "an object can have at most 10 tags"));
    }
    Ok(checked)
}

/// Takes the metadata that fits into headers, and counts the rest, which only GCS can set.
fn metadata(attrs: &mut Attrs) -> (HashMap<String, String>, Option<i32>) {
    let (sent, missing): (HashMap<_, _>, HashMap<_, _>) = std::mem::take(&mut attrs.metadata)
        .into_iter()
        .partition(|(name, _)| HeaderName::try_from(name).is_ok());
    (sent, count(missing.len()))
}

/// `null` is the version of every object in a bucket without versioning.
fn reject_version(version: Option<&str>) -> S3Result<()> {
    match version {
        None | Some("null" | "") => Ok(()),
        Some(_) => Err(s3_error!(NoSuchVersion)),
    }
}

fn copy_source(source: &CopySource) -> S3Result<(&str, &str)> {
    match source {
        CopySource::Bucket { bucket, key, version_id } => {
            reject_version(version_id.as_deref())?;
            Ok((bucket, key))
        }
        _ => Err(s3_error!(NotImplemented, "access points are not supported")),
    }
}

/// `aws-chunked` describes the transfer, not the object.
fn without_aws_chunked(encoding: String) -> Option<String> {
    let kept: Vec<_> =
        encoding.split(',').map(str::trim).filter(|e| !e.is_empty() && *e != "aws-chunked").collect();
    (!kept.is_empty()).then(|| kept.join(","))
}

/// `s3s` fails on values that are not ASCII, such as file names set through GCS.
/// They are valid in HTTP, so they go around it.
fn take_non_ascii(attrs: &mut Attrs) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for (name, value) in [
        (header::CONTENT_TYPE, &mut attrs.content_type),
        (header::CACHE_CONTROL, &mut attrs.cache_control),
        (header::CONTENT_DISPOSITION, &mut attrs.content_disposition),
        (header::CONTENT_ENCODING, &mut attrs.content_encoding),
        (header::CONTENT_LANGUAGE, &mut attrs.content_language),
    ] {
        if let Some(text) = value.take_if(|v| !v.is_ascii())
            && let Ok(text) = HeaderValue::from_bytes(text.as_bytes())
        {
            headers.insert(name, text);
        }
    }
    headers
}

fn select_range(
    info: &ObjectInfo,
    range: Option<Range>,
    part: Option<i32>,
) -> S3Result<Option<storage::Range>> {
    match (range, part) {
        (Some(_), Some(_)) => Err(s3_error!(InvalidRequest, "a range and a part number cannot be combined")),
        (Some(range), None) => range.check(info.size).map(Some).map_err(|_| s3_error!(InvalidRange)),
        (None, Some(number)) => usize::try_from(number)
            .ok()
            .and_then(|n| info.part_range(n))
            // An empty range cannot be expressed in a Content-Range header.
            .map(|r| Some(r).filter(|r| !r.is_empty()))
            .ok_or_else(|| s3_error!(InvalidRange, "the object has no such part")),
        (None, None) => Ok(None),
    }
}

fn content_range(start: u64, end: u64, size: u64) -> String {
    format!("bytes {start}-{}/{size}", end - 1)
}

/// For headers that are left out when there is nothing to count.
fn count(n: usize) -> Option<i32> {
    i32::try_from(n).ok().filter(|n| *n > 0)
}

fn part_number(number: i32) -> S3Result<u32> {
    match u32::try_from(number) {
        Ok(n) if (1..=MAX_PARTS).contains(&number) => Ok(n),
        _ => Err(s3_error!(InvalidArgument, "part numbers go from 1 to {MAX_PARTS}")),
    }
}

fn page_size(requested: Option<i32>, max: i32) -> S3Result<i32> {
    match requested {
        Some(n) if n < 0 => Err(s3_error!(InvalidArgument, "the page size cannot be negative")),
        Some(n) => Ok(n.min(max)),
        None => Ok(max),
    }
}

fn decode_token(token: &str) -> Option<String> {
    String::from_utf8(BASE64_URL_SAFE_NO_PAD.decode(token).ok()?).ok()
}

/// Clients ask for URL encoding because XML cannot hold every character a key may have.
fn encoder(encoding: Option<&EncodingType>) -> fn(String) -> String {
    const ESCAPED: &AsciiSet =
        &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'~').remove(b'/');
    match encoding {
        Some(e) if e.as_str() == EncodingType::URL => |s| utf8_percent_encode(&s, ESCAPED).to_string(),
        _ => |s| s,
    }
}

fn object(info: ObjectInfo, encode: fn(String) -> String) -> Object {
    Object {
        key: Some(encode(info.key)),
        size: Some(signed(info.size)),
        e_tag: Some(ETag::Strong(info.etag)),
        last_modified: Some(timestamp(info.mtime_ns)),
        storage_class: Some(ObjectStorageClass::from_static(ObjectStorageClass::STANDARD)),
        ..Default::default()
    }
}

fn common_prefixes(prefixes: Vec<String>, encode: fn(String) -> String) -> Vec<CommonPrefix> {
    prefixes.into_iter().map(|p| CommonPrefix { prefix: Some(encode(p)) }).collect()
}

fn timestamp(ns: i64) -> Timestamp {
    time::OffsetDateTime::from_unix_timestamp_nanos(ns.into())
        .unwrap_or(time::OffsetDateTime::UNIX_EPOCH)
        .into()
}

fn signed(size: u64) -> i64 {
    i64::try_from(size).unwrap_or(i64::MAX)
}
