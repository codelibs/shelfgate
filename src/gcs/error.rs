use axum::Json;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde_json::json;

use crate::storage;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug)]
pub struct Error {
    status: StatusCode,
    reason: &'static str,
    message: String,
    headers: HeaderMap,
}

impl Error {
    fn new(status: StatusCode, reason: &'static str, message: impl Into<String>) -> Self {
        Self { status, reason, message: message.into(), headers: HeaderMap::new() }
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid", message)
    }

    /// Not 501, because SDKs retry every 5xx, some of them forever.
    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "notImplemented", message)
    }

    pub fn forbidden() -> Self {
        Self::new(StatusCode::FORBIDDEN, "forbidden", "this user may not do that")
    }

    pub fn bad_signature() -> Self {
        let message =
            "the signed URL has expired, or was signed for a different request or with an unknown key";
        Self::new(StatusCode::FORBIDDEN, "forbidden", message)
    }

    pub fn unauthorized(message: &str) -> Self {
        let mut error = Self::new(StatusCode::UNAUTHORIZED, "required", message);
        error.headers.insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        error
    }

    pub fn not_modified() -> Self {
        Self::new(StatusCode::NOT_MODIFIED, "notModified", "")
    }

    pub fn range_not_satisfiable(size: u64) -> Self {
        let mut error = Self::new(
            StatusCode::RANGE_NOT_SATISFIABLE,
            "requestedRangeNotSatisfiable",
            "the range is outside the object",
        );
        if let Ok(value) = HeaderValue::from_str(&format!("bytes */{size}")) {
            error.headers.insert(header::CONTENT_RANGE, value);
        }
        error
    }
}

impl From<storage::Error> for Error {
    fn from(e: storage::Error) -> Self {
        use storage::Error as E;
        let (status, reason) = match &e {
            E::NoSuchBucket | E::NoSuchKey | E::NoSuchUpload => (StatusCode::NOT_FOUND, "notFound"),
            E::BucketExists | E::BucketNotEmpty | E::KeyConflict => (StatusCode::CONFLICT, "conflict"),
            E::PreconditionFailed => (StatusCode::PRECONDITION_FAILED, "conditionNotMet"),
            E::UploadBusy => (StatusCode::SERVICE_UNAVAILABLE, "backendError"),
            E::BodyTimeout => (StatusCode::REQUEST_TIMEOUT, "uploadBrokenConnection"),
            E::InvalidBucketName
            | E::InvalidKey(_)
            | E::MetadataTooLarge
            | E::InvalidPart
            | E::InvalidPartOrder
            | E::PartTooSmall
            | E::BadDigest
            | E::Body(_) => (StatusCode::BAD_REQUEST, "invalid"),
            E::Io(io) => {
                tracing::error!(error = %io, "storage failure");
                // Paths and other details stay in the log.
                return if io.kind() == std::io::ErrorKind::StorageFull {
                    Self::new(StatusCode::INSUFFICIENT_STORAGE, "quotaExceeded", "the disk is full")
                } else {
                    Self::new(StatusCode::INTERNAL_SERVER_ERROR, "internalError", "internal error")
                };
            }
        };
        Self::new(status, reason, e.to_string())
    }
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        if self.status == StatusCode::NOT_MODIFIED {
            return (self.status, self.headers).into_response();
        }
        let body = json!({"error": {
            "code": self.status.as_u16(),
            "message": self.message,
            "errors": [{"domain": "global", "reason": self.reason, "message": self.message}],
        }});
        (self.status, self.headers, Json(body)).into_response()
    }
}
