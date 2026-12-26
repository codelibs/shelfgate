//! shelfgate serves plain directories over the S3 and Google Cloud Storage APIs.
//! See `docs/design.md` for how the pieces fit together.

pub mod config;
pub mod gcs;
pub mod metrics;
pub mod s3;
pub mod server;
mod stall;
pub mod storage;
