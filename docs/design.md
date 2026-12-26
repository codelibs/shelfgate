# shelfgate design

Plain files on disk. S3 & GCS on the wire.

## Intent

Offer the everyday parts of the S3 and Google Cloud Storage APIs on top of an
ordinary directory, so that `ls`, `cp`, `rsync` and `tar` always remain a valid
way to inspect, back up and rescue the data.

**Goals:** transparency, crash safety, unmodified SDKs and tools for both
protocols, one small binary/container.

**Non-goals:** replication or clustering, a web console, versioning, object
lock, server-side encryption, complete API coverage.

**Anti-goals:** a file the owner can see but the API hides without saying why;
an object name silently rewritten to fit the disk; acknowledging a write that a
power cut can undo.

## Approaches considered

| Approach | Trade-off |
| --- | --- |
| **Own server, S3 wire format from `s3s`, GCS on `axum`** (chosen) | Small, both protocols are peers. `s3s` is pre-1.0, so it is confined to `src/s3.rs`. |
| Own server, everything hand written | Fewer dependencies, but SigV4 and chunked-upload bugs become ours. |
| Extend VersityGW with a GCS front end | Fast S3 start, but inherits a large codebase. |

## Layers

```
aws-cli / boto3 / rclone / restic        google-cloud-storage SDKs / rclone
            |  :9000                                |  :9001
        src/s3.rs (s3s)                    src/gcs/ (axum)
            +---------------- src/storage/ ---------+
                                |
                 /data/<bucket>/<key>  +  /data/.shelfgate/
```

`src/storage` knows nothing about either protocol. `src/config.rs` holds users
and the one authorization rule both front ends call.

## On-disk layout

| Path | Content |
| --- | --- |
| `<data>/<bucket>/<key>` | Object bytes, nothing else |
| `<data>/<bucket>/.shelfgate.tmp/` | Uploads being written. Inside the bucket because a bucket may be its own mount, and `rename` is atomic only within one mount |
| `<data>/.shelfgate/meta/<bucket>/<key>` | JSON sidecar; mirrors the data tree |
| `<data>/.shelfgate/meta/<bucket>/.shelfgate.bucket` | Labels, location and metageneration of a bucket, if set |
| `<data>/.shelfgate/uploads/<id>/` | Multipart parts and resumable sessions |
| `<data>/.shelfgate/gcs-keys/<kid>.json` | Public halves of issued GCS keys |
| `<data>/.shelfgate/lock` | Held by the running server |

## Rules

1. **The file is the truth.** A file without a sidecar is a valid object: its
   Content-Type comes from the extension and its ETag from mtime and size.
2. **Sidecars prove themselves.** They record the size and mtime of the file they
   describe. If those differ, the file was changed outside shelfgate: checksums
   in the sidecar are ignored, user-supplied headers are kept.
   Whole-second mtimes (as restored by some `tar` formats) still match.
3. **Writes are atomic and durable.** Temp file, fsync, rename, fsync directory.
   New directories are synced before anything relies on them. A sidecar is staged
   before its file is replaced and names its object, so the next start can finish
   a write that a crash interrupted in between.
4. **Names are never rewritten.** Keys that a filesystem cannot hold are refused:
   empty, `.` or `..` segments, segments over 255 bytes, segments starting with
   `.shelfgate`, and `a` together with `a/b`. So are `.nfs` and 24 hex digits: NFS
   clients give such names to files that are deleted while open.
5. **`key/` is a directory.** Zero-byte "folder" objects become real directories
   with a marker sidecar. Directories emptied by a delete are removed.
6. **Symlinks and special files are not served.** A link inside a shared
   directory must not expose the rest of the host.
7. **A replacement is always newer.** GCS generations are mtimes, so a file that
   replaces another gets a later one even if the clock is coarse or was set back.
8. ETags are AWS compatible: MD5, or MD5-of-MD5s with `-N` for multipart. The
   ETag of a file shelfgate did not write contains `-`, so no client mistakes it
   for an MD5.

## Authorization

Static users (environment for one admin, TOML for more), each with `none`,
`read` or `write` as a default and per bucket. An `[anonymous]` section makes
buckets public. Creating and deleting buckets needs default `write`, and deleting
one also `write` to that bucket. The
AWS policy language is not implemented.

GCS SDKs authenticate with OAuth, not access keys. `shelfgate gcs-key`
issues a service-account JSON file whose `token_uri` points at shelfgate and which
maps to an existing user. Only the public key is stored. The SDK sends a signed
JWT, either to `/token` or directly as the bearer token; both are verified the
same way, so shelfgate keeps no token state.

Signed URLs are checked against the same public keys and act with the rights the user
has at that moment, so deleting the key or the user also ends their URLs. They reach the XML-style
paths `/<bucket>/<object>` only. `x-goog-*` headers that the signature does not
cover are refused.

As in GCS, the ID of a resumable upload is all a client needs to continue it. IDs
are therefore random, never listed, and distinct from S3 multipart uploads, which
only users with `write` can list and for which every request is authorized.

The Java SDK compresses request bodies, sends PATCH and overlong GET requests as POST
with `X-HTTP-Method-Override`, and deletes in batches. The first two are undone before
routing, so `Content-Encoding` never describes a stored object; `contentEncoding` does. The calls of a batch run one after another through the same router as any other
request, each with its own authorization.

CORS is one list of origins for the whole server, answered before either protocol
sees the request. It grants nothing: scripts still need a signature or token, and
`Access-Control-Allow-Credentials` is never sent. Rules per bucket would need the
bucket settings of both protocols for little gain.

The JavaScript SDK moves metadata and tags from headers into the query of presigned
URLs. They are honoured there, as the signature covers them. Other settings found in
a query are refused, because `s3s` would ignore them.

Permissions refer to exact bucket names. On case-insensitive filesystems other
spellings are treated as missing buckets.

## Operations

* `/healthz` on every port; it fails when the data directory is unreachable.
  The bucket name `healthz` is reserved.
* Prometheus `/metrics` on its own port, so object ports never expose it.
* JSON logs, one line per request, without query strings (presigned URLs
  contain signatures).
* Unfinished uploads are removed after seven days.
* `shelfgate fsck` reports orphaned and outdated sidecars, names that cannot be
  served, and (`--verify`) content that no longer matches its checksum.
  `--repair` fixes sidecars only and never touches object data.
* A connection ends when its client reads or sends nothing for two minutes.
  HTTP/1.1 only.

## Known limits

* Listing re-reads a directory for every page; keep single directories below
  roughly 100k entries.
* One server per data directory.
* On case-insensitive filesystems `A` and `a` are the same object.
* TLS is left to a reverse proxy.

## Tests

Storage is covered by Rust tests, and both protocols by `tests/e2e`, which drives
the real binary with real SDKs and tools.
