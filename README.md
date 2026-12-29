# shelfgate

**Plain files on disk. S3 & GCS on the wire.**

shelfgate serves an ordinary directory over the Amazon S3 and Google Cloud
Storage APIs. A bucket is a directory and an object is a file, so `ls`, `cp`,
`rsync` and `tar` always work on your data, with or without shelfgate.

[日本語](README.ja.md) · [Design](docs/design.md)

```console
$ aws --endpoint-url http://localhost:9000 s3 cp cat.jpg s3://photos/2026/cat.jpg
$ ls storage/photos/2026
cat.jpg
```

* **No own format.** Content types and other metadata live in a separate
  directory. Files you copy in by hand show up as objects right away.
* **Safe writes.** An upload is synced to disk and moved into place in one step.
  A crash never leaves half an object.
* **Two protocols, one set of files.** Upload with an S3 SDK, read with a GCS SDK.
* **One container.** No database, no cluster, no console.

shelfgate is for a single server. For redundancy use RAID, ZFS or your volume
provider. It does not replicate data.

## Quick start

```console
$ mkdir storage
$ export SHELFGATE_SECRET_KEY=$(openssl rand -hex 20)
$ docker run -d --name shelfgate --restart unless-stopped --stop-timeout 30 \
    --user $(id -u):$(id -g) -v "$PWD/storage:/data" -p 9000:9000 -p 9001:9001 \
    -e SHELFGATE_ACCESS_KEY=admin -e SHELFGATE_SECRET_KEY ghcr.io/codelibs/shelfgate:v0.1.0
```

The image is available for amd64 and arm64. To build it yourself with Docker Compose:

```console
$ git clone https://github.com/codelibs/shelfgate.git && cd shelfgate
$ mkdir storage
$ export SHELFGATE_SECRET_KEY=$(openssl rand -hex 20)
$ SHELFGATE_UID=$(id -u) SHELFGATE_GID=$(id -g) docker compose up -d
```

or, with Rust 1.96 or later, `cargo install --path .` and

```console
$ SHELFGATE_DATA_DIR=./storage SHELFGATE_ACCESS_KEY=admin SHELFGATE_SECRET_KEY=... shelfgate
```

Linux and macOS are supported. Put a reverse proxy with TLS in front before you
expose shelfgate to a network you do not trust. The proxy must pass the `Host`
header on unchanged, because it is part of S3 signatures, and set
`X-Forwarded-Proto: https`, which large GCS uploads depend on.

## Configuration

| Variable | Default | |
| --- | --- | --- |
| `SHELFGATE_DATA_DIR` | `/data` | Directory that holds the buckets |
| `SHELFGATE_ACCESS_KEY`, `SHELFGATE_SECRET_KEY` | | The administrator |
| `SHELFGATE_CONFIG` | | TOML file with more users, public buckets and CORS, see [`shelfgate.example.toml`](shelfgate.example.toml) |
| `SHELFGATE_S3_ADDR` | `0.0.0.0:9000` | |
| `SHELFGATE_GCS_ADDR` | `0.0.0.0:9001` | Empty turns GCS off |
| `SHELFGATE_METRICS_ADDR` | `0.0.0.0:9002` | Prometheus `/metrics`, **not authenticated**. Empty turns it off |
| `SHELFGATE_DOMAIN` | | Also accept virtual-hosted-style requests to `<bucket>.<domain>` |
| `SHELFGATE_LOG` | `info` | Log level. Logs are JSON on stderr |

`/healthz` answers on every port.

## Clients

### S3

Use the endpoint `http://localhost:9000`, any region, and path-style addressing
unless you set `SHELFGATE_DOMAIN`.

```python
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="admin",
    aws_secret_access_key="...",
    region_name="us-east-1",
    config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
)
```

`signature_version="s3v4"` matters for presigned URLs: boto3 otherwise creates
them with the outdated Signature Version 2, which shelfgate refuses.

### Google Cloud Storage

GCS SDKs sign in with a service-account key file. Create one for an existing user:

```console
$ docker exec shelfgate shelfgate gcs-key --user admin --endpoint http://localhost:9001 > key.json
```

```python
client = storage.Client.from_service_account_json(
    "key.json", client_options={"api_endpoint": "http://localhost:9001"}
)
```

With Docker Compose, start the command with `docker compose exec` instead.

`--endpoint` must be the URL clients use. shelfgate stores only the public key,
in `.shelfgate/gcs-keys/<private_key_id>.json`; delete that file to revoke the key.

Other clients, with `http://localhost:9001` as the endpoint:

| Client | Settings |
| --- | --- |
| gcloud | `CLOUDSDK_API_ENDPOINT_OVERRIDES_STORAGE=http://localhost:9001/storage/v1/` and `CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE=key.json` |
| gcsfuse | `--custom-endpoint http://localhost:9001/storage/v1/ --key-file key.json --enable-hns=false --implicit-dirs`; to rename directories also `--rename-dir-limit 1000` |
| gcsfs | `GCSFileSystem(endpoint_url="http://localhost:9001", token="key.json")` |
| rclone | `endpoint = http://localhost:9001/storage/v1/` and `service_account_file` |
| Terraform | `storage_custom_endpoint = "http://localhost:9001/storage/v1/"` and `credentials` |

The Node SDK asks Google for tokens whatever the key file says, unless it signs its own:

```js
const auth = new GoogleAuth({ keyFilename: "key.json", scopes: "https://www.googleapis.com/auth/devstorage.full_control" });
auth.useJWTAccessWithScope = true;
const storage = new Storage({ apiEndpoint: "http://localhost:9001", authClient: auth, useAuthWithCustomEndpoint: true, projectId: "any" });
```

The older `gsutil` only speaks HTTPS, so it needs the proxy with TLS. Create the key
with the URL of the proxy as `--endpoint`, and put this into `.boto`:

```ini
[Credentials]
gs_service_key_file = /path/to/key.json
gs_json_host = storage.example.com
gs_json_port = 443
[OAuth2]
provider_token_uri = https://storage.example.com/token
[GSUtil]
prefer_api = json
default_project_id = any
```

Signed URLs (V2 and V4) work with the same key file. Tell the SDK to use the
endpoint as host, in path style: `api_access_endpoint` in Python, `withHostName` in
Java, `Hostname` in Go.

### Browsers

To let the pages of a web application upload and download with presigned URLs, list
its origin in the configuration file. This applies to all buckets and both protocols.

```toml
[cors]
origins = ["https://app.example.com"]
```

### Fess

[Fess](https://fess.codelibs.org/) can use shelfgate for its storage page, as a source
to crawl, and, through OpenSearch, for index backups. Prefer S3, because the GCS
clients of Fess 15.10 do not sign in when a custom endpoint is set.

* **Plugin:** since Fess 15.9, the storage page and `s3://` crawling need the
  `fess-storage-s3` plugin.
* **Storage page:** type `Auto`, endpoint `http://shelfgate:9000`, and the access
  key, secret key and bucket.
* **File crawling:** the path `s3://<bucket>/` with these configuration parameters:

  ```
  client.endpoint=http://shelfgate:9000
  client.accessKey=fess
  client.secretKey=...
  client.region=us-east-1
  ```

  A user with `access = "read"` is enough. Object tags and metadata reach the crawler.
* **OpenSearch snapshots** (`repository-s3` plugin): `s3.client.default.endpoint`,
  `s3.client.default.path_style_access: true` and `s3.client.default.region: us-east-1`
  in `opensearch.yml`, and the keys in the OpenSearch keystore.

To use the GCS clients of Fess anyway, create the bucket first and open it in the
`[anonymous]` section of the configuration file, with `read` for crawling and `write`
for the storage page. **Everybody who reaches the port then has the same access.**

## What is supported

| | S3 | GCS |
| --- | --- | --- |
| Buckets | create, list, head, delete | create, list, get, delete, labels |
| Objects | put, get, head, delete, batch delete, copy, tags | upload, download, get, delete, copy, rewrite, move, compose, change metadata, batch requests |
| Large uploads | multipart, including part copy | resumable |
| Listing | v1 and v2, prefix, delimiter | prefix, delimiter, start and end offset, `matchGlob` |
| Conditions | ETag and date, also for writes | generation and metageneration; ETag and date for downloads |
| Integrity | Content-MD5, CRC32, CRC32C, CRC64NVME, SHA-1, SHA-256 | MD5, CRC32C |
| Access | Signature V4, presigned URLs, anonymous | OAuth with key files, signed URLs V2 and V4, anonymous |

Not supported: versioning, object lock, server-side encryption, ACLs, bucket
policies, tags of S3 buckets, lifecycle rules, CORS rules per bucket, uploads from HTML forms, GCS
holds, custom times, HMAC keys, multipart uploads over the GCS XML API and gRPC.
Requests that depend on one of these fail instead of being half obeyed.
Access is granted in the configuration file only: canned ACLs, `x-amz-grant-*`,
`x-amz-expected-bucket-owner` and the access settings of new buckets are accepted and
ignored. So are storage classes. The location of a GCS bucket is kept but means nothing.

## Good to know

* **Names must fit on a disk.** shelfgate refuses keys with empty, `.` or `..`
  path segments, segments longer than 255 bytes, and an object `a` next to `a/b`.
* **Symlinks are not followed**, so a link cannot expose files outside a bucket.
* **Unreadable directories** such as `lost+found` are left out of listings, with a
  warning in the log. Empty directories show up as common prefixes.
* **Files changed by hand** keep their content type but get a new ETag that is not
  an MD5. `shelfgate fsck --repair` recomputes it.
* **Back up `.shelfgate` as well** to keep metadata, preserving modification times
  (`rsync -a`, `cp -p`, `tar`). `.shelfgate.tmp` in a bucket can be left out.
  Without `.shelfgate` you still have every object.
* **Uploads need spare room**: a multipart or resumable upload takes up to twice
  its size until it is complete. Abandoned ones are removed after seven days.
* **Keep directories below about 100,000 entries**, or listing gets slow.
* **Metadata is limited to 8 KiB** per object, names and values together.
* **Raise the timeout of GCS clients for very large objects.** Copying an object and
  finishing an upload send no reply until all data is on disk; the Python client gives
  up after 60 seconds by default.
* **NFS works** (tested with v3 and v4.2 on Linux). Use a `hard` mount, the default, so
  that requests wait while the NFS server is away, and do not use `nolock`. After a
  restart of the NFS server, shelfgate can take a minute or two to start, until locks
  are available again. An object deleted while somebody reads it can leave an empty
  directory behind.
* Run **one shelfgate per data directory**.

## Checking a data directory

```console
$ shelfgate fsck            # compare files and metadata
$ shelfgate fsck --verify   # also read every file and compare checksums
$ shelfgate fsck --repair   # fix metadata; stop the server first
```

`fsck` never changes object data. It keeps the metadata of a bucket without any
files, because its disk may not be mounted; if the bucket is really gone, delete
`.shelfgate/meta/<bucket>` yourself. It exits with 1 if problems remain. While the
server is running, writes in progress can show up as problems; check again.

## Development

```console
$ cargo test
$ cargo build && pip install -r tests/e2e/requirements.txt && pytest tests/e2e -n 3 --dist loadfile
```

The end-to-end tests drive the real binary with boto3, google-cloud-storage, the
AWS CLI, rclone and restic. Tests whose tool is missing are skipped.

## Security

Please report vulnerabilities privately, as described in [SECURITY.md](SECURITY.md).

## License

[Apache License 2.0](LICENSE)
