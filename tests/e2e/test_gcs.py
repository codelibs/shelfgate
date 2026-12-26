import gzip
import hashlib
import io
import json
import os
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

import pytest
import requests
from botocore.exceptions import ClientError
from google.api_core import exceptions
from google.auth import crypt
from google.auth.credentials import AnonymousCredentials
from google.cloud import storage

MB = 1024 * 1024


@pytest.fixture(scope="module")
def client(server):
    return server.gcs()


@pytest.fixture
def gbucket(client, bucket):
    return client.bucket(bucket)


def test_buckets(server, client):
    bucket = client.create_bucket("gcs-made")
    assert (server.data / "gcs-made").is_dir()
    assert "gcs-made" in [b.name for b in client.list_buckets()]
    assert client.get_bucket("gcs-made").time_created
    with pytest.raises(exceptions.Conflict):
        client.create_bucket("gcs-made")
    bucket.delete()
    with pytest.raises(exceptions.NotFound):
        client.get_bucket("gcs-made")


def test_upload_download_delete(server, gbucket):
    blob = gbucket.blob("dir/ü b.txt")
    blob.metadata = {"owner": "me"}
    blob.cache_control = "no-store"
    blob.upload_from_string(b"hello", content_type="text/x-t", checksum="md5")
    assert (server.data / gbucket.name / "dir/ü b.txt").read_bytes() == b"hello"
    blob = gbucket.get_blob("dir/ü b.txt")
    assert (blob.size, blob.content_type, blob.metadata, blob.cache_control) == (5, "text/x-t", {"owner": "me"}, "no-store")
    assert blob.crc32c and blob.md5_hash and blob.generation > 0
    assert blob.download_as_bytes(checksum="crc32c") == b"hello"
    assert blob.download_as_bytes(start=1, end=2) == b"el"
    blob.delete()
    assert gbucket.get_blob("dir/ü b.txt") is None
    with pytest.raises(exceptions.NotFound):
        blob.delete()


def test_wrong_checksum(gbucket):
    blob = gbucket.blob("k")
    blob.md5_hash = "1B2M2Y8AsgTpgAmY7PhCfg=="
    with pytest.raises(exceptions.BadRequest):
        blob.upload_from_string(b"data")
    assert not blob.exists()


@pytest.mark.parametrize("known_size", [True, False])
def test_resumable_upload(server, gbucket, known_size):
    data = os.urandom(3 * MB + 7)
    blob = gbucket.blob("big", chunk_size=MB)
    blob.upload_from_file(io.BytesIO(data), size=len(data) if known_size else None, content_type="text/x-big")
    assert (server.data / gbucket.name / "big").read_bytes() == data
    blob.reload()
    assert blob.content_type == "text/x-big"
    assert blob.download_as_bytes() == data


def test_resumable_protocol(server, gbucket, client):
    url = gbucket.blob("r").create_resumable_upload_session(content_type="text/x-r")
    assert requests.put(url, headers={"Content-Range": "bytes */*"}).status_code == 308
    first = requests.put(url, data=b"hello ", headers={"Content-Range": "bytes 0-5/11"}, allow_redirects=False)
    assert (first.status_code, first.headers["Range"]) == (308, "bytes=0-5")
    go = {"Content-Range": "bytes */11", "X-GUploader-No-308": "yes"}
    status = requests.put(url, headers=go)
    assert (status.status_code, status.headers["X-Http-Status-Code-Override"]) == (200, "308")
    last = requests.put(url, data=b"world", headers={"Content-Range": "bytes 6-10/11"})
    assert last.json()["size"] == "11"
    again = requests.put(url, data=b"world", headers={"Content-Range": "bytes 6-10/11"})
    assert again.json() == last.json(), "a repeated request succeeds"
    url = gbucket.blob("cancelled").create_resumable_upload_session()
    assert requests.delete(url).status_code == 499
    assert requests.put(url, data=b"x").status_code == 404


@pytest.mark.parametrize("content_range", ["bytes 0-*/*", "bytes 0-*/6"], ids=["unknown", "known"])
def test_upload_of_unknown_length(server, gbucket, client, content_range):
    """The Node SDK sends everything in one request like this."""
    url = f"{server.gcs_url}/upload/storage/v1/b/{gbucket.name}/o?uploadType=resumable&name=k"
    session = client._http.post(url).headers["Location"]
    answer = requests.put(session, data=iter([b"abc", b"def"]), headers={"Content-Range": content_range})
    assert (answer.status_code, answer.json()["size"]) == (200, "6")
    session = client._http.post(url).headers["Location"]
    answer = requests.put(session, data=b"abc", headers={"Content-Range": "bytes 0-*/6"})
    assert answer.status_code == 308, "the end is missing"


def test_upload_that_ends_too_early(server, gbucket, client):
    url = f"{server.gcs_url}/upload/storage/v1/b/{gbucket.name}/o?uploadType=resumable&name=k"
    session = client._http.post(url, json={}).headers["Location"]
    assert client._http.put(session, data=b"abcdef", headers={"Content-Range": "bytes 0-5/11"}).status_code == 308
    for body in (b"", b"xyz"):
        assert client._http.put(session, data=body).status_code == 400
    assert gbucket.get_blob("k") is None
    assert client._http.put(session, data=b"abcdefghijk").status_code == 200
    assert gbucket.blob("k").download_as_bytes() == b"abcdefghijk"


@pytest.mark.parametrize("metadata", ["[]", "5", '"x"'], ids=["list", "number", "text"])
def test_metadata_that_is_no_object(server, gbucket, client, metadata):
    url = f"{server.gcs_url}/upload/storage/v1/b/{gbucket.name}/o?name=k&uploadType="
    body = f"--b\r\nContent-Type: application/json\r\n\r\n{metadata}\r\n--b\r\nContent-Type: a/b\r\n\r\nx\r\n--b--"
    answers = [
        requests.post(f"{url}multipart", data=body, headers=dict(client_headers(client), **{"Content-Type": "multipart/related; boundary=b"})),
        requests.post(f"{url}resumable", data=metadata, headers=dict(client_headers(client), **{"X-Upload-Content-Type": "a/b"})),
        requests.patch(f"{server.gcs_url}/storage/v1/b/{gbucket.name}", data=metadata, headers=client_headers(client))]
    assert [a.status_code for a in answers] == [400] * 3


def client_headers(client):
    """Without the retries of the SDK, which hide closed connections."""
    client._credentials.refresh(client._http._auth_request)
    return {"Authorization": f"Bearer {client._credentials.token}"}


def test_listing(client, gbucket):
    names = sorted(["a.txt", "a/1", "a/b/2", "c", "ü"])
    for name in names:
        gbucket.blob(name).upload_from_string(b"")
    assert [b.name for b in client.list_blobs(gbucket, page_size=2)] == names
    listing = client.list_blobs(gbucket, delimiter="/")
    assert [b.name for b in listing] == ["a.txt", "c", "ü"]
    assert listing.prefixes == {"a/"}
    assert [b.name for b in client.list_blobs(gbucket, prefix="a/")] == ["a/1", "a/b/2"]


def test_generations(gbucket):
    blob = gbucket.blob("k")
    blob.upload_from_string(b"1", if_generation_match=0)
    with pytest.raises(exceptions.PreconditionFailed):
        gbucket.blob("k").upload_from_string(b"2", if_generation_match=0)
    old = blob.generation
    gbucket.blob("k").upload_from_string(b"2", if_generation_match=old)
    with pytest.raises(exceptions.PreconditionFailed):
        gbucket.blob("k").delete(if_generation_match=old)
    assert gbucket.get_blob("k").generation > old


def test_generation_zero_is_the_current_one(client, gbucket):
    """gcsfuse deletes objects like this."""
    blob = gbucket.blob("k")
    blob.upload_from_string(b"data")
    assert client._connection.api_request("GET", blob.path, query_params={"generation": 0})["name"] == "k"
    client._connection.api_request("DELETE", blob.path, query_params={"generation": 0})
    assert not blob.exists()


def test_metadata_changes(gbucket):
    blob = gbucket.blob("k")
    blob.metadata = {"a": "1", "b": "2"}
    blob.upload_from_string(b"data")
    blob.metadata = {"a": "3", "b": None}
    blob.content_type = "text/x-new"
    blob.patch()
    blob = gbucket.get_blob("k")
    assert (blob.metadata, blob.content_type, blob.metageneration) == ({"a": "3"}, "text/x-new", 2)
    assert blob.crc32c and blob.download_as_bytes() == b"data"


def test_copy_and_rename(gbucket):
    blob = gbucket.blob("a/1")
    blob.metadata = {"m": "1"}
    blob.upload_from_string(b"data", content_type="text/x-c")
    copy = gbucket.copy_blob(blob, gbucket, "copy")
    copy.reload()
    assert (copy.metadata, copy.content_type) == ({"m": "1"}, "text/x-c")
    token, done, total = gbucket.blob("rewritten").rewrite(blob)
    assert (token, done, total) == (None, 4, 4)
    gbucket.rename_blob(blob, "b/2")
    assert gbucket.get_blob("a/1") is None
    assert gbucket.blob("b/2").download_as_bytes() == b"data"


def test_both_protocols_see_the_same_objects(server, s3, gbucket):
    s3.put_object(Bucket=gbucket.name, Key="k", Body=b"from s3", Metadata={"m": "1"}, ContentType="text/x-s")
    blob = gbucket.get_blob("k")
    assert (blob.download_as_bytes(), blob.metadata, blob.content_type) == (b"from s3", {"m": "1"}, "text/x-s")
    gbucket.blob("g").upload_from_string(b"from gcs")
    assert s3.get_object(Bucket=gbucket.name, Key="g")["Body"].read() == b"from gcs"
    assert s3.head_object(Bucket=gbucket.name, Key="g")["ETag"] == f'"{hashlib.md5(b"from gcs").hexdigest()}"'


def test_xml_download(server, s3, gbucket):
    """The Go SDK reads objects this way."""
    s3.put_object(Bucket=gbucket.name, Key="d/ü", Body=b"0123")
    token = gbucket.client._credentials.token
    if not token:
        list(gbucket.list_blobs())
        token = gbucket.client._credentials.token
    url, headers = f"{server.gcs_url}/{gbucket.name}/d/%C3%BC", {"Authorization": f"Bearer {token}"}
    assert requests.get(url, headers=headers).content == b"0123"
    part = requests.get(url, headers={**headers, "Range": "bytes=1-2"})
    assert (part.status_code, part.content, part.headers["Content-Range"]) == (206, b"12", "bytes 1-2/4")
    head = requests.head(url, headers=headers)
    assert (head.status_code, head.headers["Content-Length"]) == (200, "4")
    assert requests.get(url).status_code == 401
    generation = head.headers["x-goog-generation"]
    for value, status in ((generation, 200), ("1", 412)):
        assert requests.get(url, headers={**headers, "x-goog-if-generation-match": value}).status_code == status
    for value, status in ((head.headers["ETag"], 206), ('"old"', 200)):
        assert requests.get(url, headers={**headers, "Range": "bytes=1-", "If-Range": value}).status_code == status


def test_conditional_downloads(server, client, gbucket):
    blob = gbucket.blob("k")
    blob.upload_from_string(b"data")
    urls = [f"{server.gcs_url}/{gbucket.name}/k", f"{server.gcs_url}/storage/v1/b/{gbucket.name}/o/k?alt=media"]
    current = client._http.get(urls[0]).headers
    etag, date = current["ETag"], current["Last-Modified"]
    past, future = "Mon, 01 Jan 2001 00:00:00 GMT", "Fri, 01 Jan 2100 00:00:00 GMT"
    for headers, status in (
            ({"If-Match": etag}, 200), ({"If-Match": "*"}, 200), ({"If-Match": '"x"'}, 412), ({"If-Match": f'"x", {etag}'}, 200),
            ({"If-None-Match": etag}, 304), ({"If-None-Match": f"W/{etag}"}, 304), ({"If-None-Match": "*"}, 304), ({"If-None-Match": '"x"'}, 200),
            ({"If-Modified-Since": date}, 304), ({"If-Modified-Since": past}, 200), ({"If-Modified-Since": "x"}, 200),
            ({"If-Unmodified-Since": date}, 200), ({"If-Unmodified-Since": past}, 412), ({"If-Unmodified-Since": future}, 200),
            # The ETag says more than the date.
            ({"If-Match": etag, "If-Unmodified-Since": past}, 200), ({"If-None-Match": '"x"', "If-Modified-Since": date}, 200)):
        for url in urls:
            assert client._http.get(url, headers=headers).status_code == status, headers
            assert client._http.head(url, headers=headers).status_code == status, headers


def test_xml_uploads_to_buckets_named_like_api_paths(server, client):
    packed = gzip.compress(b"data")
    for name in ("tokens", "token-cache", "batch"):
        bucket = client.create_bucket(name)
        url = f"{server.gcs_url}/{name}/storage/v1x"
        assert client._http.put(url, data=packed, headers={"Content-Encoding": "gzip"}).status_code == 200
        blob = bucket.get_blob("storage/v1x")
        assert (blob.content_encoding, blob.size) == ("gzip", len(packed)), name
        bucket.delete(force=True)


def test_buckets_named_like_api_paths(server, client):
    for name in ("batch", "storage"):
        client.create_bucket(name).blob("k").upload_from_string(b"v")
        client._http.get(f"{server.gcs_url}/{name}/k").raise_for_status()


def test_metadata_both_protocols_can_carry(s3, gbucket):
    blob = gbucket.blob("k")
    blob.content_disposition = 'attachment; filename="ü.txt"'
    blob.metadata = {"MyKey": "wert ü"}
    blob.upload_from_string(b"data")
    assert gbucket.get_blob("k").metadata == {"MyKey": "wert ü"}
    for answer in (s3.get_object(Bucket=gbucket.name, Key="k"), s3.head_object(Bucket=gbucket.name, Key="k")):
        assert answer["ContentDisposition"].encode("latin-1").decode() == 'attachment; filename="ü.txt"'
    for field, value in (("metadata", {"": "1"}), ("metadata", {"k": "a\nb"}), ("cache_control", "a\nb: c"),
                         ("temporary_hold", True)):
        blob = gbucket.get_blob("k")
        setattr(blob, field, value)
        with pytest.raises(exceptions.BadRequest):
            blob.patch()


def test_upload_ids_do_not_give_access(server, s3, client):
    """Reading a bucket must not be enough to take over uploads into it."""
    client.create_bucket("open-uploads")
    target = {"Bucket": "open-uploads", "Key": "k"}
    upload = s3.create_multipart_upload(**target)["UploadId"]
    session = client.bucket("open-uploads").blob("r").create_resumable_upload_session()
    url = f"{server.gcs_url}/upload/storage/v1/b/open-uploads/o?upload_id={upload}"
    assert requests.put(url, data=b"evil").status_code == 404
    assert requests.delete(url).status_code == 404
    assert requests.delete(session.replace("open-uploads", "other")).status_code == 404
    assert [u["UploadId"] for u in s3.list_multipart_uploads(Bucket="open-uploads")["Uploads"]] == [upload]
    reader = server.s3(("reader", "reader-secret"))
    for call in (lambda: reader.list_multipart_uploads(Bucket="open-uploads"),
                 lambda: reader.list_parts(**target, UploadId=upload)):
        with pytest.raises(ClientError, match="AccessDenied"):
            call()


def test_users(server, s3, client):
    for name in ("shared", "private", "public"):
        client.create_bucket(name).blob("k").upload_from_string(b"v")
    reader = server.gcs("reader")
    assert "private" not in [b.name for b in reader.list_buckets()]
    assert reader.bucket("shared").blob("k").download_as_bytes() == b"v"
    for denied in (
        lambda: reader.bucket("shared").blob("k").upload_from_string(b"x"),
        lambda: reader.bucket("shared").blob("k").delete(),
        lambda: reader.bucket("private").blob("k").download_as_bytes(),
        lambda: reader.bucket("private").copy_blob(reader.bucket("private").blob("k"), reader.bucket("inbox"), "s"),
        lambda: reader.create_bucket("reader-made"),
    ):
        with pytest.raises(exceptions.Forbidden):
            denied()
    anonymous = storage.Client(
        project="x", credentials=AnonymousCredentials(), client_options={"api_endpoint": server.gcs_url}
    )
    assert anonymous.bucket("public").blob("k").download_as_bytes() == b"v"
    assert requests.get(f"{server.gcs_url}/shared/k").status_code == 401
    bad = {"Authorization": "Bearer nonsense"}
    assert requests.get(f"{server.gcs_url}/storage/v1/b/public/o", headers=bad).status_code == 401
    assert requests.post(f"{server.gcs_url}/token", data={"assertion": "nonsense"}).status_code == 400


def test_values_that_are_not_headers_or_too_large(server, gbucket):
    url = f"{server.gcs_url}/upload/storage/v1/b/{gbucket.name}/o"
    session = gbucket.client._http
    params = {"uploadType": "media", "name": "k", "contentEncoding": "a\r\nX: 1"}
    assert session.post(url, params=params, data=b"").status_code == 400
    blob = gbucket.blob("k")
    blob.metadata = {"a": "x" * 9000}
    with pytest.raises(exceptions.BadRequest):
        blob.upload_from_string(b"")


def test_bucket_settings_that_would_be_ignored(client):
    for field, value in (("versioning_enabled", True), ("cors", [{"origin": ["*"]}]),
                         ("default_event_based_hold", True), ("requester_pays", True), ("autoclass_enabled", True)):
        bucket = client.bucket("with-settings")
        setattr(bucket, field, value)
        with pytest.raises(exceptions.BadRequest):
            client.create_bucket(bucket)
    bucket = client.bucket("with-settings")
    bucket.versioning_enabled = False
    client.create_bucket(bucket).delete()


def test_unsupported_operations_say_so(server, client, gbucket):
    for method, path in (("GET", "/storage/v1/b/x/iam"), ("POST", "/storage/v1/b/x/o/bulkRestore"),
                         ("GET", "/x"), ("POST", "/x/y")):
        answer = requests.request(method, server.gcs_url + path)
        # SDKs retry 5xx, some of them forever.
        assert (answer.status_code, answer.json()["error"]["errors"][0]["reason"]) == (400, "notImplemented")
    with pytest.raises(exceptions.BadRequest):
        list(client.list_blobs(gbucket, soft_deleted=True))


def test_metadata_names_that_are_not_header_names(s3, gbucket):
    """Fess stores what its users enter."""
    blob = gbucket.blob("k")
    blob.metadata = {"部署": "営業 部", "plain": "1"}
    blob.upload_from_string(b"data")
    assert gbucket.get_blob("k").metadata == {"部署": "営業 部", "plain": "1"}
    assert blob.download_as_bytes() == b"data"
    for answer in (s3.get_object(Bucket=gbucket.name, Key="k"), s3.head_object(Bucket=gbucket.name, Key="k")):
        assert (answer["Metadata"], answer["MissingMeta"]) == ({"plain": "1"}, 1)


def test_tags_survive_metadata_changes(s3, gbucket):
    s3.put_object(Bucket=gbucket.name, Key="k", Body=b"", Tagging="a=1")
    blob = gbucket.get_blob("k")
    blob.metadata = {"m": "1"}
    blob.update()
    gbucket.copy_blob(blob, gbucket, "copy")
    for key in ("k", "copy"):
        assert s3.get_object_tagging(Bucket=gbucket.name, Key=key)["TagSet"] == [{"Key": "a", "Value": "1"}]


def test_gcs_keeps_the_expiry_of_s3(server, client, gbucket):
    """GCS has no such field, so its clients cannot know that they would remove it."""
    s3 = server.s3()
    s3.put_object(Bucket=gbucket.name, Key="k", Body=b"", Expires="Thu, 01 Jan 2032 00:00:00 GMT")
    blob = gbucket.get_blob("k")
    blob.metadata = {"m": "1"}
    blob.update()
    client._connection.api_request("POST", f"{blob.path}/copyTo{gbucket.path}/o/copy", data={"metadata": {"n": "2"}})
    for key in ("k", "copy"):
        assert s3.head_object(Bucket=gbucket.name, Key=key)["ExpiresString"] == "Thu, 01 Jan 2032 00:00:00 GMT"


def test_metadata_must_be_text(client, gbucket):
    blob = gbucket.blob("k")
    blob.metadata = {"n": "1"}
    blob.upload_from_string(b"")
    with pytest.raises(exceptions.BadRequest):
        client._connection.api_request("PATCH", blob.path, data={"metadata": {"n": 5}})
    assert gbucket.get_blob("k").metadata == {"n": "1"}


def test_a_bucket_without_soft_delete(client):
    bucket = client.bucket("no-soft-delete")
    bucket.soft_delete_policy.retention_duration_seconds = 0
    client.create_bucket(bucket)


def java(client, method, url, body=b"", **headers):
    """Like the Java SDK: compressed bodies, and POST with another method in a header."""
    return client._http.request(method, url, data=gzip.compress(body), headers={"Content-Encoding": "gzip", **headers})


def test_requests_of_the_java_sdk(server, client, gbucket):
    api = f"{server.gcs_url}/storage/v1/b"
    assert java(client, "POST", api, b'{"name": "java-made"}').status_code == 200
    data = os.urandom(300_000)
    body = b"--b\r\nContent-Type: application/json\r\n\r\n" + json.dumps({"name": "k"}).encode() + \
        b"\r\n--b\r\nContent-Type: text/x-j\r\n\r\n" + data + b"\r\n--b--\r\n"
    url = f"{server.gcs_url}/upload/storage/v1/b/{gbucket.name}/o?uploadType=multipart"
    related = {"Content-Type": "multipart/related; boundary=b"}
    assert java(client, "POST", url, body, **related).status_code == 200
    assert gbucket.blob("k").download_as_bytes() == data
    cut = gzip.compress(body)[:-100_000]
    headers = {"Content-Encoding": "gzip", **related}
    assert client._http.post(url.replace("/o?", "/o?name=cut&"), data=cut, headers=headers).status_code == 400
    assert gbucket.get_blob("cut") is None
    patch = {"X-HTTP-Method-Override": "PATCH"}
    answer = java(client, "POST", f"{api}/{gbucket.name}/o/k?projection=full", b'{"metadata": {"a": "1"}}', **patch)
    assert (answer.status_code, answer.json()["metadata"]) == (200, {"a": "1"})
    long_get = {"X-HTTP-Method-Override": "GET"}
    assert java(client, "POST", f"{api}/{gbucket.name}/o", b"prefix=no&projection=full", **long_get).json()["items"] == []
    assert java(client, "POST", f"{api}/{gbucket.name}/o", b"prefix=k", **long_get).json()["items"][0]["name"] == "k"
    download = f"{server.gcs_url}/download/storage/v1/b/{gbucket.name}/o/k"
    assert java(client, "POST", download, b"alt=media", **long_get).content == data
    bomb = java(client, "POST", f"{api}/{gbucket.name}/o/k", b" " * 50 * MB, **patch)
    assert bomb.status_code == 400


def test_uploads_compressed_for_the_transfer(client, gbucket, server):
    """Content-Encoding belongs to the request; contentEncoding, if any, to the object."""
    data = os.urandom(300_000)
    url = f"{server.gcs_url}/upload/storage/v1/b/{gbucket.name}/o"
    java(client, "POST", f"{url}?uploadType=media&name=media", data).raise_for_status()
    members = gzip.compress(data[:1000]) + gzip.compress(data[1000:])
    headers = {"Content-Encoding": "gzip"}
    client._http.post(f"{url}?uploadType=media&name=members", data=members, headers=headers).raise_for_status()
    java(client, "POST", f"{url}?uploadType=media&name=empty").raise_for_status()
    session = client._http.post(f"{url}?uploadType=resumable&name=chunks").headers["Location"]
    first = java(client, "PUT", session, data[:262144], **{"Content-Range": "bytes 0-262143/*"})
    assert (first.status_code, first.headers["Range"]) == (308, "bytes=0-262143")
    java(client, "PUT", session, data[262144:], **{"Content-Range": "bytes 262144-299999/300000"}).raise_for_status()
    for name, expected in (("media", data), ("members", data), ("empty", b""), ("chunks", data)):
        assert gbucket.blob(name).download_as_bytes() == expected, name
        assert gbucket.get_blob(name).content_encoding is None
    stored = gzip.compress(data)
    java(client, "POST", f"{url}?uploadType=media&name=stored&contentEncoding=gzip", stored).raise_for_status()
    assert (server.data / gbucket.name / "stored").read_bytes() == stored


def test_batch_of_the_python_sdk(client, gbucket):
    for name in ("a", "ü b", "c"):
        gbucket.blob(name).upload_from_string(b"")
    changed = gbucket.blob("c")
    with client.batch():
        gbucket.delete_blob("a")
        gbucket.delete_blob("ü b")
        changed.metadata = {"m": "1"}
        changed.patch()
    assert [(b.name, b.metadata) for b in client.list_blobs(gbucket)] == [("c", {"m": "1"})]
    with pytest.raises(exceptions.NotFound), client.batch():
        gbucket.delete_blob("missing")


def test_batch_of_the_java_sdk(server, client, gbucket):
    gbucket.blob("x/y z").upload_from_string(b"")
    api = f"{server.gcs_url}/storage/v1/b/{gbucket.name}/o"

    def part(number, request):
        return (f"--b\r\nContent-Length: {len(request)}\r\nContent-Type: application/http\r\ncontent-id: {number}\r\n"
                f"content-transfer-encoding: binary\r\n\r\n{request}\r\n")

    body = part(1, f"DELETE {api}/x%2Fy%20z HTTP/1.1\r\nx-goog-api-client: gl-java\r\n\r\n") \
        + part(2, f"DELETE {api}/missing HTTP/1.1\r\n\r\n") + part(3, f"GET {api}/x%2Fy%20z?alt=media HTTP/1.1\r\n\r\n") \
        + part(4, f"POST {server.gcs_url}/batch/storage/v1 HTTP/1.1\r\n\r\n") + "--b--\r\n"
    url, headers = f"{server.gcs_url}/batch/storage/v1", {"Content-Type": "multipart/mixed; boundary=b"}
    answer = client._http.post(url, data=body, headers=headers)
    assert answer.status_code == 200 and answer.headers["Content-Type"].startswith("multipart/mixed; boundary=")
    assert [line.split()[1] for line in answer.text.splitlines() if line.startswith("HTTP/1.1")] == ["204", "404", "400", "400"]
    assert "Content-ID: response-2" in answer.text
    gbucket.blob("x").upload_from_string(b"")
    denied = requests.post(url, data=part(1, f"DELETE {api}/x HTTP/1.1\r\n\r\n") + "--b--\r\n", headers=headers)
    assert "HTTP/1.1 401" in denied.text and gbucket.get_blob("x")
    many = "".join(part(n, f"DELETE {api}/{n} HTTP/1.1\r\n\r\n") for n in range(101)) + "--b--\r\n"
    too_many_headers = part(1, f"DELETE {api}/x HTTP/1.1\r\n" + "".join(f"h{n}:\r\n" for n in range(40_000)) + "\r\n") + "--b--\r\n"
    for bad in (many, "", "--b\r\n\r\nnonsense\r\n--b--", "--b\r\n", too_many_headers):
        assert client._http.post(url, data=bad, headers=headers).status_code == 400, bad[:40]


def test_a_batch_transfers_no_objects(server, client, gbucket):
    gbucket.blob("k").upload_from_string(b"content")
    api = f"/storage/v1/b/{gbucket.name}/o/k"
    calls = [f"GET {api}?alt=json&alt=media HTTP/1.1\n", f"POST {api} HTTP/1.1\nX-HTTP-Method-Override: GET\n\nalt=media\n"]
    # Without line breaks of their own, these end where the next boundary starts.
    calls += [f"GET {api} HTTP/1.1", f"GET {api} HTTP/1.1\nAuthorization: Bearer wrong"]
    body = "".join(f"--b\nContent-Type: application/http\n\n{call}\n" for call in calls) + "--b--"
    headers = {"Content-Type": "multipart/mixed; boundary=b"}
    answer = client._http.post(f"{server.gcs_url}/batch/storage/v1", data=body, headers=headers)
    codes = [line.split()[1] for line in answer.text.splitlines() if line.startswith("HTTP/1.1")]
    assert codes == ["400", "400", "200", "401"], answer.text


def test_bucket_conditions(client, gbucket):
    unchanged = client._http.get(f"{client._connection.API_BASE_URL}/storage/v1{gbucket.path}?ifMetagenerationNotMatch=1")
    assert unchanged.status_code == 304
    gbucket.reload(if_metageneration_match=1)
    with pytest.raises(exceptions.PreconditionFailed):
        gbucket.reload(if_metageneration_match=2)
    with pytest.raises(exceptions.PreconditionFailed):
        client._connection.api_request("DELETE", gbucket.path, query_params={"ifMetagenerationMatch": 2})
    assert gbucket.exists()


def test_multipart_upload_of_gcsfs(server, client, gbucket):
    """It separates lines with a line feed only."""
    data = b"\n--b\r\n--\n\r\n"
    body = b'--bb\nContent-Type: application/json\n\n{"name": "k"}\n--bb\nContent-Type: text/x-g\n\n' + data + b"\n--bb--"
    url = f"{server.gcs_url}/upload/storage/v1/b/{gbucket.name}/o?uploadType=multipart"
    answer = client._http.post(url, data=body, headers={"Content-Type": 'multipart/related; boundary="bb"'})
    assert answer.status_code == 200, answer.text
    blob = gbucket.get_blob("k")
    assert (blob.content_type, blob.download_as_bytes()) == ("text/x-g", data)


def test_uploads_of_gcloud(client, gbucket, server):
    """It puts the boundary in single quotes, and starts resumable uploads at another path."""
    body = b'--=b=\nContent-Type: application/json\n\n{"name": "k"}\n--=b=\nContent-Type: text/x-g\n\ndata\n--=b=--\n'
    url = f"{server.gcs_url}/upload/storage/v1/b/{gbucket.name}/o?uploadType=multipart"
    for headers, data in (({}, body), ({"Content-Encoding": "gzip"}, gzip.compress(body))):
        answer = client._http.post(url, data=data, headers={"Content-Type": "multipart/related; boundary='=b='", **headers})
        assert answer.status_code == 200, answer.text
        assert gbucket.blob("k").download_as_bytes() == b"data"
    url = f"{server.gcs_url}/resumable/upload/storage/v1/b/{gbucket.name}/o?uploadType=resumable"
    answer = client._http.post(url, json={"name": "big"})
    assert answer.status_code == 200, answer.text
    assert requests.put(answer.headers["Location"], data=b"data").status_code == 200
    assert gbucket.blob("big").download_as_bytes() == b"data"


def test_no_managed_folders(client, gbucket, server):
    """gcloud asks for them when it deletes a bucket."""
    url = f"{server.gcs_url}/storage/v1/b/{gbucket.name}/managedFolders"
    answer = client._http.get(url)
    assert (answer.status_code, answer.json().get("items", [])) == (200, [])
    assert client._http.post(url, json={"name": "x"}).status_code == 400


def test_location(client, s3):
    """Terraform would create a bucket again if it seemed to be somewhere else."""
    assert client.create_bucket("located", location="eu").location == "EU"
    client.bucket("located").update()
    assert client.get_bucket("located").location == "EU"
    assert client.create_bucket("not-located").location == "LOCAL"


def test_flags_in_python_spelling(server, client):
    """gcloud sends them like this."""
    api = f"{server.gcs_url}/storage/v1/b"
    assert client._http.post(f"{api}?enableObjectRetention=True", json={"name": "python-flags"}).status_code == 400
    assert client._http.post(f"{api}?enableObjectRetention=False", json={"name": "python-flags"}).status_code == 200


def test_listing_a_range_of_names(client, gbucket):
    names = ["a", "b/1", "b/2", "b/3", "c", "d/1", "e"]
    for name in names:
        gbucket.blob(name).upload_from_string(b"")

    def find(**options):
        listing = client.list_blobs(gbucket, page_size=1, **options)
        return [b.name for b in listing], sorted(listing.prefixes)

    assert find(start_offset="b/2", end_offset="d/1") == (["b/2", "b/3", "c"], [])
    assert find(start_offset="b/2", end_offset="d/1", delimiter="/") == (["c"], ["b/"])
    assert find(start_offset="b/4", delimiter="/") == (["c", "e"], ["d/"])
    assert find(end_offset="b/1", delimiter="/") == (["a"], [])
    assert find(end_offset="b/") == (["a"], [])
    assert find(prefix="b/", start_offset="b/3") == (["b/3"], [])
    # Without versioning, the current version is the only one.
    assert find(versions=True) == (names, [])


def test_listing_by_glob(client, gbucket):
    for name in ("a.txt", "b.log", "d/a.txt", "d/e/b.txt", "d/e/c[1].log", "ü.txt"):
        gbucket.blob(name).upload_from_string(b"")
    for glob, names in {
        "*.txt": ["a.txt", "ü.txt"],
        "**.txt": ["a.txt", "d/a.txt", "d/e/b.txt", "ü.txt"],
        "**/*.txt": ["a.txt", "d/a.txt", "d/e/b.txt", "ü.txt"],
        "d/**": ["d/a.txt", "d/e/b.txt", "d/e/c[1].log"],
        "?.txt": ["a.txt", "ü.txt"],
        "[!a-c].txt": ["ü.txt"],
        "[^a-c].txt": ["ü.txt"],
        "d/**/b.txt": ["d/e/b.txt"],
        "d/**/a.txt": ["d/a.txt"],
        "d**/b.txt": ["d/e/b.txt"],
        "[ab].{txt,log}": ["a.txt", "b.log"],
        r"d/e/c\[1\].*": ["d/e/c[1].log"],
        "a.txtx": [],
    }.items():
        assert [b.name for b in client.list_blobs(gbucket, match_glob=glob, page_size=1)] == names, glob
    for glob in ("[a", "{a", "[b-a]", "{a/b,c}", "a\\", "a" * 1025):
        with pytest.raises(exceptions.BadRequest):
            list(client.list_blobs(gbucket, match_glob=glob))
    for glob, prefixes, names in (("**/", ["d/"], []), ("*.txt", [], ["a.txt", "ü.txt"])):
        listing = client.list_blobs(gbucket, match_glob=glob, delimiter="/")
        assert ([b.name for b in listing], sorted(listing.prefixes)) == (names, prefixes)


def test_globs_with_punctuation(client, gbucket):
    names = [f"a{c}b" for c in "!\"#$%&'()+,-.:;<=>@^_`|~"]
    for name in names + ["ab"]:
        gbucket.blob(name).upload_from_string(b"")
    for name in names:
        for glob in (name, f"*{name[1]}*", f"a[{name[1]}]b"):
            if name[1] in "!^" and glob[1] == "[":
                continue
            assert [b.name for b in client.list_blobs(gbucket, match_glob=glob)] == [name], glob


def test_listing_with_trailing_delimiters(client, gbucket):
    for name in ("a/", "a/1", "b/1", "c"):
        gbucket.blob(name).upload_from_string(b"")
    for size in (1, 2, 10):
        listing = client.list_blobs(gbucket, delimiter="/", include_trailing_delimiter=True, page_size=size)
        assert [b.name for b in listing] == ["a/", "c"], size
        assert listing.prefixes == {"a/", "b/"}


def test_storage_layout(server, client, gbucket):
    answer = client._http.get(f"{server.gcs_url}/storage/v1/b/{gbucket.name}/storageLayout")
    assert (answer.status_code, answer.json()["hierarchicalNamespace"]) == (200, {"enabled": False})
    assert client._http.get(f"{server.gcs_url}/storage/v1/b/no-such/storageLayout").status_code == 404


def test_permissions(server, client):
    client.create_bucket("inbox")
    client.create_bucket("readable")
    wanted = ["storage.objects.get", "storage.objects.create", "storage.buckets.delete", "storage.buckets.setIamPolicy"]
    reader = server.gcs("reader")
    assert client.bucket("inbox").test_iam_permissions(wanted) == wanted[:3]
    assert reader.bucket("inbox").test_iam_permissions(wanted) == wanted[:2]
    assert reader.bucket("readable").test_iam_permissions(wanted) == wanted[:1]
    with pytest.raises(exceptions.NotFound):
        client.bucket("no-such").test_iam_permissions(wanted)


def test_labels(server, client):
    bucket = client.bucket("labelled")
    bucket.labels = {"env": "test", "team": "search"}
    bucket = client.create_bucket(bucket)
    assert (bucket.labels, bucket.metageneration) == ({"env": "test", "team": "search"}, 1)
    labels = bucket.labels
    labels["env"] = "live"
    del labels["team"]
    bucket.labels = labels
    bucket.patch(if_metageneration_match=1)
    bucket = client.get_bucket("labelled")
    assert (bucket.labels, bucket.metageneration) == ({"env": "live"}, 2)
    with pytest.raises(exceptions.PreconditionFailed):
        bucket.patch(if_metageneration_match=1)
    bucket.versioning_enabled = True
    with pytest.raises(exceptions.BadRequest):
        bucket.patch()
    assert next(b for b in client.list_buckets(prefix="labelled")).labels == {"env": "live"}
    with pytest.raises(exceptions.Forbidden):
        server.gcs("reader").get_bucket("labelled").patch()
    client.bucket("labelled").update()
    assert client.get_bucket("labelled").labels == {}
    # They do not get in the way of anything else.
    bucket.labels = {"env": "live"}
    bucket.versioning_enabled = False
    bucket.patch()
    bucket.blob("k").upload_from_string(b"")
    assert [b.name for b in bucket.list_blobs()] == ["k"]
    report = server.cli("fsck")
    assert "labelled" not in report.stdout + report.stderr
    bucket.blob("k").delete()
    bucket.delete()
    assert client.create_bucket("labelled").labels == {}


def test_compose(client, gbucket):
    parts = [gbucket.blob(f"part/{n}") for n in range(3)]
    for n, part in enumerate(parts):
        part.upload_from_string(bytes([65 + n]) * (n + 1), content_type="text/x-part")
    whole = gbucket.blob("whole")
    whole.content_type = "text/x-whole"
    whole.metadata = {"m": "1"}
    whole.compose(parts, if_generation_match=0)
    whole = gbucket.get_blob("whole")
    assert whole.download_as_bytes() == b"ABBCCC"
    assert (whole.content_type, whole.metadata) == ("text/x-whole", {"m": "1"})
    whole.compose([whole, parts[0]])
    assert whole.download_as_bytes() == b"ABBCCCA"
    with pytest.raises(exceptions.PreconditionFailed):
        gbucket.blob("whole").compose(parts, if_generation_match=0)
    with pytest.raises(exceptions.PreconditionFailed):
        gbucket.blob("x").compose(parts[:1], if_source_generation_match=[1])
    with pytest.raises(exceptions.NotFound):
        gbucket.blob("x").compose([parts[0], gbucket.blob("missing")])
    for sources in ([], parts[:1] * 33):
        with pytest.raises(exceptions.BadRequest):
            gbucket.blob("x").compose(sources)
    assert gbucket.get_blob("x") is None


def test_compose_that_deletes_its_sources(client, gbucket):
    for name in ("a", "b"):
        gbucket.blob(name).upload_from_string(name)
    body = {"sourceObjects": [{"name": "a"}, {"name": "b"}], "deleteSourceObjects": True}
    client._connection.api_request("POST", f"{gbucket.path}/o/a/compose", data=body)
    assert {b.name: b.download_as_bytes() for b in gbucket.list_blobs()} == {"a": b"ab"}


def test_move(server, client, gbucket):
    blob = gbucket.blob("a/1")
    blob.metadata = {"m": "1"}
    blob.upload_from_string(b"data", content_type="text/x-m")
    moved = gbucket.move_blob(blob, "b/ü", if_source_generation_match=blob.generation)
    assert (moved.metadata, moved.content_type, moved.download_as_bytes()) == ({"m": "1"}, "text/x-m", b"data")
    assert [b.name for b in gbucket.list_blobs()] == ["b/ü"]
    with pytest.raises(exceptions.NotFound):
        gbucket.move_blob(blob, "c")
    gbucket.blob("c").upload_from_string(b"other")
    with pytest.raises(exceptions.PreconditionFailed):
        gbucket.move_blob(moved, "c", if_generation_match=0)
    with pytest.raises(exceptions.PreconditionFailed):
        gbucket.move_blob(moved, "d", if_source_generation_match=1)
    for target in ("b/ü", "b/ü/x"):
        with pytest.raises(exceptions.GoogleAPICallError):
            gbucket.move_blob(moved, target)
    assert gbucket.blob("b/ü").download_as_bytes() == b"data"


def sign(server, blob, method, minutes=5, **options):
    options = {"version": "v4", "api_access_endpoint": server.gcs_url, **options}
    return blob.generate_signed_url(expiration=timedelta(minutes=minutes), method=method, **options)


@pytest.mark.parametrize("version", ["v2", "v4"])
def test_signed_urls(server, gbucket, version):
    name = "d é/a+b&c=(1)'~*!.txt"
    blob = gbucket.blob(name)
    headers = {"x-goog-meta-m": "1  2"}
    url = sign(server, blob, "PUT", version=version, content_type="text/x-s", headers=headers)
    answer = requests.put(url, data=b"data", headers={"Content-Type": "text/x-s", **headers})
    assert answer.status_code == 200, answer.text
    blob = gbucket.get_blob(name)
    assert (blob.content_type, blob.md5_hash) == ("text/x-s", "jXd/OF09/siBXSD3SWAm3A==")
    assert blob.generation == int(answer.headers["x-goog-generation"])
    url = sign(server, blob, "GET", version=version, response_disposition="attachment; filename=x y", response_type="a/b")
    answer = requests.get(url, headers={"Range": "bytes=1-2"})
    assert (answer.status_code, answer.content) == (206, b"at")
    assert (answer.headers["Content-Disposition"], answer.headers["Content-Type"]) == ("attachment; filename=x y", "a/b")
    assert requests.put(url, data=b"x").status_code == 403
    assert requests.get(url.replace("a%2Bb", "a%2Bc")).status_code == 403
    assert requests.head(sign(server, blob, "HEAD", version=version)).status_code == 200
    url = sign(server, blob, "DELETE", version=version)
    assert requests.delete(url).status_code == 204
    assert requests.delete(url).status_code == 404


@pytest.mark.parametrize("version", ["v2", "v4"])
def test_signed_url_that_starts_a_resumable_upload(server, gbucket, version):
    url = sign(server, gbucket.blob("big"), "RESUMABLE", version=version, content_type="text/x-r")
    headers = {"Content-Type": "text/x-r", "x-goog-resumable": "start"}
    answer = requests.post(url, headers=headers)
    assert answer.status_code == 201, answer.text
    assert requests.put(answer.headers["Location"], data=b"data").status_code == 200
    blob = gbucket.get_blob("big")
    assert (blob.content_type, blob.download_as_bytes()) == ("text/x-r", b"data")


@pytest.mark.parametrize("version", ["v2", "v4"])
def test_signed_urls_give_no_more_than_was_signed(server, client, version):
    bucket = client.create_bucket(f"signed-{version}")
    bucket.blob("k").upload_from_string(b"data")
    url = sign(server, bucket.blob("k"), "GET", version=version)
    assert requests.get(url).content == b"data"
    changed = url.replace("Signature=", "Signature=00")
    extra = {"x-goog-meta-a": "1"}
    for answer in (requests.get(changed), requests.get(url, headers=extra),
                   requests.get(f"{url}&GoogleAccessId=x&X-Goog-Credential=x")):
        assert answer.status_code == 403, answer.text
    # Valid for one second, and then for a time that only a forger would ask for.
    short = bucket.blob("k").generate_signed_url(
        version=version, method="GET", expiration=timedelta(seconds=1), api_access_endpoint=server.gcs_url)
    time.sleep(2.1)
    assert requests.get(short).status_code == 403
    # The permissions are those of the user who signed.
    reader = server.gcs("reader").bucket(bucket.name)
    assert requests.get(sign(server, reader.blob("k"), "GET", version=version)).status_code == 200
    for method in ("PUT", "DELETE"):
        assert requests.request(method, sign(server, reader.blob("k"), method, version=version)).status_code == 403
    key = server.gcs_key()
    owner = storage.Client.from_service_account_info(key, client_options={"api_endpoint": server.gcs_url})
    url = sign(server, owner.bucket(bucket.name).blob("k"), "GET", version=version)
    assert requests.get(url).status_code == 200
    (server.data / ".shelfgate/gcs-keys" / f"{key['private_key_id']}.json").unlink()
    assert requests.get(url).status_code == 403


def test_signed_url_of_the_node_sdk(server, gbucket):
    """It signs the host without the port, and fractions of a second."""
    gbucket.blob("k").upload_from_string(b"data")
    key = server.gcs_key()
    now = datetime.now(timezone.utc)
    scope = f"{now:%Y%m%d}/auto/storage/goog4_request"
    path = f"/{gbucket.name}/k"
    query = "&".join(f"{name}={quote(value, safe='')}" for name, value in {
        "X-Goog-Algorithm": "GOOG4-RSA-SHA256", "X-Goog-Credential": f"{key['client_email']}/{scope}",
        "X-Goog-Date": f"{now:%Y%m%dT%H%M%SZ}", "X-Goog-Expires": "299.987", "X-Goog-SignedHeaders": "host"}.items())
    request = f"GET\n{path}\n{query}\nhost:127.0.0.1\n\nhost\nUNSIGNED-PAYLOAD"
    text = f"GOOG4-RSA-SHA256\n{now:%Y%m%dT%H%M%SZ}\n{scope}\n{hashlib.sha256(request.encode()).hexdigest()}"
    signature = crypt.RSASigner.from_string(key["private_key"]).sign(text).hex()
    answer = requests.get(f"{server.gcs_url}{path}?{query}&X-Goog-Signature={signature}")
    assert (answer.status_code, answer.content) == (200, b"data")


def test_xml_upload_of_compressed_data(server, client, gbucket):
    url, packed = f"{server.gcs_url}/{gbucket.name}/k", gzip.compress(b"data")
    encoding = {"Content-Encoding": "gzip"}
    session = client._http.post(url, headers={"x-goog-resumable": "start", **encoding}).headers["Location"]
    assert client._http.put(session, data=packed, headers=encoding).status_code == 200
    assert (server.data / gbucket.name / "k").read_bytes() == packed
    assert gbucket.get_blob("k").content_encoding == "gzip"
    # Only the JSON API has a parameter for this. V2 URLs do not cover it.
    assert client._http.put(f"{url}?contentEncoding=gzip", data=b"x").status_code == 200
    assert gbucket.get_blob("k").content_encoding is None


def test_xml_upload(server, client, gbucket):
    url = f"{server.gcs_url}/{gbucket.name}/d/k"
    packed = gzip.compress(b"data")
    headers = {"Content-Encoding": "gzip", "Content-Type": "text/x-x", "Cache-Control": "no-cache",
               "x-goog-if-generation-match": "0"}
    answer = client._http.put(url, data=packed, headers=headers)
    assert answer.status_code == 200, answer.text
    blob = gbucket.get_blob("d/k")
    # Here the header describes the object, unlike in the JSON API.
    assert (blob.content_encoding, blob.cache_control, blob.size) == ("gzip", "no-cache", len(packed))
    assert client._http.put(url, data=packed, headers=headers).status_code == 412
    for header, value, status in (("x-goog-hash", "crc32c=AAAAAA==", 400), ("Content-MD5", "AAAAAAAAAAAAAAAAAAAAAA==", 400),
                                  ("x-goog-copy-source", "/a/b", 400), ("x-goog-encryption-key", "x", 400),
                                  ("x-goog-custom-time", "x", 400)):
        assert client._http.put(url, data=b"x", headers={header: value}).status_code == status, header
    for query in ("acl", "tagging", "uploads", "partNumber=1&uploadId=x"):
        assert client._http.put(f"{url}?{query}", data=b"x").status_code == 400, query
        assert client._http.get(f"{url}?{query}").status_code == 400, query
    assert requests.put(url, data=b"x").status_code == 401
    assert gbucket.get_blob("d/k").size == len(packed)
    assert client._http.delete(url).status_code == 204
