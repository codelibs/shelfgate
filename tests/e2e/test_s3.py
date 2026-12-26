import hashlib
import os
import re
import time

import pytest
import requests
from boto3.s3.transfer import TransferConfig
from botocore.exceptions import ClientError

MB = 1024 * 1024


def error(call, *args, **kwargs):
    with pytest.raises(ClientError) as e:
        call(*args, **kwargs)
    return e.value.response["Error"]["Code"], e.value.response["ResponseMetadata"]["HTTPStatusCode"]


def test_put_get_head_delete(server, s3, bucket):
    put = s3.put_object(
        Bucket=bucket, Key="dir/a b+ü.txt", Body=b"hello", ContentType="text/x-t", CacheControl="no-store",
        ContentDisposition="attachment", ContentLanguage="ja", Metadata={"owner": "me"},
    )
    assert put["ETag"] == f'"{hashlib.md5(b"hello").hexdigest()}"'
    assert (server.data / bucket / "dir/a b+ü.txt").read_bytes() == b"hello"
    for answer in (s3.get_object(Bucket=bucket, Key="dir/a b+ü.txt"), s3.head_object(Bucket=bucket, Key="dir/a b+ü.txt")):
        assert answer["ContentLength"] == 5
        assert answer["ContentType"] == "text/x-t"
        assert answer["CacheControl"] == "no-store"
        assert answer["ContentDisposition"] == "attachment"
        assert answer["ContentLanguage"] == "ja"
        assert answer["Metadata"] == {"owner": "me"}
        assert answer["ETag"] == put["ETag"]
    s3.delete_object(Bucket=bucket, Key="dir/a b+ü.txt")
    s3.delete_object(Bucket=bucket, Key="dir/a b+ü.txt")
    assert list((server.data / bucket).glob("[!.]*")) == []
    assert error(s3.get_object, Bucket=bucket, Key="dir/a b+ü.txt") == ("NoSuchKey", 404)


def test_empty_object(s3, bucket):
    s3.put_object(Bucket=bucket, Key="empty", Body=b"")
    assert s3.get_object(Bucket=bucket, Key="empty")["Body"].read() == b""


def test_buckets(server, s3, bucket):
    assert bucket in [b["Name"] for b in s3.list_buckets()["Buckets"]]
    s3.head_bucket(Bucket=bucket)
    s3.get_bucket_location(Bucket=bucket)
    assert "Status" not in s3.get_bucket_versioning(Bucket=bucket)
    assert error(s3.create_bucket, Bucket=bucket) == ("BucketAlreadyOwnedByYou", 409)
    assert error(s3.create_bucket, Bucket="Bad_Name") == ("InvalidBucketName", 400)
    s3.put_object(Bucket=bucket, Key="x", Body=b"")
    assert error(s3.delete_bucket, Bucket=bucket) == ("BucketNotEmpty", 409)
    s3.delete_object(Bucket=bucket, Key="x")
    s3.delete_bucket(Bucket=bucket)
    assert error(s3.head_bucket, Bucket=bucket)[1] == 404
    assert error(s3.put_object, Bucket=bucket, Key="x", Body=b"") == ("NoSuchBucket", 404)
    assert not (server.data / bucket).exists()


def test_files_placed_by_hand(server, s3, bucket):
    (server.data / bucket / "photos").mkdir()
    (server.data / bucket / "photos/cat.png").write_bytes(b"png")
    listed = s3.list_objects_v2(Bucket=bucket)["Contents"]
    assert [o["Key"] for o in listed] == ["photos/cat.png"]
    head = s3.head_object(Bucket=bucket, Key="photos/cat.png")
    assert head["ContentType"] == "image/png"
    assert head["ETag"] == listed[0]["ETag"]


def test_ranges_and_conditions(s3, bucket):
    etag = s3.put_object(Bucket=bucket, Key="k", Body=b"0123456789")["ETag"]
    part = s3.get_object(Bucket=bucket, Key="k", Range="bytes=2-4")
    assert (part["Body"].read(), part["ContentRange"]) == (b"234", "bytes 2-4/10")
    assert part["ResponseMetadata"]["HTTPStatusCode"] == 206
    assert s3.get_object(Bucket=bucket, Key="k", Range="bytes=-3")["Body"].read() == b"789"
    assert error(s3.get_object, Bucket=bucket, Key="k", Range="bytes=10-") == ("InvalidRange", 416)
    assert error(s3.get_object, Bucket=bucket, Key="k", IfNoneMatch=etag)[1] == 304
    assert error(s3.get_object, Bucket=bucket, Key="k", IfMatch='"x"')[1] == 412
    modified = s3.head_object(Bucket=bucket, Key="k")["LastModified"]
    assert error(s3.get_object, Bucket=bucket, Key="k", IfModifiedSince=modified)[1] == 304
    s3.get_object(Bucket=bucket, Key="k", IfUnmodifiedSince=modified)


def test_conditional_writes(s3, bucket):
    etag = s3.put_object(Bucket=bucket, Key="k", Body=b"1", IfNoneMatch="*")["ETag"]
    assert error(s3.put_object, Bucket=bucket, Key="k", Body=b"2", IfNoneMatch="*") == ("PreconditionFailed", 412)
    assert error(s3.put_object, Bucket=bucket, Key="k", Body=b"2", IfMatch='"x"') == ("PreconditionFailed", 412)
    s3.put_object(Bucket=bucket, Key="k", Body=b"3", IfMatch=etag)
    assert s3.get_object(Bucket=bucket, Key="k")["Body"].read() == b"3"


def test_refused_names(s3, bucket):
    s3.put_object(Bucket=bucket, Key="a", Body=b"")
    assert error(s3.put_object, Bucket=bucket, Key="a/b", Body=b"") == ("ObjectNameConflict", 409)
    for key in ["x//y", "x/../y", ".shelfgate.tmp/x", "n" * 256]:
        assert error(s3.put_object, Bucket=bucket, Key=key, Body=b"")[1] == 400, key
        assert error(s3.head_object, Bucket=bucket, Key=key)[1] == 404, key


@pytest.mark.parametrize("algorithm", ["CRC32", "CRC32C", "CRC64NVME", "SHA1", "SHA256"])
def test_checksums(s3, bucket, algorithm):
    put = s3.put_object(Bucket=bucket, Key="k", Body=b"data", ChecksumAlgorithm=algorithm)
    field = f"Checksum{algorithm}"
    assert put[field]
    wrong = put[field][::-1].lstrip("=")
    wrong += "=" * (-len(wrong) % 4)
    assert error(s3.put_object, Bucket=bucket, Key="k", Body=b"data", **{field: wrong})[1] == 400
    got = s3.get_object(Bucket=bucket, Key="k", ChecksumMode="ENABLED")
    assert got["ChecksumCRC32C"] and got["Body"].read() == b"data"


def test_content_md5(s3, bucket):
    code = error(s3.put_object, Bucket=bucket, Key="k", Body=b"data", ContentMD5="1B2M2Y8AsgTpgAmY7PhCfg==")
    assert code == ("BadDigest", 400)
    assert error(s3.head_object, Bucket=bucket, Key="k")[1] == 404


def test_listing(s3, bucket):
    keys = sorted(["a.txt", "a/1", "a/2", "a/b/3", "b", "z&<ü>\r"])
    for key in keys:
        s3.put_object(Bucket=bucket, Key=key, Body=b"x")
    for operation in ("list_objects", "list_objects_v2"):
        pages = s3.get_paginator(operation).paginate(Bucket=bucket, PaginationConfig={"PageSize": 2})
        assert [o["Key"] for page in pages for o in page.get("Contents", [])] == keys
        page = getattr(s3, operation)(Bucket=bucket, Delimiter="/")
        assert [p["Prefix"] for p in page["CommonPrefixes"]] == ["a/"]
        assert [o["Key"] for o in page["Contents"]] == ["a.txt", "b", "z&<ü>\r"]
    page = s3.list_objects_v2(Bucket=bucket, Prefix="a/", Delimiter="/", MaxKeys=2)
    assert (page["KeyCount"], page["IsTruncated"]) == (2, True)
    assert "Contents" not in s3.list_objects_v2(Bucket=bucket, MaxKeys=0)
    after = s3.list_objects_v2(Bucket=bucket, StartAfter="a/2")
    assert [o["Key"] for o in after["Contents"]] == ["a/b/3", "b", "z&<ü>\r"]


def test_delete_objects(s3, bucket):
    for key in ("a", "b", "c"):
        s3.put_object(Bucket=bucket, Key=key, Body=b"")
    result = s3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": "a"}, {"Key": "b"}, {"Key": "missing"}]})
    assert [d["Key"] for d in result["Deleted"]] == ["a", "b", "missing"]
    assert [o["Key"] for o in s3.list_objects_v2(Bucket=bucket)["Contents"]] == ["c"]


def test_copy(s3, bucket):
    s3.put_object(Bucket=bucket, Key="src/ü", Body=b"data", ContentType="text/x-a", Metadata={"m": "1"})
    source = {"Bucket": bucket, "Key": "src/ü"}
    s3.copy_object(Bucket=bucket, Key="dst", CopySource=source)
    head = s3.head_object(Bucket=bucket, Key="dst")
    assert (head["ContentType"], head["Metadata"]) == ("text/x-a", {"m": "1"})
    s3.copy_object(Bucket=bucket, Key="src/ü", CopySource=source, MetadataDirective="REPLACE", Metadata={"m": "2"})
    assert s3.head_object(Bucket=bucket, Key="src/ü")["Metadata"] == {"m": "2"}
    assert error(s3.copy_object, Bucket=bucket, Key="src/ü", CopySource=source)[1] == 400
    assert error(s3.copy_object, Bucket=bucket, Key="x", CopySource=source, CopySourceIfMatch='"x"')[1] == 412
    assert error(s3.copy_object, Bucket=bucket, Key="x", CopySource={"Bucket": bucket, "Key": "no"})[1] == 404


def test_multipart(server, s3, bucket, tmp_path):
    data = os.urandom(17 * MB + 5)
    source = tmp_path / "big"
    source.write_bytes(data)
    config = TransferConfig(multipart_threshold=5 * MB, multipart_chunksize=5 * MB)
    s3.upload_file(str(source), bucket, "big", Config=config, ExtraArgs={"ContentType": "text/x-big"})
    head = s3.head_object(Bucket=bucket, Key="big")
    assert head["ETag"].endswith('-4"') and head["ContentType"] == "text/x-big"
    assert (server.data / bucket / "big").read_bytes() == data
    part = s3.get_object(Bucket=bucket, Key="big", PartNumber=4)
    assert (part["PartsCount"], part["Body"].read()) == (4, data[15 * MB :])
    s3.copy({"Bucket": bucket, "Key": "big"}, bucket, "copy", Config=config)
    assert (server.data / bucket / "copy").read_bytes() == data
    assert s3.list_multipart_uploads(Bucket=bucket).get("Uploads", []) == []


def test_multipart_by_hand(s3, bucket):
    target = {"Bucket": bucket, "Key": "k"}
    upload = {**target, "UploadId": s3.create_multipart_upload(**target)["UploadId"]}
    etags = [s3.upload_part(**upload, PartNumber=n, Body=body)["ETag"] for n, body in ((1, b"a" * 5 * MB), (2, b"b"))]
    assert [p["PartNumber"] for p in s3.list_parts(**upload)["Parts"]] == [1, 2]
    assert [u["Key"] for u in s3.list_multipart_uploads(Bucket=bucket)["Uploads"]] == ["k"]
    assert error(s3.head_object, **target)[1] == 404

    def complete(*parts):
        parts = [{"PartNumber": n, "ETag": e} for n, e in parts]
        return s3.complete_multipart_upload(**upload, MultipartUpload={"Parts": parts})

    assert error(complete, (1, '"bad"'))[0] == "InvalidPart"
    assert error(complete, (2, etags[1]), (1, etags[0]))[0] == "InvalidPartOrder"
    parts = {"Parts": [{"PartNumber": n, "ETag": e} for n, e in ((1, etags[0]), (2, etags[1]))]}
    for wrong in ({"ChecksumCRC32": "AAAAAA=="}, {"MpuObjectSize": 3}):
        with pytest.raises(ClientError):
            s3.complete_multipart_upload(**upload, MultipartUpload=parts, **wrong)
    assert error(s3.head_object, **target)[1] == 404
    done = complete((1, etags[0]), (2, etags[1]))
    assert complete((1, etags[0]), (2, etags[1]))["ETag"] == done["ETag"], "a repeated request succeeds"
    assert s3.head_object(**target)["ETag"] == done["ETag"]

    upload["UploadId"] = s3.create_multipart_upload(**target)["UploadId"]
    s3.abort_multipart_upload(**upload)
    assert error(s3.upload_part, **upload, PartNumber=1, Body=b"")[0] == "NoSuchUpload"


def test_presigned_urls(s3, bucket):
    put = s3.generate_presigned_url("put_object", {"Bucket": bucket, "Key": "a b"}, ExpiresIn=60)
    assert requests.put(put, data=b"hi").status_code == 200
    get = s3.generate_presigned_url("get_object", {"Bucket": bucket, "Key": "a b"}, ExpiresIn=60)
    assert requests.get(get).content == b"hi"
    assert requests.get(get.replace("a%20b", "c")).status_code == 403
    old = s3.generate_presigned_url("get_object", {"Bucket": bucket, "Key": "a b"}, ExpiresIn=1)
    time.sleep(2.1)
    assert requests.get(old).status_code == 403


def presign_with_query(s3, operation, params, query):
    """The JavaScript SDK moves headers into the query of presigned URLs."""
    def add(request, **_):
        request.url += ("&" if "?" in request.url else "?") + query
    event = f"before-sign.s3.{''.join(word.title() for word in operation.split('_'))}"
    s3.meta.events.register(event, add)
    try:
        url = s3.generate_presigned_url(operation, params)
    finally:
        s3.meta.events.unregister(event, add)
    assert query in url
    return url


def test_presigned_urls_with_metadata_in_the_query(s3, bucket):
    settings = "x-amz-meta-a=1&X-Amz-Meta-Title=%E6%97%A5%20%2B&x-amz-tagging=t%3D1%26u%3Da%2520b&x-amz-sdk-checksum-algorithm=CRC32"
    url = presign_with_query(s3, "put_object", {"Bucket": bucket, "Key": "k"}, settings)
    assert requests.put(url, data=b"hi").status_code == 200
    head = s3.head_object(Bucket=bucket, Key="k")
    assert head["Metadata"]["a"] == "1" and set(head["Metadata"]) == {"a", "title"}
    tags = {t["Key"]: t["Value"] for t in s3.get_object_tagging(Bucket=bucket, Key="k")["TagSet"]}
    assert tags == {"t": "1", "u": "a b"}
    # They are part of what is signed.
    assert requests.put(url.replace("x-amz-meta-a=1", "x-amz-meta-a=2"), data=b"hi").status_code == 403

    url = presign_with_query(s3, "create_multipart_upload", {"Bucket": bucket, "Key": "m"}, "x-amz-meta-a=1&x-amz-tagging=t%3D1")
    upload = re.search("<UploadId>(.+)</UploadId>", requests.post(url).text)[1]
    part = s3.upload_part(Bucket=bucket, Key="m", UploadId=upload, PartNumber=1, Body=b"hi")
    s3.complete_multipart_upload(Bucket=bucket, Key="m", UploadId=upload, MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": part["ETag"]}]})
    assert s3.head_object(Bucket=bucket, Key="m")["Metadata"] == {"a": "1"}
    assert s3.get_object_tagging(Bucket=bucket, Key="m")["TagSet"] == [{"Key": "t", "Value": "1"}]


def test_presigned_urls_with_other_settings_in_the_query(s3, bucket):
    def put(query):
        return requests.put(presign_with_query(s3, "put_object", {"Bucket": bucket, "Key": "k"}, query), data=b"hi").status_code

    for name in ("x-amz-server-side-encryption", "x-amz-object-lock-mode", "x-amz-website-redirect-location", "x-amz-copy-source"):
        assert put(f"{name}=a") == 501, name
    for bad in ("x-amz-meta-=1", "x-amz-meta-a%20b=1", "x-amz-meta-a=1%0A2", "x-amz-tagging=%3D1"):
        assert put(bad) == 400, bad
    s3.put_object(Bucket=bucket, Key="k", Body=b"")
    # Would be lost.
    assert requests.get(presign_with_query(s3, "get_object", {"Bucket": bucket, "Key": "k"}, "x-amz-meta-a=1")).status_code == 501


def test_virtual_hosted_style(server, s3, bucket):
    s3.put_object(Bucket=bucket, Key="healthz", Body=b"object")
    url = s3.generate_presigned_url("get_object", {"Bucket": bucket, "Key": "healthz"})
    assert requests.get(url).content == b"object"
    host = {"Host": f"{bucket}.s3.localhost:{server.s3_port}"}
    # Anonymous, so the bucket is recognized but closed; the health check would say 200.
    assert requests.get(f"{server.s3_url}/healthz", headers=host).status_code == 403
    assert requests.get(f"{server.s3_url}/healthz").text == "ok\n"


def test_authentication(server, bucket):
    assert error(server.s3(("admin", "wrong-secret")).list_buckets) == ("SignatureDoesNotMatch", 403)
    assert error(server.s3(("nobody", "wrong-secret")).list_buckets) == ("InvalidAccessKeyId", 403)
    assert requests.get(f"{server.s3_url}/{bucket}").status_code == 403
    assert requests.get(server.s3_url).status_code == 403


def test_users(server, s3):
    for name in ("shared", "private", "inbox", "public"):
        (server.data / name).mkdir(exist_ok=True)
        s3.put_object(Bucket=name, Key="k", Body=b"v")
    reader = server.s3(("reader", "reader-secret"))
    names = [b["Name"] for b in reader.list_buckets()["Buckets"]]
    assert "private" not in names and {"shared", "inbox"} <= set(names)
    assert reader.get_object(Bucket="shared", Key="k")["Body"].read() == b"v"
    denied = ("AccessDenied", 403)
    assert error(reader.put_object, Bucket="shared", Key="k", Body=b"") == denied
    assert error(reader.delete_object, Bucket="shared", Key="k") == denied
    assert error(reader.delete_objects, Bucket="shared", Delete={"Objects": [{"Key": "k"}]}) == denied
    assert error(reader.create_multipart_upload, Bucket="shared", Key="k") == denied
    assert error(reader.get_object, Bucket="private", Key="k") == denied
    assert error(reader.create_bucket, Bucket="new-bucket") == denied
    assert error(reader.delete_bucket, Bucket="inbox") == denied
    assert error(reader.copy_object, Bucket="inbox", Key="s", CopySource="private/k") == denied
    reader.copy_object(Bucket="inbox", Key="s", CopySource="shared/k")

    assert requests.get(f"{server.s3_url}/public/k").content == b"v"
    assert requests.put(f"{server.s3_url}/public/k", data=b"").status_code == 403
    assert requests.get(f"{server.s3_url}/shared/k").status_code == 403
    assert requests.get(f"{server.s3_url}/public?uploads").status_code == 403
    assert requests.get(f"{server.s3_url}/public/k?response-content-type=text/html").status_code == 400
    signed = {"Bucket": "public", "Key": "k", "ResponseContentType": "text/html"}
    assert requests.get(s3.generate_presigned_url("get_object", signed)).headers["Content-Type"] == "text/html"


def test_deleting_a_bucket_needs_access_to_it(server, s3):
    (server.data / "private").mkdir(exist_ok=True)
    s3.delete_object(Bucket="private", Key="k")
    operator = server.s3(("operator", "operator-secret"))
    assert error(operator.delete_bucket, Bucket="private") == ("AccessDenied", 403)
    operator.create_bucket(Bucket="temporary")
    operator.delete_bucket(Bucket="temporary")


def test_a_refused_name_leaves_other_objects_alone(s3, bucket):
    s3.put_object(Bucket=bucket, Key="album/one", Body=b"1", ContentType="image/x", Metadata={"owner": "me"})
    s3.put_object(Bucket=bucket, Key="album/sub/", Body=b"")
    before = s3.head_object(Bucket=bucket, Key="album/one")
    for extra in ({}, {"IfNoneMatch": "*"}):
        assert error(s3.put_object, Bucket=bucket, Key="album", Body=b"", **extra) == ("ObjectNameConflict", 409)
    after = s3.head_object(Bucket=bucket, Key="album/one")
    assert [after[k] for k in ("ETag", "ContentType", "Metadata")] == \
        [before[k] for k in ("ETag", "ContentType", "Metadata")]
    s3.head_object(Bucket=bucket, Key="album/sub/")


def test_metadata_limit(s3, bucket):
    big = {"a": "x" * 9000}
    assert error(s3.put_object, Bucket=bucket, Key="k", Body=b"", Metadata=big) == ("MetadataTooLarge", 400)


def test_completing_an_upload_twice(server, s3, bucket):
    """A client that lost the connection asks again while the parts are still being joined."""
    target = {"Bucket": bucket, "Key": "k"}
    upload = s3.create_multipart_upload(**target)["UploadId"]
    etag = s3.upload_part(**target, UploadId=upload, PartNumber=1, Body=b"x")["ETag"]
    uploads = server.data / ".shelfgate/uploads"
    complete = {**target, "UploadId": upload, "MultipartUpload": {"Parts": [{"PartNumber": 1, "ETag": etag}]}}
    (uploads / upload).rename(uploads / f"{upload}.completing")
    assert error(s3.complete_multipart_upload, **complete) == ("ServiceUnavailable", 503)
    (uploads / f"{upload}.completing").rename(uploads / upload)
    first = s3.complete_multipart_upload(**complete)
    assert s3.complete_multipart_upload(**complete)["ETag"] == first["ETag"]


def test_other_spellings_of_a_bucket_do_not_bypass_permissions(server, s3):
    (server.data / "private").mkdir(exist_ok=True)
    s3.put_object(Bucket="private", Key="k", Body=b"secret")
    reader = server.s3(("reader", "reader-secret"))
    assert error(reader.get_object, Bucket="private", Key="k")[1] == 403
    assert error(reader.get_object, Bucket="Private", Key="k")[1] == 404


def test_form_uploads_are_refused_unread(server):
    def endless():
        while True:
            yield b"x" * 65536

    with pytest.raises(requests.ConnectionError):
        headers = {"Content-Type": "multipart/form-data; boundary=b"}
        answer = requests.post(f"{server.s3_url}/any", data=endless(), headers=headers, timeout=20)
        assert answer.status_code == 501
        raise requests.ConnectionError("refused")


def tags_of(s3, **target):
    return {t["Key"]: t["Value"] for t in s3.get_object_tagging(**target)["TagSet"]}


def tag_set(tags):
    return {"TagSet": [{"Key": k, "Value": v} for k, v in tags.items()]}


def test_tags(s3, bucket):
    target = {"Bucket": bucket, "Key": "k"}
    s3.put_object(**target, Body=b"data", Metadata={"m": "1"})
    assert tags_of(s3, **target) == {}
    before = s3.head_object(**target)
    assert "TagCount" not in before
    s3.put_object_tagging(**target, Tagging=tag_set({"label": "a b", "部署": "営業 & <部>", "empty": ""}))
    assert tags_of(s3, **target) == {"label": "a b", "部署": "営業 & <部>", "empty": ""}
    assert s3.get_object(**target)["TagCount"] == s3.head_object(**target)["TagCount"] == 3
    after = s3.head_object(**target)
    assert [after[k] for k in ("ETag", "LastModified", "Metadata")] == [before[k] for k in ("ETag", "LastModified", "Metadata")]
    s3.put_object_tagging(**target, Tagging=tag_set({"other": "1"}))
    assert tags_of(s3, **target) == {"other": "1"}
    s3.delete_object_tagging(**target)
    assert tags_of(s3, **target) == {}
    s3.put_object_tagging(**target, Tagging=tag_set({"old": "1"}))
    s3.put_object(**target, Body=b"new")
    assert tags_of(s3, **target) == {}, "a new object starts without tags"
    missing = {"Bucket": bucket, "Key": "missing"}
    assert error(s3.put_object_tagging, **missing, Tagging=tag_set({})) == ("NoSuchKey", 404)
    assert error(s3.delete_object_tagging, **missing) == ("NoSuchKey", 404)


def test_tags_given_with_an_upload(s3, bucket):
    s3.put_object(Bucket=bucket, Key="k", Body=b"", Tagging="a=1&b+c=%E5%96%B6+x")
    tags = {"a": "1", "b c": "営 x"}
    assert tags_of(s3, Bucket=bucket, Key="k") == tags
    source = {"Bucket": bucket, "Key": "k"}
    s3.copy_object(Bucket=bucket, Key="copy", CopySource=source, MetadataDirective="REPLACE", Metadata={"m": "2"})
    assert tags_of(s3, Bucket=bucket, Key="copy") == tags
    s3.copy_object(Bucket=bucket, Key="copy", CopySource=source, TaggingDirective="REPLACE", Tagging="x=y")
    assert tags_of(s3, Bucket=bucket, Key="copy") == {"x": "y"}
    target = {"Bucket": bucket, "Key": "big"}
    upload = s3.create_multipart_upload(**target, Tagging="a=1")["UploadId"]
    etag = s3.upload_part(**target, UploadId=upload, PartNumber=1, Body=b"x")["ETag"]
    s3.complete_multipart_upload(**target, UploadId=upload, MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": etag}]})
    assert tags_of(s3, **target) == {"a": "1"}


def test_tag_limits(s3, bucket):
    target = {"Bucket": bucket, "Key": "k"}
    s3.put_object(**target, Body=b"")
    s3.put_object_tagging(**target, Tagging=tag_set({"あ" * 127 + str(n): "い" * 256 for n in range(10)}))
    for bad in (tag_set({str(n): "" for n in range(11)}), tag_set({"k" * 129: ""}), tag_set({"k": "v" * 257}),
                {"TagSet": [{"Key": "a", "Value": "1"}, {"Key": "a", "Value": "2"}]}):
        assert error(s3.put_object_tagging, **target, Tagging=bad) == ("InvalidTag", 400), bad
    for bad in ("a=1&a=2", "=v", "a=%0A"):
        assert error(s3.put_object, **target, Body=b"", Tagging=bad) == ("InvalidTag", 400), bad
    assert len(tags_of(s3, **target)) == 10


def test_tags_need_write_access(server, s3):
    (server.data / "shared").mkdir(exist_ok=True)
    s3.put_object(Bucket="shared", Key="tagged", Body=b"", Tagging="a=1")
    reader = server.s3(("reader", "reader-secret"))
    assert tags_of(reader, Bucket="shared", Key="tagged") == {"a": "1"}
    denied = ("AccessDenied", 403)
    assert error(reader.put_object_tagging, Bucket="shared", Key="tagged", Tagging=tag_set({})) == denied
    assert error(reader.delete_object_tagging, Bucket="shared", Key="tagged") == denied


def test_unsupported_features_are_refused(s3, bucket):
    target = {"Bucket": bucket, "Key": "k"}
    refused = ("NotImplemented", 501)
    customer_key = {"SSECustomerAlgorithm": "AES256", "SSECustomerKey": "k" * 32}
    later = time.time() + 3600
    for extra in ({"ServerSideEncryption": "AES256"}, {"ObjectLockLegalHoldStatus": "ON"}, {"SSEKMSKeyId": "k"},
                  {"ObjectLockRetainUntilDate": later}, {"WebsiteRedirectLocation": "/x"}):
        assert error(s3.put_object, **target, Body=b"", **extra) == refused, extra
        assert error(s3.create_multipart_upload, **target, **extra) == refused, extra
    s3.put_object(**target, Body=b"data")
    for extra in ({"SSEKMSKeyId": "k"}, {"ObjectLockRetainUntilDate": later}, {"WebsiteRedirectLocation": "/x"}):
        assert error(s3.copy_object, Bucket=bucket, Key="copy", CopySource=f"{bucket}/k", **extra) == refused, extra
    upload = s3.create_multipart_upload(**target)["UploadId"]
    assert error(s3.get_object, **target, **customer_key) == refused
    assert error(s3.head_object, **target, **customer_key)[1] == 501
    assert error(s3.upload_part, **target, UploadId=upload, PartNumber=1, Body=b"", **customer_key) == refused
    tagged = {"Tags": [{"Key": "a", "Value": "b"}]}
    assert error(s3.create_bucket, Bucket="tagged-bucket", CreateBucketConfiguration=tagged) == refused
    assert error(s3.put_bucket_versioning, Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})[1] == 501


def test_deletes_with_conditions_that_do_not_hold(s3, bucket):
    target = {"Bucket": bucket, "Key": "k"}
    s3.put_object(**target, Body=b"data")
    modified = s3.head_object(**target)["LastModified"]
    failed = ("PreconditionFailed", 412)
    assert error(s3.delete_object, **target, IfMatchSize=3) == failed
    assert error(s3.delete_object, **target, IfMatchLastModifiedTime=modified.replace(year=2001)) == failed
    for condition in ({"Size": 3}, {"LastModifiedTime": modified.replace(year=2001)}):
        result = s3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": "k", **condition}]})
        assert result["Errors"][0]["Code"] == "PreconditionFailed"
    s3.head_object(**target)
    s3.delete_object(**target, IfMatchSize=4, IfMatchLastModifiedTime=modified)
    assert error(s3.head_object, **target)[1] == 404
