import json
import os
import signal
import subprocess
from pathlib import Path

import pytest
import requests


def env(server, tmp_path, **extra):
    return {**os.environ, "AWS_ACCESS_KEY_ID": "admin", "AWS_SECRET_ACCESS_KEY": "admin-secret",
            "AWS_DEFAULT_REGION": "us-east-1", "HOME": str(tmp_path), "AWS_EC2_METADATA_DISABLED": "true", **extra}


def run(command, env):
    result = subprocess.run([str(c) for c in command], env=env, capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout


@pytest.fixture
def tree(tmp_path):
    source = tmp_path / "source"
    (source / "sub/deep").mkdir(parents=True)
    (source / "big.bin").write_bytes(os.urandom(20 * 1024 * 1024))
    for i in range(20):
        (source / f"sub/file {i}.txt").write_text(f"content {i}")
    (source / "sub/deep/ü&+.txt").write_text("odd name")
    return source


def same(a, b):
    return subprocess.run(["diff", "-r", "-x", ".shelfgate.tmp", str(a), str(b)]).returncode == 0


def test_aws_cli(server, bucket, tool, tree, tmp_path):
    aws = [tool("aws"), "--endpoint-url", server.s3_url, "s3"]
    environment = env(server, tmp_path)
    run([*aws, "sync", tree, f"s3://{bucket}/"], environment)
    assert same(tree, server.data / bucket)
    assert "upload" not in run([*aws, "sync", tree, f"s3://{bucket}/"], environment)
    run([*aws, "cp", f"s3://{bucket}/big.bin", f"s3://{bucket}/copy.bin"], environment)
    run([*aws, "sync", f"s3://{bucket}/", tmp_path / "back"], environment)
    (tmp_path / "back/copy.bin").unlink()
    assert same(tree, tmp_path / "back")
    run([*aws, "rm", "--recursive", f"s3://{bucket}/"], environment)
    run([*aws, "rb", f"s3://{bucket}"], environment)


@pytest.mark.parametrize("protocol", ["s3", "gcs"])
def test_rclone(server, bucket, tool, tree, tmp_path, protocol):
    key = tmp_path / "key.json"
    key.write_text(json.dumps(server.gcs_key()))
    config = tmp_path / "rclone.conf"
    config.write_text(
        f"[s3]\ntype=s3\nprovider=Other\nendpoint={server.s3_url}\naccess_key_id=admin\nsecret_access_key=admin-secret\n"
        f"[gcs]\ntype=google cloud storage\nendpoint={server.gcs_url}/storage/v1/\nservice_account_file={key}\n"
        "bucket_policy_only=true\n"
    )
    rclone = [tool("rclone"), "--config", config, "--retries=1"]
    environment = env(server, tmp_path)
    remote = f"{protocol}:{bucket}/backup"
    run([*rclone, "sync", tree, remote], environment)
    assert same(tree, server.data / bucket / "backup")
    run([*rclone, "check", tree, remote], environment)
    assert "0 differences found" in subprocess.run(
        [*map(str, rclone), "check", "--download", str(tree), remote], env=environment, capture_output=True, text=True
    ).stderr
    run([*rclone, "moveto", f"{remote}/big.bin", f"{remote}/moved.bin"], environment)
    run([*rclone, "purge", remote], environment)
    assert not (server.data / bucket / "backup").exists()


def test_restic(server, bucket, tool, tree, tmp_path):
    restic = [tool("restic"), "-r", f"s3:{server.s3_url}/{bucket}/repo", "--no-cache"]
    environment = env(server, tmp_path, RESTIC_PASSWORD="x")
    run([*restic, "init"], environment)
    run([*restic, "backup", tree], environment)
    run([*restic, "check", "--read-data"], environment)
    run([*restic, "restore", "latest", "--target", tmp_path / "restored"], environment)
    assert same(tree, tmp_path / "restored" / tree.relative_to("/"))
    run([*restic, "forget", "--keep-last=1", "--prune"], environment)


def test_health_and_metrics(server, s3, bucket):
    s3.put_object(Bucket=bucket, Key="k", Body=b"x" * 1000)
    for url in (server.s3_url, server.gcs_url, server.metrics_url):
        assert requests.get(f"{url}/healthz").text == "ok\n"
    assert requests.request("BREW", server.s3_url).status_code >= 400
    text = requests.get(f"{server.metrics_url}/metrics").text
    assert 'shelfgate_http_requests_total{method="PUT",protocol="s3",status="200"}' in text
    assert "shelfgate_http_request_duration_seconds_bucket" in text
    assert "BREW" not in text and 'method="other"' in text
    # Not on the ports that are open to clients.
    assert requests.get(f"{server.s3_url}/metrics").status_code == 403


def test_logs(server, s3, bucket):
    url = s3.generate_presigned_url("get_object", {"Bucket": bucket, "Key": "logged"})
    requests.get(url)
    lines = [json.loads(line) for line in server.log.read_text().splitlines()]
    entry = next(line for line in lines if line.get("path") == f"/{bucket}/logged")
    assert (entry["status"], entry["method"], entry["protocol"]) == (404, "GET", "s3")
    assert "Signature" not in server.log.read_text()


def test_debug_logs_have_no_signatures(server, s3, bucket):
    server.stop()
    server.env["SHELFGATE_LOG"] = "trace"
    server.start()
    before = len(server.log.read_text())
    url = s3.generate_presigned_url("get_object", {"Bucket": bucket, "Key": "k"})
    signature = url.split("X-Amz-Signature=")[1][:64]
    wrong = url.replace(signature, "0" * 64)
    assert requests.get(wrong).status_code == 403
    del server.env["SHELFGATE_LOG"]
    server.stop()
    server.start()
    log = server.log.read_text()[before:]
    assert "DEBUG" in log and signature not in log


def test_fsck(server, s3, bucket):
    for key in ("ok", "edited", "gone"):
        s3.put_object(Bucket=bucket, Key=key, Body=b"data")
    root = server.data / bucket
    clean = server.cli("fsck", "--verify")
    assert clean.returncode == 0, clean.stdout + clean.stderr
    (root / "edited").write_text("changed by hand")
    (root / "gone").unlink()
    found = server.cli("fsck")
    assert found.returncode == 1
    assert f"outdated\t{root.resolve()}/edited" in found.stdout and "orphan\t" in found.stdout
    busy = server.cli("fsck", "--repair")
    assert busy.returncode == 2 and "another shelfgate process" in busy.stderr
    assert server.stop() == 0
    try:
        repaired = server.cli("fsck", "--repair", "--verify")
        assert repaired.returncode == 0, repaired.stdout
    finally:
        server.start()
    assert server.cli("fsck", "--verify").returncode == 0
    assert (root / "edited").read_text() == "changed by hand"


def test_objects_survive_a_crash(server, s3, bucket):
    etag = s3.put_object(Bucket=bucket, Key="k", Body=b"data")["ETag"]
    upload = s3.create_multipart_upload(Bucket=bucket, Key="m")["UploadId"]
    part = s3.upload_part(Bucket=bucket, Key="m", UploadId=upload, PartNumber=1, Body=b"part")
    server.stop(signal.SIGKILL)
    server.start()
    assert s3.get_object(Bucket=bucket, Key="k")["ETag"] == etag
    parts = {"Parts": [{"PartNumber": 1, "ETag": part["ETag"]}]}
    s3.complete_multipart_upload(Bucket=bucket, Key="m", UploadId=upload, MultipartUpload=parts)
    assert (server.data / bucket / "m").read_bytes() == b"part"


def test_mistakes_in_the_configuration(server, tmp_path):
    def start(**changes):
        environment = {**server.env, "SHELFGATE_DATA_DIR": str(tmp_path), **changes}
        return subprocess.run([server.process.args[0]], env=environment, capture_output=True, text=True, timeout=10)

    assert "no users" in start(SHELFGATE_ACCESS_KEY="", SHELFGATE_SECRET_KEY="", SHELFGATE_CONFIG="").stderr
    assert "shorter than 8" in start(SHELFGATE_SECRET_KEY="short").stderr
    # The example must not start a server with secrets everybody can read.
    assert "shorter than 8" in start(SHELFGATE_CONFIG=str(Path(__file__).parents[2] / "shelfgate.example.toml")).stderr
    assert "cannot use data directory" in start(SHELFGATE_DATA_DIR="/does/not/exist").stderr
    assert "cannot listen" in start().stderr
    assert server.cli("gcs-key", "--user", "nobody", "--endpoint", "http://x").returncode == 1


def test_cors(server, s3):
    s3.create_bucket(Bucket="cors")
    url = s3.generate_presigned_url("put_object", {"Bucket": "cors", "Key": "k"})
    ask = {"Access-Control-Request-Method": "PUT", "Access-Control-Request-Headers": "authorization,x-amz-meta-a"}
    for target in (url, f"{server.gcs_url}/cors/k", f"{server.gcs_url}/upload/storage/v1/b/cors/o?uploadType=resumable"):
        # A preflight request carries no credentials.
        preflight = requests.options(target, headers={"Origin": "https://app.example", **ask})
        assert preflight.status_code == 200, target
        assert preflight.headers["Access-Control-Allow-Origin"] == "https://app.example"
        assert "PUT" in preflight.headers["Access-Control-Allow-Methods"]
        assert preflight.headers["Access-Control-Allow-Headers"] == "authorization,x-amz-meta-a"
        assert "Access-Control-Allow-Credentials" not in preflight.headers
        other = requests.options(target, headers={"Origin": "https://evil.example", **ask})
        assert other.status_code == 403 and "Access-Control-Allow-Origin" not in other.headers

    put = requests.put(url, data=b"hi", headers={"Origin": "https://app.example"})
    assert put.status_code == 200 and put.headers["Access-Control-Allow-Origin"] == "https://app.example"
    assert put.headers["Access-Control-Expose-Headers"] == "*"
    # Scripts must be able to read errors, too.
    for refused in (f"{server.s3_url}/cors/k", f"{server.gcs_url}/storage/v1/b/cors"):
        response = requests.get(refused, headers={"Origin": "https://app.example"})
        assert response.status_code in (401, 403) and response.headers["Access-Control-Allow-Origin"] == "https://app.example"
        # Caches must not hand a response without the headers to a script.
        assert "Origin" in requests.get(refused).headers["Vary"]
        assert "Access-Control-Allow-Origin" not in requests.get(refused, headers={"Origin": "https://evil.example"}).headers
    assert requests.options(f"{server.gcs_url}/cors/k").status_code not in (200, 403)
