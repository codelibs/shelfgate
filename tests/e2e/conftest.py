"""Runs the real server and drives it with real clients.

SHELFGATE_BIN        binary to test (default: target/debug/shelfgate)
REQUIRE_TOOLS=1      fail instead of skipping when aws, rclone or restic is missing
"""

import json
import os
import shutil
import signal
import socket
import subprocess
import time
from pathlib import Path

import boto3
import pytest
import requests
from botocore.config import Config
from google.cloud import storage as gcs

ROOT = Path(__file__).parents[2]
BINARY = os.environ.get("SHELFGATE_BIN", str(ROOT / "target/debug/shelfgate"))
ADMIN = ("admin", "admin-secret")

USERS = """
[[users]]
access_key = "reader"
secret_key = "reader-secret"
access = "read"
buckets = { private = "none", inbox = "write" }

[[users]]
access_key = "operator"
secret_key = "operator-secret"
access = "write"
buckets = { private = "none" }

[anonymous]
buckets = { public = "read" }

[cors]
origins = ["https://app.example"]
"""


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    def __init__(self, base: Path):
        self.base = base
        self.data = base / "data"
        self.data.mkdir()
        self.config = base / "shelfgate.toml"
        self.config.write_text(USERS)
        self.s3_port, self.gcs_port, self.metrics_port = free_port(), free_port(), free_port()
        self.s3_url = f"http://127.0.0.1:{self.s3_port}"
        self.gcs_url = f"http://127.0.0.1:{self.gcs_port}"
        self.metrics_url = f"http://127.0.0.1:{self.metrics_port}"
        self.log = base / "server.log"
        self.env = {
            **os.environ,
            "SHELFGATE_DATA_DIR": str(self.data),
            "SHELFGATE_ACCESS_KEY": ADMIN[0],
            "SHELFGATE_SECRET_KEY": ADMIN[1],
            "SHELFGATE_CONFIG": str(self.config),
            "SHELFGATE_S3_ADDR": f"127.0.0.1:{self.s3_port}",
            "SHELFGATE_GCS_ADDR": f"127.0.0.1:{self.gcs_port}",
            "SHELFGATE_METRICS_ADDR": f"127.0.0.1:{self.metrics_port}",
            "SHELFGATE_DOMAIN": "s3.localhost",
        }
        self.start()

    def start(self):
        with self.log.open("a") as log:
            self.process = subprocess.Popen([BINARY], env=self.env, stderr=log)
        for _ in range(100):
            try:
                if requests.get(f"{self.s3_url}/healthz", timeout=1).ok:
                    return
            except requests.ConnectionError:
                pass
            assert self.process.poll() is None, self.log.read_text()
            time.sleep(0.05)
        raise AssertionError("the server did not start")

    def stop(self, sig=signal.SIGTERM):
        self.process.send_signal(sig)
        return self.process.wait(30)

    def cli(self, *args):
        return subprocess.run([BINARY, *args], env=self.env, capture_output=True, text=True, timeout=60)

    def s3(self, user=ADMIN, **config):
        config = {"signature_version": "s3v4", "s3": {"addressing_style": "path"}, "retries": {"max_attempts": 1}, **config}
        return boto3.client(
            "s3",
            endpoint_url=self.s3_url,
            aws_access_key_id=user[0],
            aws_secret_access_key=user[1],
            region_name="us-east-1",
            config=Config(**config),
        )

    def gcs_key(self, user="admin"):
        result = self.cli("gcs-key", "--user", user, "--endpoint", self.gcs_url)
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    def gcs(self, user="admin"):
        return gcs.Client.from_service_account_info(
            self.gcs_key(user), client_options={"api_endpoint": self.gcs_url}
        )


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    server = Server(tmp_path_factory.mktemp("shelfgate"))
    yield server
    assert server.stop() == 0, server.log.read_text()[-2000:]


@pytest.fixture(scope="module")
def s3(server):
    return server.s3()


@pytest.fixture
def bucket(s3, request):
    name = "t-" + request.node.name.lower().translate({ord(c): "-" for c in "_[]/."})[:50].strip("-")
    s3.create_bucket(Bucket=name)
    return name


@pytest.fixture
def tool():
    def find(name):
        path = shutil.which(name)
        if path is None:
            if os.environ.get("REQUIRE_TOOLS"):
                pytest.fail(f"{name} is not installed")
            pytest.skip(f"{name} is not installed")
        return path

    return find
