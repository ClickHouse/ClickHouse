"""Inject snapshot-commit failures and exercise catalog-vended GCS token renewal."""

import hashlib
import http.client
import json
import socket
import sys
import threading
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit


GCS_TOKEN_A = "catalog-token-a"
GCS_TOKEN_B = "catalog-token-b"
BIGLAKE_TOKEN = "google-service-account-token"


class Proxy(ThreadingHTTPServer):
    def __init__(self, port):
        super().__init__(("0.0.0.0", port), Handler)
        self.target = None
        self.snapshot = None
        self.response_mode = None
        self.readback_mode = None
        self.commit_path = None
        self.attempts = 0
        self.statuses = []
        self.reads = 0
        self.intercepted = threading.Event()
        self.committed = threading.Event()
        self.release = threading.Event()
        self.gcs_credentials = None
        self.gcs_lock = threading.Lock()
        self.gcs_token_expired = threading.Event()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def reply(self, status, body, content_type="application/json", headers=None):
        if self.command == "POST" and self.path == self.server.commit_path:
            self.server.statuses.append(status)
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        content_length = str(len(body))
        for name, value in (headers or {}).items():
            header_name = name.lower()
            if header_name == "content-length" and self.command == "HEAD":
                content_length = value
            if header_name not in {"content-type", "content-length", "connection", "transfer-encoding"}:
                self.send_header(name, value)
        self.send_header("Content-Length", content_length)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def do_GET(self):
        if self.is_gcs_storage_request():
            self.forward_storage()
        elif self.path == "/control/gcs-credentials":
            with self.server.gcs_lock:
                body = json.dumps(self.server.gcs_credentials).encode()
            self.reply(200, body)
        elif self.path == "/control/ready":
            self.reply(200, b"ready", "text/plain")
        elif self.path == "/control/counts":
            self.reply(
                200,
                json.dumps({
                    "attempts": self.server.attempts,
                    "statuses": self.server.statuses,
                    "reads": self.server.reads,
                }).encode(),
            )
        elif self.path in {"/control/committed", "/control/intercepted"}:
            event = self.server.committed if self.path == "/control/committed" else self.server.intercepted
            if not event.wait(timeout=60):
                self.reply(504, b'{"error":"commit did not reach the expected stage"}')
                return
            self.reply(200, json.dumps(self.server.snapshot).encode())
        else:
            self.forward()

    def do_POST(self):
        if self.is_gcs_storage_request():
            self.forward_storage()
        elif self.path == "/token":
            self.read_body()
            self.reply(200, json.dumps({
                "access_token": BIGLAKE_TOKEN,
                "token_type": "Bearer",
                "expires_in": 3600,
            }).encode())
        elif self.path == "/control/gcs-credentials":
            state = json.loads(self.read_body())
            state.update(
                catalog_tokens=[],
                service_account_storage_requests=0,
                refresh_requests=0,
                parts=[],
                data_uploads=[],
                data_file_reads=[],
                storage_after_expiry=[],
            )
            with self.server.gcs_lock:
                self.server.gcs_token_expired.clear()
                self.server.gcs_credentials = state
            self.reply(200, b"{}")
        elif self.path == "/control/arm":
            command = json.loads(self.read_body())
            self.server.target = command["identifier"]
            self.server.response_mode = command["response_mode"]
            self.server.readback_mode = command.get("readback_mode", "normal")
            self.server.commit_path = None
            self.server.snapshot = None
            self.server.attempts = 0
            self.server.statuses = []
            self.server.reads = 0
            self.server.intercepted.clear()
            self.server.committed.clear()
            self.server.release.clear()
            self.reply(200, b"{}")
        elif self.path == "/control/release":
            self.server.release.set()
            self.reply(200, b"{}")
        elif self.path == "/control/reset":
            self.server.commit_path = None
            self.reply(200, b"{}")
        else:
            self.forward()

    def read_body(self):
        return self.rfile.read(int(self.headers.get("Content-Length", "0")))

    def is_gcs_listing(self):
        state = self.server.gcs_credentials
        if not state or state["expire_on"] != "page_cache" or self.command != "GET":
            return False
        url = urlsplit(self.path)
        bucket, prefix = state["storage_prefix"].lstrip("/").split("/", 1)
        return url.path.rstrip("/") == f"/{bucket}" and parse_qs(url.query).get("prefix") == [f"{prefix}data/"]

    def is_gcs_storage_request(self):
        state = self.server.gcs_credentials
        return state is not None and (self.path.startswith(state["storage_prefix"]) or self.is_gcs_listing())

    def forward_storage(self):
        if not self.is_gcs_storage_request():
            self.reply(404, b"")
            return

        body = self.read_body()
        url = urlsplit(self.path)
        scheme, _, token = self.headers.get("Authorization", "").partition(" ")
        if token == BIGLAKE_TOKEN:
            with self.server.gcs_lock:
                self.server.gcs_credentials["service_account_storage_requests"] += 1
        if not scheme and self.command == "GET" and url.path.endswith(".parquet"):
            self.reply(
                403,
                b"<Error><Code>AccessDenied</Code><Message>Anonymous object read denied</Message></Error>",
                "application/xml",
            )
            return
        if not self.is_gcs_listing() and (scheme != "Bearer" or token not in (GCS_TOKEN_A, GCS_TOKEN_B)):
            self.reply(403, b"")
            return

        query = parse_qs(url.query)
        multipart_data = url.path.endswith(".parquet") and "uploadId" in query
        is_part = multipart_data and self.command == "PUT" and "partNumber" in query
        state = self.server.gcs_credentials
        if is_part and state["expire_on"] == "multipart":
            part = {
                "token": token,
                "key": url.path,
                "upload_id": query["uploadId"][0],
                "part_number": query["partNumber"][0],
                "body_sha256": hashlib.sha256(body).hexdigest(),
            }
            with self.server.gcs_lock:
                # Both parts of the same upload must be in flight before either gets a `401`.
                if token == GCS_TOKEN_A and any(
                    previous["token"] == GCS_TOKEN_A
                    and previous["upload_id"] == part["upload_id"]
                    and previous["part_number"] != part["part_number"]
                    for previous in state["parts"]
                ):
                    self.server.gcs_token_expired.set()
                state["parts"].append(part)
            if token == GCS_TOKEN_A and not self.server.gcs_token_expired.wait(timeout=30):
                self.reply(504, b"Second multipart request did not arrive")
                return

        with self.server.gcs_lock:
            if state["expire_on"] == "page_cache" and self.command in ("HEAD", "GET") and url.path.endswith(".parquet"):
                state["data_file_reads"].append({"method": self.command, "path": url.path})
            if state["expire_on"].startswith("read") and self.command == "GET" and url.path.endswith(".parquet"):
                self.server.gcs_token_expired.set()
            if (
                state["expire_on"] == "verification"
                and self.command == "HEAD"
                and token == GCS_TOKEN_A
                and any(upload["path"] == url.path for upload in state["data_uploads"])
            ):
                self.server.gcs_token_expired.set()
            expired = self.server.gcs_token_expired.is_set()
            if expired and not is_part:
                state["storage_after_expiry"].append(
                    {"method": self.command, "path": self.path, "token": token}
                )
            # Iceberg deletes the uncommitted file after aborting the upload. Allow both without another refresh.
            cleanup = (
                self.command == "DELETE"
                and state["refresh_result"] == "catalog_error"
                and any(part["key"] == url.path for part in state["parts"])
            )
        if expired and not cleanup and (token == GCS_TOKEN_A or state["refresh_result"] == "rejected"):
            if self.command == "HEAD":
                # Some storage endpoints return only the status, with no challenge or XML.
                self.reply(401, b"")
                return

            if state["expire_on"] == "read_realm":
                self.reply(401, b"", "application/xml", {"WWW-Authenticate": 'Bearer realm="mock"'})
                return

            expired_token = state["expire_on"] == "read_expired"
            code = "ExpiredToken" if expired_token else "AuthenticationRequired"
            message = "Authentication required." if token == GCS_TOKEN_A else "Refreshed token rejected."
            self.reply(
                400 if expired_token else 401,
                f"<Error><Code>{code}</Code><Message>{message}</Message></Error>".encode(),
                "application/xml",
                headers=None if expired_token else {"WWW-Authenticate": 'Bearer realm="mock", error="invalid_token"'},
            )
            return

        headers = {
            name: value
            for name, value in self.headers.items()
            if name.lower() not in {"authorization", "host", "connection", "transfer-encoding"}
        }
        connection = http.client.HTTPConnection("minio1", 9001, timeout=30)
        try:
            connection.request(self.command, self.path, body, headers)
            response = connection.getresponse()
            if (
                self.command == "PUT"
                and not query
                and url.path.endswith(".parquet")
                and 200 <= response.status < 300
            ):
                with self.server.gcs_lock:
                    state["data_uploads"].append({"path": url.path, "token": token})
            self.reply(
                response.status,
                response.read(),
                response.headers.get("Content-Type", "application/octet-stream"),
                dict(response.getheaders()),
            )
        finally:
            connection.close()

    do_HEAD = do_PUT = do_DELETE = forward_storage

    def forward(self):
        body = self.read_body() if self.command == "POST" else None
        state = self.server.gcs_credentials
        # Both the initial table load and renewal require the service account.
        # `forward_storage` accepts only the distinct tokens vended for the table.
        biglake = state is not None and state["catalog_type"] == "biglake"
        if biglake and self.headers.get("Authorization") != f"Bearer {BIGLAKE_TOKEN}":
            self.reply(403, b'{"error":{"message":"Expected BigLake service account","code":403}}')
            return
        is_vended_table_load = (
            state is not None
            and self.command == "GET"
            and urlsplit(self.path).path.endswith(state["table_path"])
            and self.headers.get("X-Iceberg-Access-Delegation") == "vended-credentials"
        )
        refreshing = False
        if is_vended_table_load:
            with self.server.gcs_lock:
                refreshing = self.server.gcs_token_expired.is_set()
                if refreshing:
                    state["refresh_requests"] += 1
            if refreshing and state["refresh_result"] == "catalog_error":
                self.reply(
                    400,
                    b'{"error":{"message":"Injected catalog refresh failure","type":"BadRequestException","code":400}}',
                )
                return
        readback = (
            self.command == "GET"
            and self.path == self.server.commit_path
            and self.server.release.is_set()
        )
        if readback:
            self.server.reads += 1
        if readback and (
            self.server.readback_mode == "read_error"
            or (self.server.readback_mode == "read_error_once" and self.server.reads == 1)
        ):
            self.reply(
                403,
                b'{"error":{"message":"Injected read-back failure","type":"ForbiddenException","code":403}}',
            )
            return
        snapshot = None
        intercept = False
        if body:
            request = json.loads(body)
            intercept = self.server.target is not None and request.get("identifier") == self.server.target
            if intercept or self.path == self.server.commit_path:
                snapshot = next(
                    (
                        update["snapshot"]
                        for update in request.get("updates", [])
                        if update.get("action") == "add-snapshot"
                    ),
                    None,
                )
                if snapshot is not None:
                    self.server.commit_path = self.path
                    self.server.attempts += 1

        if (
            snapshot is not None
            and not intercept
            and self.server.response_mode in {"replay_reject", "replay_unavailable"}
        ):
            status = 400 if self.server.response_mode == "replay_reject" else 503
            self.reply(
                status,
                json.dumps({
                    "error": {
                        "message": "Injected replay failure",
                        "type": "BadRequestException" if status == 400 else "ServiceUnavailableException",
                        "code": status,
                    }
                }).encode(),
            )
            return

        if snapshot is not None and intercept and self.server.response_mode in {"reject", "unavailable"}:
            self.server.target = None
            self.server.snapshot = snapshot
            self.server.intercepted.set()
            self.server.release.wait(timeout=120)
            if self.server.response_mode == "unavailable":
                self.reply(
                    503,
                    b'{"error":{"message":"Injected error before commit","type":"ServiceUnavailableException","code":503}}',
                )
            else:
                self.reply(
                    400,
                    b'{"error":{"message":"Injected commit rejection","type":"BadRequestException","code":400}}',
                )
            return

        headers = {
            name: value
            for name, value in self.headers.items()
            if name.lower() not in {"host", "connection", "transfer-encoding"}
            and not (biglake and name.lower() == "authorization")
        }
        upstream = urllib.request.Request(
            "http://lakekeeper:8181" + self.path,
            data=body,
            headers=headers,
            method=self.command,
        )
        try:
            response = urllib.request.urlopen(upstream, timeout=30)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            result = response.read()
            status = response.code
            content_type = response.headers.get("Content-Type", "application/json")

        if snapshot is not None and intercept and 200 <= status < 300:
            self.server.target = None
            self.server.snapshot = snapshot
            self.server.commit_path = self.path
            self.server.intercepted.set()
            self.server.committed.set()
            # Keep the successful response pending until the test has read the snapshot.
            self.server.release.wait(timeout=120)
            if self.server.response_mode == "server_error":
                self.reply(
                    503,
                    b'{"error":{"message":"Injected error after commit","type":"ServiceUnavailableException","code":503}}',
                )
                return
            self.close_connection = True
            self.connection.shutdown(socket.SHUT_RDWR)
            self.connection.close()
            return

        if readback and 200 <= status < 300 and self.server.readback_mode in {"missing", "mismatch"}:
            table = json.loads(result)
            snapshots = table["metadata"]["snapshots"]
            snapshot_id = self.server.snapshot["snapshot-id"]
            if self.server.readback_mode == "missing":
                table["metadata"]["snapshots"] = [
                    snapshot for snapshot in snapshots if snapshot["snapshot-id"] != snapshot_id
                ]
            else:
                for snapshot in snapshots:
                    if snapshot["snapshot-id"] == snapshot_id:
                        snapshot["manifest-list"] += ".other"
            result = json.dumps(table).encode()

        if is_vended_table_load and status == 200:
            with self.server.gcs_lock:
                token = GCS_TOKEN_A
                if refreshing:
                    token = "" if state["refresh_result"] == "empty_token" else GCS_TOKEN_B
                state["catalog_tokens"].append(token)
            table = json.loads(result)
            table["config"] = {"gcs.oauth2.token": token}
            result = json.dumps(table).encode()

        self.reply(status, result, content_type)


if __name__ == "__main__":
    Proxy(int(sys.argv[1])).serve_forever()
