#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: `DataLakeCatalog` requires the USE_AVRO and USE_PARQUET build options.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

DB="${CLICKHOUSE_DATABASE}_biglake_vended"
PORT_FILE=$(mktemp "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port.XXXXXX")

# The caller token authenticates catalog requests. The storage endpoint accepts only the vended token.
python3 - "$PORT_FILE" <<'PY' &
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

location = "gs://bucket/table"
metadata_key = "bucket/table/metadata/v1.metadata.json"
metadata = {
    "format-version": 2,
    "table-uuid": "11111111-2222-3333-4444-555555555555",
    "location": location,
    "last-sequence-number": 0,
    "last-updated-ms": 0,
    "last-column-id": 1,
    "schemas": [{"type": "struct", "schema-id": 0, "fields": [
        {"id": 1, "name": "id", "required": True, "type": "long"},
    ]}],
    "current-schema-id": 0,
    "partition-specs": [{"spec-id": 0, "fields": []}],
    "default-spec-id": 0,
    "last-partition-id": 999,
    "properties": {},
    "current-snapshot-id": -1,
    "refs": {},
    "snapshots": [],
    "snapshot-log": [],
    "metadata-log": [],
    "sort-orders": [{"order-id": 0, "fields": []}],
    "default-sort-order-id": 0,
}


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body, content_type="application/json"):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("ETag", '"test-etag"')
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def do_GET(self):
        path = urlsplit(self.path).path
        auth = self.headers.get("Authorization")
        if path == "/metadata-read":
            return self.reply(200, b"metadata read\n" if self.server.metadata_read else b"metadata not read\n", "text/plain")
        if path == f"/{metadata_key}":
            if auth != "Bearer vended-token":
                return self.reply(403, b"<Error><Code>AccessDenied</Code></Error>", "application/xml")
            if self.command == "GET":
                self.server.metadata_read = True
            return self.reply(200, json.dumps(metadata).encode())
        if auth != "Bearer catalog-token":
            return self.reply(401, b"{}")
        if path == "/v1/config":
            return self.reply(200, b'{"defaults":{},"overrides":{}}')
        if path == "/v1/namespaces/ns/tables/t":
            response = {"metadata-location": f"gs://{metadata_key}", "metadata": metadata}
            if self.headers.get("X-Iceberg-Access-Delegation") == "vended-credentials":
                response["storage-credentials"] = [{
                    "prefix": f"{location}/",
                    "config": {"gcs.oauth2.token": "vended-token"},
                }]
            return self.reply(200, json.dumps(response).encode())
        return self.reply(404, b"{}")

    do_HEAD = do_GET

    def do_POST(self):
        if self.path != "/token":
            return self.reply(404, b"{}")
        self.rfile.read(int(self.headers["Content-Length"]))
        self.reply(200, b'{"access_token":"catalog-token","expires_in":3600,"token_type":"Bearer"}')

    def log_message(self, *args):
        pass


server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
server.metadata_read = False
with open(sys.argv[1], "w") as port_file:
    print(server.server_address[1], file=port_file)
server.serve_forever()
PY
MOCK_PID=$!

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${DB} SYNC" >/dev/null 2>&1 || true
    kill "$MOCK_PID" 2>/dev/null || true
    wait "$MOCK_PID" 2>/dev/null || true
    rm -f "$PORT_FILE"
}
trap cleanup EXIT

for _ in {1..100}; do
    [ -s "$PORT_FILE" ] && break
    kill -0 "$MOCK_PID"
    sleep 0.1
done
read -r PORT < "$PORT_FILE"

# Use a throwaway key and a local token endpoint to exercise the BigLake OAuth path.
KEY=$(python3 - "$PORT" <<'PY'
import json
import subprocess
import sys

private_key = subprocess.check_output(
    ["openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048"],
    stderr=subprocess.DEVNULL, text=True,
)
key = json.dumps({
    "type": "service_account",
    "client_email": "tester@example-project.iam.gserviceaccount.com",
    "private_key": private_key,
    "token_uri": f"http://127.0.0.1:{sys.argv[1]}/token",
})
print(key.replace("\\", "\\\\").replace("'", "\\'"))
PY
)

${CLICKHOUSE_CLIENT} --allow_database_iceberg=1 --query "
    CREATE DATABASE ${DB} ENGINE = DataLakeCatalog('http://127.0.0.1:${PORT}')
    SETTINGS catalog_type = 'biglake', warehouse = 'gs://bucket', vended_credentials = 1,
             google_project_id = 'test-project', google_service_account_key = '${KEY}',
             storage_endpoint = 'http://127.0.0.1:${PORT}'"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${DB}.\`ns.t\`"
${CLICKHOUSE_CURL} "http://127.0.0.1:${PORT}/metadata-read"
