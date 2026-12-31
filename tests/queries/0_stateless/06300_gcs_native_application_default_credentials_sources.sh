#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the native GCS backend is not in the fast-test build.
#
# With no credential in the query or in the configuration, the native GCS client uses Application Default
# Credentials: the file that `GOOGLE_APPLICATION_CREDENTIALS` names, else the credentials file of `gcloud`
# under `$HOME/.config/gcloud/`, else the metadata server of GCE / GKE (Workload Identity).
#
# A server in a container usually keeps the `HOME` of the user that started it and runs as another one: the
# entrypoint of the official image runs as root and starts the server with `clickhouse su`, so the server has
# `HOME=/root`, a directory that it may not search. Such a server has no `gcloud` configuration, and the
# client has to go on to the metadata server instead of failing with `Cannot open credentials file`.
#
# A fake metadata server, a fake OAuth token endpoint and a fake GCS JSON API share one port here. The
# object that the API serves reads as the source of the token its request was signed with, so every query
# prints the source that authenticated it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BUILT=$(${CLICKHOUSE_LOCAL} -q "SELECT value FROM system.build_options WHERE name = 'USE_GOOGLE_CLOUD'")
if [ "$BUILT" != "1" ]; then
    echo "no credentials file: metadata server"
    echo "HOME that the server may not search: metadata server"
    echo "credentials file of gcloud: gcloud file"
    echo "GOOGLE_APPLICATION_CREDENTIALS names a missing file: Cannot open credentials file"
    exit 0
fi

DIR="$(cd "${CLICKHOUSE_TMP}" && pwd)/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${DIR}"
mkdir -p "${DIR}/empty_home" "${DIR}/gcloud_home/.config/gcloud" "${DIR}/locked/home"

# A plain background job writing its port into a fifo, as in `06020_gcs_native_read_stream_truncated_download`.
FIFO="${DIR}/port"
mkfifo "${FIFO}"
python3 - > "${FIFO}" 2>/dev/null <<'PY' &
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# The bearer tokens, and what the object reads as for a request signed with each of them.
OBJECT_BY_TOKEN = {"Bearer metadata-server-token": b"metadata server\n", "Bearer gcloud-file-token": b"gcloud file\n"}

def token(value):
    return json.dumps({"access_token": value, "expires_in": 3600, "token_type": "Bearer"}).encode()

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *args):  # the fake services are silent, the test owns stderr
        return
    def reply(self, code, body, content_type="application/json", headers=()):
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        for name, value in headers:
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)
    def do_POST(self):  # the token endpoint that the credentials file of `gcloud` names
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.reply(200, token("gcloud-file-token"))
    def do_GET(self):
        path = self.path.partition("?")[0]
        if path.startswith("/computeMetadata/v1/"):  # the metadata server
            flavor = (("Metadata-Flavor", "Google"),)
            if path.endswith("/token"):
                return self.reply(200, token("metadata-server-token"), headers=flavor)
            if "/instance/service-accounts/" in path:
                return self.reply(200, json.dumps({"email": "default", "scopes": []}).encode(), headers=flavor)
            return self.reply(404, b"", "text/plain", flavor)
        data = OBJECT_BY_TOKEN.get(self.headers.get("Authorization"))
        if data is None:
            return self.reply(401, b'{"error":{"code":401,"message":"no token of a known source"}}')
        if "alt=media" not in self.path:  # /storage/v1/b/bucket/o/source: the metadata of the object
            return self.reply(200, json.dumps({"kind": "storage#object", "name": "source", "bucket": "bucket",
                "generation": "1", "size": str(len(data)), "metageneration": "1", "etag": "etag1",
                "updated": "2020-01-01T00:00:00Z", "contentType": "application/octet-stream"}).encode())
        span = self.headers.get("Range")  # `bytes=<low>-<high>`, or none
        begin, _, end = (span or "bytes=")[6:].partition("-")
        low, high = int(begin or 0), min(len(data), int(end) + 1) if end else len(data)
        headers = [("Content-Range", "bytes %d-%d/%d" % (low, high - 1, len(data)))] if span else []
        self.reply(206 if span else 200, data[low:high], "application/octet-stream", headers)

server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
print(server.server_address[1], flush=True)
server.serve_forever()
PY
FAKE_PID=$!
trap 'kill ${FAKE_PID} 2>/dev/null; wait ${FAKE_PID} 2>/dev/null; chmod 700 "${DIR}/locked" 2>/dev/null; rm -rf "${DIR}"' EXIT
read -r PORT < "${FIFO}"   # blocks until the fake services are bound and have announced their port

cat > "${DIR}/gcloud_home/.config/gcloud/application_default_credentials.json" <<EOF
{"type": "authorized_user", "client_id": "client", "client_secret": "secret", "refresh_token": "refresh",
 "token_uri": "http://127.0.0.1:${PORT}/token"}
EOF

# Only root may search this directory: any other user cannot tell whether a path below it exists.
chmod 000 "${DIR}/locked"

# root may search every directory, so as root the query of that case runs as an unprivileged user, the way
# the entrypoint of the image starts the server. Where such a user cannot run the binary, the case is the
# same as the first one.
AS_SERVER=()
if [ "$(id -u)" = "0" ] && (cd / && "${CLICKHOUSE_BINARY}" su 65534:65534 ${CLICKHOUSE_LOCAL} -q "SELECT 1" > /dev/null 2>&1); then
    AS_SERVER=("${CLICKHOUSE_BINARY}" su 65534:65534)
fi

# Arguments: the environment of the query (`NAME=value`), then `AS_SERVER` if it runs as that user. Prints
# what the query read, or else the reason it failed. The working directory is one that any user may search.
read_object() {
    local out
    out=$(cd / && env -u GOOGLE_APPLICATION_CREDENTIALS GCE_METADATA_ROOT="127.0.0.1:${PORT}" "$@" ${CLICKHOUSE_LOCAL} -q "
        SELECT * FROM gcs('http://127.0.0.1:${PORT}/bucket/source', 'LineAsString', 'source String')
        SETTINGS use_native_gcs = 1" 2> "${DIR}/stderr")
    if [ -n "${out}" ]; then
        echo "${out}"
    else
        grep -o -m 1 'Cannot open credentials file' "${DIR}/stderr" || cat "${DIR}/stderr"
    fi
}

echo "no credentials file: $(read_object HOME="${DIR}/empty_home")"
echo "HOME that the server may not search: $(read_object HOME="${DIR}/locked/home" "${AS_SERVER[@]}")"
echo "credentials file of gcloud: $(read_object HOME="${DIR}/gcloud_home")"
# A file that the variable names is not a guess of the client: it is used, or the request fails.
echo "GOOGLE_APPLICATION_CREDENTIALS names a missing file: $(read_object HOME="${DIR}/empty_home" \
    GOOGLE_APPLICATION_CREDENTIALS="${DIR}/missing.json")"
