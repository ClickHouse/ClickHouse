#!/usr/bin/env bash

# RFC 6749, section 5.1: the value of `token_type` in an OAuth token response is case insensitive.
# `postTokenRequest` (src/IO/GCPOAuth.cpp) must accept `bearer` and `BEARER` as well as `Bearer`,
# and must keep rejecting any other type. The mock below is both the token endpoint (POST /token/<case>)
# and the BigQuery endpoint (GET of `tables.get` and `tabledata.list`), so a returned row proves that
# the token response was accepted.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Not `ThreadingHTTPServer`: it looks up the host name of its address, which takes 35 s in the
# Tart VM of the macOS fast test.
PORT_PIPE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_PIPE"
mkfifo "$PORT_PIPE"
python3 - > "$PORT_PIPE" <<'MOCK' &
import json
from http.server import BaseHTTPRequestHandler
from socketserver import ThreadingTCPServer

# token endpoint path -> value of `token_type` in the response
TOKEN_TYPES = {
    "/token/mixed": "Bearer",
    "/token/lower": "bearer",
    "/token/upper": "BEARER",
    "/token/basic": "Basic",
}


class Handler(BaseHTTPRequestHandler):
    def reply(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        token_type = TOKEN_TYPES.get(self.path.split("?")[0])
        if token_type is None:
            return self.reply(404, {"error": "not_found"})
        self.reply(200, {"access_token": "tok", "token_type": token_type, "expires_in": 3600})

    def do_GET(self):
        parts = self.path.split("?")[0].strip("/").split("/")
        if parts[-1] == "data":
            return self.reply(200, {"totalRows": "1", "rows": [{"f": [{"v": "42"}]}]})
        self.reply(200, {"type": "TABLE", "schema": {"fields": [{"name": "x", "type": "INTEGER", "mode": "NULLABLE"}]}})

    def log_message(self, *args):
        pass


server = ThreadingTCPServer(("127.0.0.1", 0), Handler)
server.handle_error = lambda *args: None  # a client that gave up must not write to stderr
print(server.server_address[1], flush=True)
server.serve_forever()
MOCK
MOCK_PID=$!
# `wait` after `kill`: harvests the exit status of the mock, so that bash does not print
# a `Terminated: 15` job notification to stderr when it reaps it during exit.
trap 'kill $MOCK_PID 2>/dev/null; wait $MOCK_PID 2>/dev/null; rm -f "$PORT_PIPE"' EXIT
read -r -t 60 PORT < "$PORT_PIPE"
ENDPOINT="base_url = 'http://127.0.0.1:${PORT}'"

${CLICKHOUSE_CLIENT} -m <<EOS
-- 'Bearer', the form the Google token endpoint returns: works before and after the fix.
SELECT * FROM bigquery('p', 'd', 't', client_id = 'id', client_secret = 'secret', refresh_token = 'rt',
    ${ENDPOINT}, token_url = 'http://127.0.0.1:${PORT}/token/mixed');

-- 'bearer' and 'BEARER' are the same type per RFC 6749 and must be accepted too.
SELECT * FROM bigquery('p', 'd', 't', client_id = 'id', client_secret = 'secret', refresh_token = 'rt',
    ${ENDPOINT}, token_url = 'http://127.0.0.1:${PORT}/token/lower');
SELECT * FROM bigquery('p', 'd', 't', client_id = 'id', client_secret = 'secret', refresh_token = 'rt',
    ${ENDPOINT}, token_url = 'http://127.0.0.1:${PORT}/token/upper');

-- Any other type is still rejected.
SELECT * FROM bigquery('p', 'd', 't', client_id = 'id', client_secret = 'secret', refresh_token = 'rt',
    ${ENDPOINT}, token_url = 'http://127.0.0.1:${PORT}/token/basic'); -- { serverError AUTHENTICATION_FAILED }
EOS
