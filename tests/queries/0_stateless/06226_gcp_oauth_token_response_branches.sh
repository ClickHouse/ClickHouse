#!/usr/bin/env bash

# `postTokenRequest` (src/IO/GCPOAuth.cpp) exchanges BigQuery OAuth credentials for an access
# token. RFC 6749, section 5.1 defines the successful token response: `access_token` and
# `token_type` are REQUIRED, while `expires_in` is RECOMMENDED, that is optional; the token
# response reference of Google's "Using OAuth 2.0 to Access Google APIs" says the same, and only
# names `Bearer` as the type it issues. The header `src/IO/GCPOAuth.h` documents the other rule
# under test: session creation is retried up to 5 times, and the last error is then rethrown.
# Each case below is a token response that breaks exactly one of those rules, and is rejected
# instead of authenticating; the last one omits only the optional `expires_in`, so it is a valid
# token and the row behind it is read.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# One mock serves every case: `token_url` is the only endpoint argument that keeps a path
# (`base_url` is normalized to scheme and host), so the case name is its last path segment.
# `do_GET` answers the two requests the successful read makes, `tables.get` and `tabledata.list`.
# It binds port 0 and reports the port through a pipe, so copies of the test cannot collide.
# Not `ThreadingHTTPServer`: it looks up the host name of its address, which takes 35 s in the
# Tart VM of the macOS fast test.
PORT_PIPE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_PIPE"
mkfifo "$PORT_PIPE"
python3 - > "$PORT_PIPE" <<'MOCK' &
import json
from http.server import BaseHTTPRequestHandler
from socketserver import ThreadingTCPServer

# case name -> the JSON body the token endpoint answers with, HTTP 200
TOKEN = {
    "no_access_token": {"token_type": "Bearer", "expires_in": 3600},
    "no_token_type": {"access_token": "tok", "expires_in": 3600},
    "wrong_token_type": {"access_token": "tok", "token_type": "Basic", "expires_in": 3600},
    "no_expires_in": {"access_token": "tok", "token_type": "Bearer"},
}
SCHEMA = {"fields": [{"name": "n", "type": "INTEGER", "mode": "NULLABLE"}]}
ROWS = [{"f": [{"v": "7"}]}]


class Handler(BaseHTTPRequestHandler):
    def reply(self, obj):
        body = json.dumps(obj).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.reply(TOKEN[self.path.split("?")[0].strip("/").split("/")[-1]])

    def do_GET(self):
        if self.path.split("?")[0].strip("/").split("/")[-1] == "data":
            return self.reply({"totalRows": str(len(ROWS)), "rows": ROWS})
        self.reply({"type": "TABLE", "numRows": str(len(ROWS)), "schema": SCHEMA})

    def log_message(self, *args):
        pass


server = ThreadingTCPServer(("127.0.0.1", 0), Handler)
server.handle_error = lambda *args: None  # a client that gave up must not write to stderr
print(server.server_address[1], flush=True)
server.serve_forever()
MOCK
MOCK_PID=$!
trap 'kill $MOCK_PID 2>/dev/null; rm -f "$PORT_PIPE"' EXIT
read -r -t 60 PORT < "$PORT_PIPE"
# The refresh token flow is the one that reaches the token endpoint without TLS and without a key.
CRED="client_id = 'id', client_secret = 'secret', refresh_token = 'rt'"
MOCK_URL="http://127.0.0.1:${PORT}"
BQ="base_url = '${MOCK_URL}'"

${CLICKHOUSE_CLIENT} -m <<EOS
-- Nothing listens on port 1, so all five session attempts fail and the last error is rethrown.
SELECT * FROM bigquery('p', 'd', 't', ${CRED}, ${BQ}, token_url = 'http://127.0.0.1:1/token'); -- { serverError POCO_EXCEPTION }

-- 'access_token' is REQUIRED in a token response.
SELECT * FROM bigquery('p', 'd', 't', ${CRED}, ${BQ}, token_url = '${MOCK_URL}/token/no_access_token'); -- { serverError AUTHENTICATION_FAILED }

-- 'token_type' is REQUIRED as well, even next to a usable 'access_token'.
SELECT * FROM bigquery('p', 'd', 't', ${CRED}, ${BQ}, token_url = '${MOCK_URL}/token/no_token_type'); -- { serverError AUTHENTICATION_FAILED }

-- A token type other than 'Bearer' is not the credential this client knows how to send.
SELECT * FROM bigquery('p', 'd', 't', ${CRED}, ${BQ}, token_url = '${MOCK_URL}/token/wrong_token_type'); -- { serverError AUTHENTICATION_FAILED }

-- 'expires_in' is optional, so a response without it is a valid token and the row is read.
SELECT * FROM bigquery('p', 'd', 't', ${CRED}, ${BQ}, token_url = '${MOCK_URL}/token/no_expires_in');
EOS
