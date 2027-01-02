#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: starts a python mock HTTP server and reads it with the `url` table function.

# `urlCredentials` (src/Common/maskSensitiveQueryParameters.h:42) returns the credentials of a URL's query string
# "each as sent and percent-decoded, so that a text echoing them back can be scrubbed". For the presigned-URL
# parameters `X-Amz-Credential` and `X-Goog-Credential` the value is `<access key id>/<scope>`, and only the key id
# is a secret: src/Common/maskSensitiveQueryParameters.cpp:246 states that "the scope is not a secret, and the key
# id is echoed on its own". The key id ends at the first '/' or at its escape "%2F", so an escape inside the key id
# itself (`%3A` for ':', `%2B` for '+') must not end it, and a value without a scope is a key id on its own.
# A server that refuses a request can echo those credentials back; `HTTPException::makeExceptionMessage` scrubs
# exactly those strings out of the reason phrase and the body (src/IO/HTTPCommon.cpp:204), "keeping the rest - a
# useful diagnostic that does not carry a credential".
# This test points `url` at a mock answering 403 with a body that names both key ids, in both forms, next to the
# scope, and checks which of them survive in the error the user sees.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The mock binds a free port itself and reports it through a pipe, so that no other test can take the port meanwhile:
# choosing the port in one process and binding it in another leaves a window in which a parallel test binds it first.
PORT_PIPE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_PIPE"
mkfifo "$PORT_PIPE"

python3 - > "$PORT_PIPE" <<'EOF' &
from http.server import HTTPServer, BaseHTTPRequestHandler

# The AWS key id as sent and percent-decoded, then its scope, then the GCS key id.
BODY = (b'AccessDenied: key AK%3AEY%2BID (AK:EY+ID) may not sign in scope '
        b'20261220/us-east-1/s3/aws4_request; GOOGKEYIDVALUE is not a known account')

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == '/ready':
            self.send_response(200)
            self.send_header('Content-Length', '0')
            self.end_headers()
            return
        self.send_response(403, 'Forbidden')
        self.send_header('Content-Length', str(len(BODY)))
        self.end_headers()
        self.wfile.write(BODY)

    def log_message(self, *args):
        pass

server = HTTPServer(('127.0.0.1', 0), Handler)
# The port is announced only once it is bound, so the reader below cannot be told a port the mock does not hold.
print(server.server_address[1], flush=True)
server.serve_forever()
EOF
HTTP_PID=$!

trap 'kill $HTTP_PID 2>/dev/null; rm -f "$PORT_PIPE"' EXIT

read -r -t 60 HTTP_PORT < "$PORT_PIPE"

${CLICKHOUSE_CURL} --retry 30 --retry-connrefused -o /dev/null "http://127.0.0.1:${HTTP_PORT}/ready"

# In `x-amz-credential` the key id carries its ':' as `%3A` and its '+' as `%2B`, and an escaped '/' separates it
# from the scope. A percent escape is case-insensitive (RFC 3986, 2.1), so that separator is written `%2f` here.
# The `x-goog-credential` value needs no escape and has no scope, so the key id is the whole value.
URI="http://127.0.0.1:${HTTP_PORT}/data?x-amz-credential=AK%3AEY%2BID%2f20261220%2Fus-east-1%2Fs3%2Faws4_request&x-goog-credential=GOOGKEYIDVALUE"

MESSAGE=$(${CLICKHOUSE_CLIENT} --query "SELECT * FROM url('${URI}', JSONEachRow, 'x Int32')" 2>&1)

# Whether a string reaches the user at all. The error is reported once by the client and, when the client asks the
# server for its log, a second time by `executeQuery`, so only the presence of a string is well defined, not a count.
present() { if echo "${MESSAGE}" | grep -q -F "$1"; then echo yes; else echo no; fi; }

# The refusal reaches the user as the error code of a remote failure, not as a parsing or a network error.
echo "${MESSAGE}" | grep -o -F 'RECEIVED_ERROR_FROM_REMOTE_IO_SERVER' | head -n 1

# The scope is not a secret: it stays readable, so the user can tell which scope refused the request. It also shows
# that the echo in the body did arrive, which is what makes the answers below meaningful.
echo "amz scope: $(present 'us-east-1/s3/aws4_request')"

# The key id is hidden in the form it was sent in, in its percent-decoded form, and when it needs no decoding.
# Asking only for the whole key id would accept a partial scrub: a key id whose end is found at its own first escape
# instead of at the separator leaves the rest of it in the message (`[HIDDEN]%3AEY%2BID`), and the whole string is
# then absent while the secret is not. Each half of the key id is therefore asked for on its own as well, in both
# forms, and none of them may reach the user.
echo "amz key id as sent: $(present 'AK%3AEY%2BID')"
echo "amz key id as sent, first half: $(present 'AK%3A')"
echo "amz key id as sent, second half: $(present 'EY%2BID')"
echo "amz key id decoded: $(present 'AK:EY+ID')"
echo "amz key id decoded, first half: $(present 'AK:')"
echo "amz key id decoded, second half: $(present 'EY+ID')"
echo "goog key id: $(present 'GOOGKEYIDVALUE')"
echo "goog key id, first half: $(present 'GOOGKEY')"
