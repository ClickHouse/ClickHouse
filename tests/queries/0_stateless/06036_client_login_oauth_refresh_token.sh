#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the client in the fast test build is compiled without OAuth support, so --login does nothing there.

# `clickhouse client --login` logs in with the OAuth 2.0 device authorization grant and asks for the scope
# `offline_access` by default (docs/concepts/features/connect-to-clickhouse/native-tools/clickhouse-client.mdx,
# rows `--login` and `--oauth-scope`), so the provider hands out a refresh token. An access token about to expire
# is exchanged at the token endpoint with `grant_type=refresh_token` and the refresh token last issued (RFC 6749,
# section 6) and the connection is made again; a refusal (section 5.2) is reported as NETWORK_ERROR.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$DIR/bin"
printf '#!/bin/sh\nexit 0\n' > "$DIR/bin/xdg-open"
chmod +x "$DIR/bin/xdg-open"
mkfifo "$DIR/ports"

openssl req -newkey rsa:2048 -nodes -keyout "$DIR/key.pem" -x509 -days 1 -out "$DIR/cert.pem" \
    -subj "/CN=localhost" > /dev/null 2>&1

# The test server has no JWT authentication configured and would refuse the login, so the handshake of
# `helpers/fake_native_server` stands in and the token of each connection is read from its Hello.
cat > "$DIR/mock.py" <<'EOF'
import http.server, json, socket, ssl, sys, threading
from urllib.parse import parse_qs

d = sys.argv[1]
sys.path.insert(0, sys.argv[2])
from fake_native_server import serverHello  # noqa: E402

log = open(d + "/log", "w", buffering=1)


class IdP(http.server.BaseHTTPRequestHandler):
    """The identity provider: a device login, then one refresh that works and one that is refused."""
    issued = "rt1"

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        body = parse_qs(self.rfile.read(int(self.headers.get("Content-Length", 0))).decode())
        if self.path == "/device":
            # `interval` 1 is the smallest the client accepts, and the first poll is answered right away.
            return self.reply(200, {"device_code": "dc", "user_code": "UC", "expires_in": 60, "interval": 1,
                                    "verification_uri": "https://localhost/verify"})
        # The poll and the refresh are told apart by their grant type; a request without the client id, the device
        # code or the refresh token last issued is refused, so only a well formed refresh grant (RFC 6749, section
        # 6) reaches a refreshed token, and the refresh token rotates. No token has an `exp` claim, so all expire.
        grant = body.get("grant_type", [""])[0]
        want = {"urn:ietf:params:oauth:grant-type:device_code": {"client_id": ["test"], "device_code": ["dc"]},
                "refresh_token": {"client_id": ["test"], "refresh_token": [IdP.issued]}}.get(grant)
        if want is None or any(body.get(k) != v for k, v in want.items()):
            log.write("rejected " + grant + " " + str(sorted(body)) + "\n")
            return self.reply(400, {"error": "invalid_request"})
        if grant != "refresh_token":
            return self.reply(200, {"access_token": "tok-device", "refresh_token": IdP.issued})
        if IdP.issued == "rt1":
            IdP.issued = "rt2"
            log.write("refresh rt1 -> tok-refreshed\n")
            return self.reply(200, {"access_token": "tok-refreshed", "refresh_token": "rt2"})
        log.write("refresh rt2 -> refused\n")
        return self.reply(400, {"error": "invalid_grant"})


def accept(listener):
    """Completes the handshake only: the Hello of the client names the token it logged in with."""
    while True:
        connection, _ = listener.accept()
        hello, token = b"", None
        while token is None and (data := connection.recv(65536)):  # `recv` keeps no message boundaries
            hello += data
            token = next((t for t in ("tok-refreshed", "tok-device") if t.encode() in hello), None)
        if token:
            log.write("hello " + token + "\n")
            connection.sendall(serverHello())
            threading.Thread(target=serve, args=(connection,), daemon=True).start()


def serve(connection):
    """The bytes are buffered until a whole packet is there, because `recv` can split one."""
    buf = b""
    with connection:
        for chunk in iter(lambda: connection.recv(65536), b""):
            buf += chunk
            if b"SELECT" in buf or buf == bytes([4]):  # EndOfStream for a query, Pong for a Ping
                connection.sendall(bytes([5]) if b"SELECT" in buf else bytes([4]))
                buf = b""


idp = http.server.HTTPServer(("127.0.0.1", 0), IdP)
context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain(d + "/cert.pem", d + "/key.pem")
idp.socket = context.wrap_socket(idp.socket, server_side=True)
native = socket.create_server(("127.0.0.1", 0))
print(idp.server_address[1], native.getsockname()[1], flush=True)
threading.Thread(target=accept, args=(native,), daemon=True).start()
idp.serve_forever()
EOF

python3 "$DIR/mock.py" "$DIR" "$CUR_DIR/helpers" > "$DIR/ports" 2>/dev/null &
MOCK_PID=$!
trap '{ kill $MOCK_PID; wait $MOCK_PID; } 2>/dev/null; rm -rf "$DIR"' EXIT
read -r IDP_PORT NATIVE_PORT < "$DIR/ports"

# The first query refreshes the expired device token with `rt1`; the second one's refresh with `rt2` is refused.
PATH="$DIR/bin:$PATH" $CLICKHOUSE_CLIENT_BINARY --host 127.0.0.1 --port "$NATIVE_PORT" \
    --login --oauth-client-id test --accept-invalid-certificate \
    --oauth-device-uri "https://127.0.0.1:$IDP_PORT/device" --oauth-token-uri "https://127.0.0.1:$IDP_PORT/token" \
    -q "SELECT 1; SELECT 2" 2>&1 | grep -o -m1 -F NETWORK_ERROR > "$DIR/code"

cat "$DIR/log" "$DIR/code"
