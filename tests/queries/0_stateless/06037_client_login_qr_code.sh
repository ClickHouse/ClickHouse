#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the client in the fast test build is compiled without OAuth support, so --login does nothing there.

# `clickhouse client --login` renders the shortcut URL of the device authorization grant as a terminal QR
# code when the `qrencode` tool is available (RFC 8628 Section 3.3.1; docs/en/interfaces/cli.md, "OAuth 2.0
# device authorization grant"). The tool is asked to encode the `verification_uri_complete` the identity
# provider returned, and whatever it renders is relayed to the user. When the tool is not installed, no QR
# block is printed and the rest of the flow is unchanged: the user code and the shortcut URL still appear.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
# Two private PATH directories, so neither case depends on what the image happens to have installed:
# `bin` holds no qrencode at all, `bin-qr` holds a stub that reports the URL it was asked to encode.
mkdir -p "$DIR/bin" "$DIR/bin-qr"
printf '#!/bin/sh\nexit 0\n' > "$DIR/bin/xdg-open"
cp "$DIR/bin/xdg-open" "$DIR/bin-qr/xdg-open"
printf '#!/bin/sh\nfor a in "$@"; do last=$a; done\necho "QRENCODE-INPUT:$last"\n' > "$DIR/bin-qr/qrencode"
chmod +x "$DIR/bin/xdg-open" "$DIR/bin-qr/xdg-open" "$DIR/bin-qr/qrencode"
mkfifo "$DIR/port"

openssl req -newkey rsa:2048 -nodes -keyout "$DIR/key.pem" -x509 -days 1 -out "$DIR/cert.pem" \
    -subj "/CN=localhost" > /dev/null 2>&1

cat > "$DIR/idp.py" <<'EOF'
import http.server, json, ssl, sys

class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        # `expires_in: 0` ends the device code flow right after the instructions and the QR block have been
        # printed, so the client never polls the token endpoint and the test never waits for an interval.
        body = {"device_code": "dc", "user_code": "ZZZ-QR", "expires_in": 0,
                "verification_uri": BASE + "/verify",
                "verification_uri_complete": BASE + "/verify?user_code=ZZZ-QR"}
        data = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass

server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
BASE = "https://127.0.0.1:%d" % server.server_address[1]
context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain(sys.argv[1] + "/cert.pem", sys.argv[1] + "/key.pem")
server.socket = context.wrap_socket(server.socket, server_side=True)
print(server.server_address[1], flush=True)
server.serve_forever()
EOF

python3 "$DIR/idp.py" "$DIR" > "$DIR/port" 2>/dev/null &
IDP_PID=$!
trap '{ kill $IDP_PID; wait $IDP_PID; } 2>/dev/null; rm -rf "$DIR"' EXIT
read -r PORT < "$DIR/port"

# The login never reaches the server: the device code is already expired, so the client gives up right
# after printing and reports the timeout on its stderr, which is read together with its output.
login() {
    PATH="$1" $CLICKHOUSE_CLIENT_BINARY --host "$CLICKHOUSE_HOST" --port "$CLICKHOUSE_PORT_TCP" \
        --login --oauth-client-id test \
        --oauth-device-uri "https://127.0.0.1:$PORT/device" --oauth-token-uri "https://127.0.0.1:$PORT/token" \
        --accept-invalid-certificate -q "SELECT 1" 2>&1
}

COMPLETE="https://127.0.0.1:$PORT/verify?user_code=ZZZ-QR"
BARE="https://127.0.0.1:$PORT/verify"
# Printed by tryPrintQRCode only after the renderer was started successfully.
QR_HEADER="QR code for the shortcut URL"
# The standalone user-code instruction. The bold escapes around the code make it distinct from the
# shortcut URL, which also contains the code as a query parameter.
CODE_PROMPT=$(printf 'Then enter the code: \033[1mZZZ-QR\033[0m')

WITH_QR=$(login "$DIR/bin-qr")
WITHOUT_QR=$(login "$DIR/bin")

# Report every property as yes/no, so losing a property changes the output instead of hiding it.
report() { # report <label> <transcript> <needle> [--line]
    local got=no
    if [ "$4" = "--line" ]; then
        printf '%s\n' "$2" | grep -q -x -F -- "$3" && got=yes
    else
        printf '%s\n' "$2" | grep -q -F -- "$3" && got=yes
    fi
    echo "$1: $got"
}

# The renderer ran and was handed the shortcut URL of the identity provider, not the bare
# verification_uri, and the client relayed to the user what the renderer wrote on its stdout.
report "with renderer: encoded the shortcut URL" "$WITH_QR" "QRENCODE-INPUT:$COMPLETE" --line
report "with renderer: encoded the bare verification URI" "$WITH_QR" "QRENCODE-INPUT:$BARE" --line
report "with renderer: QR block header" "$WITH_QR" "$QR_HEADER"
# Rendering is an addition, not a replacement: the instructions keep their standalone user code.
report "with renderer: user code instruction" "$WITH_QR" "$CODE_PROMPT"
# Without qrencode on PATH posix_spawnp fails, so no QR block is opened at all ...
report "without renderer: QR block header" "$WITHOUT_QR" "$QR_HEADER"
# ... and nothing else of the flow changes: the instructions and the shortcut URL still appear.
report "without renderer: user code instruction" "$WITHOUT_QR" "$CODE_PROMPT"
report "without renderer: shortcut URL" "$WITHOUT_QR" "        $COMPLETE" --line
# In both cases the login continues past the rendering attempt and ends in the expiry of the device
# code (`expires_in: 0`), reported with the error code name, not in a failure of the QR step.
report "with renderer: login fails with TIMEOUT_EXCEEDED" "$WITH_QR" "TIMEOUT_EXCEEDED"
report "without renderer: login fails with TIMEOUT_EXCEEDED" "$WITHOUT_QR" "TIMEOUT_EXCEEDED"
