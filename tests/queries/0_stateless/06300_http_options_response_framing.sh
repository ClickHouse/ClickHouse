#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `Content-Length` or `Transfer-Encoding` configured in `http_options_response` is not sent: the server frames
# the body itself. Other configured headers are still added, repeated names included. These headers go to every
# request with an `Origin` header and to `OPTIONS` requests.

PORT_FILE="${CLICKHOUSE_TMP}/$(basename "${BASH_SOURCE[0]}" .sh).port"
rm -f "$PORT_FILE"

# The configured headers of a `curl -D -` response, then its body.
function response()
{
    tr -d '\r' | awk 'body { print; next } /^$/ { body = 1; next } tolower($0) ~ /^(content-length|transfer-encoding|x-repeated):/ { print tolower($0) }'
}

# An HTTP listener on an OS-assigned port (`--http_port 0`) to stay parallel-safe; the bound port is published via
# INTO OUTFILE, then the process stays alive long enough to probe it.
$CLICKHOUSE_LOCAL \
    --listen_host 127.0.0.1 \
    --http_port 0 \
    --tcp_port 0 \
    --query "
    SYSTEM START LISTEN HTTP;
    SELECT getServerPort('http_port') INTO OUTFILE '${PORT_FILE}' FORMAT TSVRaw;
    SELECT sleep(3) FROM numbers(20) SETTINGS max_block_size = 1 FORMAT Null;
    " \
    -- \
    --http_options_response.header[0].name=Content-Length \
    --http_options_response.header[0].value=0 \
    --http_options_response.header[1].name=transfer-encoding \
    --http_options_response.header[1].value=chunked \
    --http_options_response.header[2].name=X-Repeated \
    --http_options_response.header[2].value=a \
    --http_options_response.header[3].name=X-Repeated \
    --http_options_response.header[3].value=b >/dev/null 2>&1 &
LOCAL_PID=$!

PORT=""
for _ in $(seq 1 100); do
    if [ -s "$PORT_FILE" ]; then PORT=$(cat "$PORT_FILE"); break; fi
    sleep 0.1
done

if [ -z "$PORT" ]; then
    echo "FAIL: HTTP listener did not start"
else
    echo "HTTP/1.1"
    curl -sS --max-time 30 -D - -H 'Origin: https://example.com' --data-binary "SELECT 'hi'" "http://127.0.0.1:${PORT}/" | response
    echo "HTTP/1.0"
    curl -sS --max-time 30 --http1.0 -D - -H 'Origin: https://example.com' --data-binary "SELECT 'hi'" "http://127.0.0.1:${PORT}/" | response
    echo "OPTIONS"
    curl -sS --max-time 30 -D - -o /dev/null -X OPTIONS -H 'Origin: https://example.com' "http://127.0.0.1:${PORT}/" | response
fi

kill "$LOCAL_PID" 2>/dev/null
wait "$LOCAL_PID" 2>/dev/null
rm -f "$PORT_FILE"
