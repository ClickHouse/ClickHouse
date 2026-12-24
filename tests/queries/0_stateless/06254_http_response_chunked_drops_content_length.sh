#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"

function framing_headers()
{
    tr -d '\r' | grep -i -E '^(content-length|transfer-encoding):' | tr '[:upper:]' '[:lower:]'
}

# The given headers (by default the framing ones) of a `curl -D -` response, then its body.
function response()
{
    tr -d '\r' | awk -v names="^(${1:-content-length|transfer-encoding}):" 'body { print; next } /^$/ { body = 1; next } tolower($0) ~ names { print tolower($0) }'
}

# `/upyachka_content_length` and `/upyachka_content_length_100` (tests/config/config.d/handlers.yaml) are static handlers
# that configure `Content-Length: 0` and `Content-Length: 100`.
echo "static handler"
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${URL}/upyachka_content_length" | framing_headers
${CLICKHOUSE_CURL} -sS "${URL}/upyachka_content_length"; echo

echo "http_response_headers setting"
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}" -d "SELECT 'hi' SETTINGS http_response_headers = \$\${'Content-Length':'0'}\$\$" | framing_headers
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT 'hi' SETTINGS http_response_headers = \$\${'content-length':'0'}\$\$"
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}" -d "SELECT 'hi' SETTINGS http_response_headers = \$\${'content-length':'0'}\$\$" | framing_headers

# A configured `Content-Length` or `Transfer-Encoding` is not sent: the server frames the body itself.
echo "static handler, HTTP/1.0"
${CLICKHOUSE_CURL} -sS --http1.0 -D - "${URL}/upyachka_content_length" | response
${CLICKHOUSE_CURL} -sS --http1.0 -D - "${URL}/upyachka_content_length_100" | response

echo "http_response_headers setting, HTTP/1.0"
${CLICKHOUSE_CURL} -sS --http1.0 -D - "${CLICKHOUSE_URL}" -d "SELECT 'hi' SETTINGS http_response_headers = \$\${'Content-Length':'0'}\$\$" | response
${CLICKHOUSE_CURL} -sS --http1.0 -D - "${CLICKHOUSE_URL}" -d "SELECT 'hi' SETTINGS http_response_headers = \$\${'Transfer-Encoding':'chunked'}\$\$" | response
${CLICKHOUSE_CURL} -sS --http1.0 -D - -o /dev/null "${CLICKHOUSE_URL}" -d "SELECT throwIf(1) SETTINGS http_response_headers = \$\${'Transfer-Encoding':'chunked'}\$\$" \
    | tr -d '\r' | grep -i -E '^(content-length|transfer-encoding|x-clickhouse-exception-code):' | tr '[:upper:]' '[:lower:]'

echo "http_response_headers setting, Transfer-Encoding: identity"
${CLICKHOUSE_CURL} -sS -D - "${CLICKHOUSE_URL}" -d "SELECT 'hi' SETTINGS http_response_headers = \$\${'Transfer-Encoding':'identity'}\$\$" | response

echo "HTTP/1.0 keep-alive request"
${CLICKHOUSE_CURL} -sS --http1.0 -H 'Connection: keep-alive' -D - "${URL}/upyachka_content_length" | response 'connection|content-length|transfer-encoding'
${CLICKHOUSE_CURL} -sS --http1.0 -H 'Connection: keep-alive' -D - "${CLICKHOUSE_URL}" -d "SELECT 'hi' SETTINGS http_response_headers = \$\${'Content-Length':'3'}\$\$" | response 'connection|content-length|transfer-encoding'
