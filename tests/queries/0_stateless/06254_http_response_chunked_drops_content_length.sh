#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"

function framing_headers()
{
    tr -d '\r' | grep -i -E '^(content-length|transfer-encoding):' | tr '[:upper:]' '[:lower:]'
}

# `/upyachka_content_length` (tests/config/config.d/handlers.yaml) is a static handler that configures `Content-Length: 0`.
echo "static handler"
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${URL}/upyachka_content_length" | framing_headers
${CLICKHOUSE_CURL} -sS "${URL}/upyachka_content_length"; echo

echo "http_response_headers setting"
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}" -d "SELECT 'hi' SETTINGS http_response_headers = \$\${'Content-Length':'0'}\$\$" | framing_headers
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT 'hi' SETTINGS http_response_headers = \$\${'content-length':'0'}\$\$"
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}" -d "SELECT 'hi' SETTINGS http_response_headers = \$\${'content-length':'0'}\$\$" | framing_headers
