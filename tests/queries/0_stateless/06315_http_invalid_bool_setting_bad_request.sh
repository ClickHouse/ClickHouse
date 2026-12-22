#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A value that is not a boolean is the client's error, so the HTTP interface answers 400 (`CANNOT_PARSE_BOOL`),
# as for the other values it cannot parse, not 500.

status()
{
    ${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{http_code}\n' "$@"
}

echo "parameter"
status "${CLICKHOUSE_URL}&use_query_cache=maybe" -d 'SELECT 1'
echo "empty parameter"
status "${CLICKHOUSE_URL}&use_query_cache=" -d 'SELECT 1'
echo "SETTINGS"
status "${CLICKHOUSE_URL}" -d "SELECT 1 SETTINGS use_query_cache = 'maybe'"
echo "value"
status "${CLICKHOUSE_URL}" -d "SELECT 'maybe'::Bool"
