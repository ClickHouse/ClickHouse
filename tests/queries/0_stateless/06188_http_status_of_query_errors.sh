#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The HTTP status of an error depends on its exception code: an error in the client's query is a 4xx, not a 500.
# Each line is the HTTP status and the X-ClickHouse-Exception-Code header.

TMP_DIR=$(mktemp -d "$CUR_DIR"/06188_XXXXXX)
trap 'rm -rf "$TMP_DIR"' EXIT

function status()
{
    local code exception_code
    code=$(${CLICKHOUSE_CURL} -sS -o /dev/null -D "$TMP_DIR/headers" -w '%{http_code}' "$1" --data-binary "$2")
    exception_code=$(grep -i '^X-ClickHouse-Exception-Code:' "$TMP_DIR/headers" | sed 's/\r$//' | awk '{print $2}')
    echo "${code}${exception_code:+ $exception_code}"
}

echo "--- 400 Bad Request"
status "${CLICKHOUSE_URL}" "SELECT plus('a', 1)"
status "${CLICKHOUSE_URL}" "SELECT plus(1)"
status "${CLICKHOUSE_URL}" "SELECT number, count() FROM numbers(1)"
status "${CLICKHOUSE_URL}" "SELECT count(count()) FROM numbers(1)"
status "${CLICKHOUSE_URL}&session_id=06188_${CLICKHOUSE_DATABASE}&session_check=1" "SELECT 1"

echo "--- 409 Conflict"
status "${CLICKHOUSE_URL}" "CREATE TABLE t_06188 (x UInt8) ENGINE = Memory"
status "${CLICKHOUSE_URL}" "CREATE TABLE t_06188 (x UInt8) ENGINE = Memory"
status "${CLICKHOUSE_URL}" "DROP TABLE t_06188"

user_quota="u_quota_06188_${CLICKHOUSE_DATABASE}"
user_constraint="u_constraint_06188_${CLICKHOUSE_DATABASE}"
quota="q_06188_${CLICKHOUSE_DATABASE}"
profile="p_06188_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${user_quota}, ${user_constraint}"
${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${quota}"
${CLICKHOUSE_CLIENT} -q "DROP SETTINGS PROFILE IF EXISTS ${profile}"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${user_quota}, ${user_constraint} IDENTIFIED WITH no_password"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${quota} FOR INTERVAL 1 hour MAX queries = 1 TO ${user_quota}"
${CLICKHOUSE_CLIENT} -q "CREATE SETTINGS PROFILE ${profile} SETTINGS max_threads = 1 READONLY TO ${user_constraint}"

echo "--- 429 Too Many Requests"
status "${CLICKHOUSE_URL}&user=${user_quota}" "SELECT number FROM numbers(1) FORMAT Null"
status "${CLICKHOUSE_URL}&user=${user_quota}" "SELECT number FROM numbers(1) FORMAT Null"

echo "--- 400 for a setting outside the user's constraint"
status "${CLICKHOUSE_URL}&user=${user_constraint}" "SELECT number FROM numbers(1) FORMAT Null SETTINGS max_threads = 2"

${CLICKHOUSE_CLIENT} -q "DROP USER ${user_quota}, ${user_constraint}"
${CLICKHOUSE_CLIENT} -q "DROP QUOTA ${quota}"
${CLICKHOUSE_CLIENT} -q "DROP SETTINGS PROFILE ${profile}"

echo "--- unchanged"
status "${CLICKHOUSE_URL}" "SELECT count((SELECT number)) FROM numbers(1)"
status "${CLICKHOUSE_URL}" "SELECT throwIf(1)"
