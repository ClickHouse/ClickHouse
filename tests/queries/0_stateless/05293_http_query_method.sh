#!/usr/bin/env bash
# HTTP `QUERY` method: the query is sent in the body like POST and always runs readonly like GET.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"

$CLICKHOUSE_CLIENT -q "CREATE TABLE t_http_query (x UInt32) ENGINE = Memory"

q() { ${CLICKHOUSE_CURL} -sS -X QUERY "$@"; }
code() { ${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{http_code}\n' -X QUERY "$@"; }

echo "--- query in the body"
q "${CLICKHOUSE_URL}" --data-binary 'SELECT 1'
q -H 'Content-Type: application/sql' "${CLICKHOUSE_URL}" --data-binary 'SELECT 2'

echo "--- query split between the URL and the body"
q "${CLICKHOUSE_URL}&query=SELECT" --data-binary '3'

echo "--- URL parameters and settings still apply"
q "${CLICKHOUSE_URL}&param_x=4" --data-binary 'SELECT {x:UInt8}'
q "${CLICKHOUSE_URL}&max_result_rows=1&result_overflow_mode=throw" --data-binary 'SELECT number FROM numbers(10)' 2>&1 | grep -o -m1 'TOO_MANY_ROWS_OR_BYTES'

echo "--- always readonly"
q "${CLICKHOUSE_URL}" --data-binary 'INSERT INTO t_http_query VALUES (1)' 2>&1 | grep -o -m1 'READONLY'
q "${CLICKHOUSE_URL}" --data-binary 'CREATE TABLE t_http_query_2 (x UInt8) ENGINE = Memory' 2>&1 | grep -o -m1 'READONLY'
q "${CLICKHOUSE_URL}" --data-binary 'ALTER TABLE t_http_query DELETE WHERE 1' 2>&1 | grep -o -m1 'READONLY'
q "${CLICKHOUSE_URL}&readonly=0" --data-binary 'INSERT INTO t_http_query VALUES (1)' 2>&1 | grep -o -m1 'READONLY'
q "${CLICKHOUSE_URL}" --data-binary 'INSERT INTO t_http_query SETTINGS readonly = 0 VALUES (1)' 2>&1 | grep -o -m1 'READONLY'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t_http_query"

echo "--- SQL keywords as data are fine"
q "${CLICKHOUSE_URL}" --data-binary "SELECT 'INSERT'"

echo "--- query_log records the method as QUERY"
q "${CLICKHOUSE_URL}&query_id=${CLICKHOUSE_DATABASE}_query_method_log" --data-binary 'SELECT 1 FORMAT Null'
# The `query_log` entry may be written after the HTTP response, see https://github.com/ClickHouse/ClickHouse/issues/84364
for _ in {1..60}; do
    $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
    method=$($CLICKHOUSE_CLIENT -q "SELECT http_method FROM system.query_log WHERE query_id = '${CLICKHOUSE_DATABASE}_query_method_log' AND type = 'QueryFinish' AND current_database = currentDatabase()")
    [ -n "$method" ] && break
    sleep 0.5
done
echo "$method"

echo "--- external data (multipart)"
printf '1\n2\n3\n' | q -F 'ext=@-' "${CLICKHOUSE_URL}&query=SELECT+sum(x)+FROM+ext&ext_structure=x+UInt32"

echo "--- sessions behave as with GET"
q "${CLICKHOUSE_URL}&session_id=${CLICKHOUSE_DATABASE}_query_method" --data-binary 'SELECT 5'
q "${CLICKHOUSE_URL}&session_id=${CLICKHOUSE_DATABASE}_query_method" --data-binary 'SET readonly = 0' 2>&1 | grep -o -m1 'READONLY'
q "${CLICKHOUSE_URL}&session_id=${CLICKHOUSE_DATABASE}_query_method" --data-binary 'INSERT INTO t_http_query VALUES (1)' 2>&1 | grep -o -m1 'READONLY'

echo "--- no Content-Type header"
q -H 'Content-Type:' "${CLICKHOUSE_URL}" --data-binary 'SELECT 6'

echo "--- body without Content-Length and not chunked"
code -H 'Content-Length:' "${CLICKHOUSE_URL}" --data-binary 'SELECT 1'

echo "--- unknown path"
code "${BASE}/no_such_path_${CLICKHOUSE_DATABASE}" --data-binary 'SELECT 1'

echo "--- SQL-defined handlers (CREATE HANDLER)"
P="/hq_${CLICKHOUSE_DATABASE}"
H1="hq_form_${CLICKHOUSE_DATABASE}"
H2="hq_body_${CLICKHOUSE_DATABASE}"
H3="hq_insert_${CLICKHOUSE_DATABASE}"
H4="hq_mixed_${CLICKHOUSE_DATABASE}"
drop_handlers() { $CLICKHOUSE_CLIENT -q "DROP HANDLER IF EXISTS \`$H1\`; DROP HANDLER IF EXISTS \`$H2\`; DROP HANDLER IF EXISTS \`$H3\`; DROP HANDLER IF EXISTS \`$H4\`"; }
trap drop_handlers EXIT
drop_handlers
$CLICKHOUSE_CLIENT -q "
CREATE HANDLER \`$H1\` URL '${P}/form' METHODS (QUERY) AS SELECT {n:UInt32} * 2 FORMAT TSV;
CREATE HANDLER \`$H2\` URL '${P}/body' METHODS (QUERY) AS SELECT length({_request_body:String}) FORMAT TSV"
q -H 'Content-Type: application/x-www-form-urlencoded' "${BASE}${P}/form" --data-binary 'n=21'
q -H 'Content-Type: text/plain' "${BASE}${P}/body" --data-binary 'hello'
# QUERY always runs readonly, so a handler that writes cannot list it.
$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`$H3\` URL '${P}/insert' METHODS (QUERY) AS INSERT INTO ${CLICKHOUSE_DATABASE}.t_http_query FORMAT TSV" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`$H3\` URL '${P}/insert' METHODS (POST, QUERY) AS INSERT INTO ${CLICKHOUSE_DATABASE}.t_http_query FORMAT TSV" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`$H3\` URL '${P}/insert' METHODS (QUERY) AS CREATE TEMPORARY TABLE tmp (x UInt8) ENGINE = Memory" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{http_code}\n' "${BASE}${P}/form?n=1"
# A handler that takes its parameters from the URL needs neither a body nor a Content-Type.
q "${BASE}${P}/form?n=5"
# A handler that writes may list QUERY next to a mutating method, but QUERY must still run readonly:
# SQL-defined handlers are the only path where PUT and DELETE may write, and QUERY must stay out of it.
$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`$H4\` URL '${P}/mixed' METHODS (POST, QUERY) AS INSERT INTO ${CLICKHOUSE_DATABASE}.t_http_query SELECT 7"
q "${BASE}${P}/mixed" --data-binary '' 2>&1 | grep -o -m1 'READONLY'
${CLICKHOUSE_CURL} -sS -X POST "${BASE}${P}/mixed" --data-binary ''
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t_http_query WHERE x = 7"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_http_query"
