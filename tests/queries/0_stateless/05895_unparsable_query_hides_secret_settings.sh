#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: `catalog_credential` is a secret setting only when the `DataLakeCatalog` engine is compiled in

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A statement that fails to parse has no AST, so the masking of secret settings that works for parsed
# statements cannot run on it. The credential of a `DataLakeCatalog` database must still not reach
# `system.query_log`, `system.text_log` (and so the server log) or the syntax error returned to the client.
#
# The statements go over HTTP: `clickhouse-client` parses the statement itself and never sends a
# statement with a syntax error to the server. The client's own error message is checked separately below.
#
# Every statement has its own canary and its own database name. The database is never created.
# `system.text_log` is keyed by time: its scans below are bounded to this test's lifetime.
test_start=$(${CLICKHOUSE_CLIENT} --query="SELECT toUnixTimestamp(now())")

PREFIX="CREATE DATABASE d_05895_${CLICKHOUSE_DATABASE}"
ENGINE="ENGINE = DataLakeCatalog('http://127.0.0.1:1/x')"

# The syntax error is before the credential, so the error excerpt contains it.
QUERIES[1]="${PREFIX}_1 ${ENGINE} SETTINGS catalog_type = 'unity', warehouse 'unity', catalog_credential = 'c05895_${CLICKHOUSE_DATABASE}_1'"
# The syntax error is after the credential, so only the statement text itself contains it.
QUERIES[2]="${PREFIX}_2 ${ENGINE} SETTINGS catalog_type = 'unity', catalog_credential = 'c05895_${CLICKHOUSE_DATABASE}_2', warehouse 'unity'"
# The credential is the token where the parser fails (the `=` is missing).
QUERIES[3]="${PREFIX}_3 ${ENGINE} SETTINGS catalog_type = 'unity', catalog_credential 'c05895_${CLICKHOUSE_DATABASE}_3'"
# The string literal with the credential is not closed.
QUERIES[4]="${PREFIX}_4 ${ENGINE} SETTINGS catalog_type = 'unity', catalog_credential = 'c05895_${CLICKHOUSE_DATABASE}_4"
# The bracket of the engine arguments is not closed: another kind of syntax error, which has its own message.
QUERIES[5]="${PREFIX}_5 ENGINE = DataLakeCatalog('http://127.0.0.1:1/x' SETTINGS catalog_type = 'unity', catalog_credential = 'c05895_${CLICKHOUSE_DATABASE}_5'"

for i in 1 2 3 4 5
do
    canary="c05895_${CLICKHOUSE_DATABASE}_$i"
    response=$(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&query_id=q05895_${CLICKHOUSE_DATABASE}_$i" --data-binary "${QUERIES[$i]}")
    echo "--- statement $i: the error returned to the HTTP client ---"
    echo "$response" | grep -c "SYNTAX_ERROR"
    # `grep -c` exits with 1 when it counts nothing, which is the expected result here
    echo "$response" | grep -c "$canary" || true
done

# The statement is logged asynchronously: retry the flush until the positive-control rows of
# all statements, which do not contain a secret, have landed in both logs.
for _ in {1..60}; do
    ${CLICKHOUSE_CLIENT} --query="SYSTEM FLUSH LOGS query_log, text_log"
    landed=$(${CLICKHOUSE_CLIENT} --query="
        SELECT
            (SELECT countDistinct(extract(query, 'd_05895_[a-zA-Z0-9_]*')) FROM system.query_log
                WHERE event_date >= yesterday() AND event_time >= toDateTime(${test_start})
                  AND type = 'ExceptionBeforeStart' AND query_id LIKE 'q05895\\_${CLICKHOUSE_DATABASE}\\_%')
            + (SELECT countDistinct(extract(message, 'd_05895_[a-zA-Z0-9_]*')) FROM system.text_log
                WHERE event_date >= yesterday() AND event_time >= toDateTime(${test_start})
                  AND message LIKE '%d\\_05895\\_${CLICKHOUSE_DATABASE}\\_%' AND logger_name = 'executeQuery')
            >= 10
        SETTINGS max_rows_to_read = 0, enable_parallel_replicas = 0")
    [ "$landed" = "1" ] && break
    sleep 0.5
done

for i in 1 2 3 4 5
do
    canary="c05895_${CLICKHOUSE_DATABASE}_$i"
    echo "--- statement $i: system.query_log (rows, canary in query, canary in exception, secret replaced in query) ---"
    ${CLICKHOUSE_CLIENT} --query="
        SELECT
            count(),
            countIf(position(query, '$canary') > 0),
            countIf(position(exception, '$canary') > 0),
            countIf(position(query, '[HIDDEN]') > 0)
        FROM system.query_log
        WHERE event_date >= yesterday() AND event_time >= toDateTime(${test_start})
          AND type = 'ExceptionBeforeStart' AND query_id = 'q05895_${CLICKHOUSE_DATABASE}_$i'
        SETTINGS max_rows_to_read = 0, enable_parallel_replicas = 0"

    echo "--- statement $i: system.text_log (the statement is logged, canary in any message) ---"
    ${CLICKHOUSE_CLIENT} --query="
        SELECT
            countIf(message LIKE '%d\\_05895\\_${CLICKHOUSE_DATABASE}\\_$i %') > 0,
            countIf(position(message, '$canary') > 0)
        FROM system.text_log
        WHERE event_date >= yesterday() AND event_time >= toDateTime(${test_start})
        SETTINGS max_rows_to_read = 0, enable_parallel_replicas = 0"
done

# The syntax error that `clickhouse-client` builds itself from the statement it failed to parse. It is
# checked for the statements where the credential is in the error excerpt or is the failing token.
for i in 1 3 5
do
    canary="c05895_${CLICKHOUSE_DATABASE}_$i"
    echo "--- statement $i: the error built by clickhouse-client ---"
    output=$(${CLICKHOUSE_CLIENT} --query="${QUERIES[$i]}" 2>&1)
    echo "$output" | grep -c "SYNTAX_ERROR"
    echo "$output" | grep -c "$canary" || true
done
