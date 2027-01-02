#!/usr/bin/env bash

# A query run in the background and rewritten by a rule is handed to the worker as the text this
# server formatted from the result of the rule. The foreground run executes that result without
# parsing anything again, so the parser depth and backtracks limits of the request do not apply to
# it there. The worker must not reject the text by them either.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# shellcheck source=./04666_run_query_in_background.lib
. "$CUR_DIR"/04666_run_query_in_background.lib

# Rule names are global; make them unique per test database so the test is parallel-safe.
RULE="rule_bg_parser_limits_${CLICKHOUSE_DATABASE}"

# The submitted query fits into each limit below, the result of the rule does not.
# Two-argument calls: the parser backtracks on each of them, unlike on single-argument calls.
NESTED="42"
for _ in $(seq 1 40)
do
    NESTED="plus(${NESTED}, 0)"
done
RESULT="INSERT INTO ${CLICKHOUSE_DATABASE}.t SELECT ${NESTED}"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (x UInt64) ENGINE = Memory;
    CREATE RULE ${RULE} AS (SELECT 12345) REWRITE TO (${RESULT});
"

for limit in "max_parser_depth=50" "max_parser_backtracks=20"
do
    echo "--- ${limit}"

    # Foreground.
    $CLICKHOUSE_CURL -sS "${CLICKHOUSE_URL}&${limit}&query_rules=${RULE}&async_insert=0" --data-binary "SELECT 12345"

    # Background.
    query_id="background_rewrite_${limit%%=*}_${CLICKHOUSE_DATABASE}"
    $CLICKHOUSE_CURL -sS "${CLICKHOUSE_URL}&${limit}&query_rules=${RULE}&run_query_in_background=1&async_insert=0&query_id=${query_id}" --data-binary "SELECT 12345"
    # Wait for the outcome either way, so that a failure of the worker shows as a missing row, not a timeout.
    wait_for_query_log "count() = 1 FROM system.query_log WHERE current_database = currentDatabase() AND query_id = '${query_id}' AND type != 'QueryStart'"

    $CLICKHOUSE_CLIENT -q "SELECT x FROM t; TRUNCATE TABLE t"
done

echo "--- the result of the rule alone does not fit into the limits"
$CLICKHOUSE_CURL -sS "${CLICKHOUSE_URL}&max_parser_depth=50" --data-binary "EXPLAIN SYNTAX ${RESULT}" | grep -o -m1 "TOO_DEEP_AST"
$CLICKHOUSE_CURL -sS "${CLICKHOUSE_URL}&max_parser_backtracks=20" --data-binary "EXPLAIN SYNTAX ${RESULT}" | grep -o -m1 "TOO_SLOW_PARSING"

$CLICKHOUSE_CLIENT -q "
    DROP RULE ${RULE};
    DROP TABLE t;
"
