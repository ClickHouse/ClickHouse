#!/usr/bin/env bash

# A query run in the background (`run_query_in_background`) and rewritten by a rule is executed by a
# worker that is given the text of the query as the rule rewrote it at dispatch. If the worker fails
# before the query starts (here the result of the rule refers to a column that does not exist),
# `system.query_log` must still describe the query as submitted, with the applied rule, and neither
# the log nor the answer to the client may expose the credentials of the result template.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# shellcheck source=./04666_run_query_in_background.lib
. "$CUR_DIR"/04666_run_query_in_background.lib

# Rule names are global; make them unique per test database so the test is parallel-safe.
RULE="rule_bg_failure_${CLICKHOUSE_DATABASE}"

# Nothing connects to the URL: the format and the structure are given, and the query fails in analysis.
$CLICKHOUSE_CLIENT -q "
    CREATE RULE ${RULE} AS (SELECT 12345)
        REWRITE TO (SELECT no_such_column FROM url('http://localhost:1/06070.csv', 'CSV', 'number UInt64', headers('Authorization' = 'secret_06070')));
"

query_id="background_failure_${CLICKHOUSE_DATABASE}"
response=$($CLICKHOUSE_CURL -sS "${CLICKHOUSE_URL}&query_rules=${RULE}&run_query_in_background=1&query_id=${query_id}" --data-binary "SELECT 12345")
echo "$response" | grep -o -m1 "UNKNOWN_IDENTIFIER"
echo "$response" | grep -c "secret_06070"

wait_for_query_log "count() > 0 FROM system.query_log WHERE current_database = currentDatabase() AND query_id = '${query_id}' AND type = 'ExceptionBeforeStart'"
$CLICKHOUSE_CLIENT -q "
    SELECT type, query, applied_rules = ['${RULE}'], normalized_query_hash = normalizedQueryHash('SELECT 12345')
    FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '${query_id}';

    SELECT count()
    FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '${query_id}'
        AND (query LIKE '%secret_06070%' OR formatted_query LIKE '%secret_06070%' OR exception LIKE '%secret_06070%');
"

$CLICKHOUSE_CLIENT -q "DROP RULE ${RULE}"
