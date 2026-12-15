#!/usr/bin/env bash

# A query rewritten by a rule in the foreground runs the result template, which can bring values that the
# submitted query did not have, like the credentials of `url`. An error of the rewritten query can quote
# such a value (here the same string is also an argument of `toUInt64`, which reports it as it fails to parse
# it), so neither the answer to the client nor `system.query_log` may expose it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Rule names are global; make them unique per test database so the test is parallel-safe.
RULE="rule_fg_secret_${CLICKHOUSE_DATABASE}"

# Nothing connects to the URL: the format and the structure are given, and the query fails in analysis.
$CLICKHOUSE_CLIENT -q "
    CREATE RULE ${RULE} AS (SELECT 12345)
        REWRITE TO (SELECT toUInt64('secret_06177') FROM url('http://localhost:1/06177.csv', 'CSV', 'number UInt64', headers('Authorization' = 'secret_06177')));
"

query_id="foreground_secret_${CLICKHOUSE_DATABASE}"
response=$($CLICKHOUSE_CURL -sS "${CLICKHOUSE_URL}&query_rules=${RULE}&query_id=${query_id}" --data-binary "SELECT 12345")
echo "$response" | grep -o -m1 "CANNOT_PARSE_TEXT"
echo "$response" | grep -c "secret_06177"

# The `query_log` entry is written after the HTTP response is sent, so wait for it.
while clickhouse_test_time_left; do
    logged=$($CLICKHOUSE_CLIENT -q "
        SYSTEM FLUSH LOGS query_log;
        SELECT count() FROM system.query_log WHERE current_database = currentDatabase() AND query_id = '${query_id}';
    ")
    [ "$logged" -gt 0 ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "
    SELECT type, query, applied_rules = ['${RULE}']
    FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '${query_id}';

    SELECT count()
    FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '${query_id}'
        AND (query LIKE '%secret_06177%' OR formatted_query LIKE '%secret_06177%' OR exception LIKE '%secret_06177%');
"

$CLICKHOUSE_CLIENT -q "DROP RULE ${RULE}"
