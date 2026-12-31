#!/usr/bin/env bash
# Tags: no-distributed-plan
# Tag no-distributed-plan: the task of the killed `SELECT` keeps sleeping and fails the hung check, https://github.com/ClickHouse/ClickHouse/issues/141488

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A query refused for the concurrency limit can be retried, so it is answered with 503, not 500.
$CLICKHOUSE_CLIENT --query_id "sleep_${CLICKHOUSE_TEST_UNIQUE_NAME}" --query 'SELECT sleep(300) SETTINGS function_sleep_max_microseconds_per_block=300000000' >/dev/null 2>&1 &
while clickhouse_test_time_left
do
    ${CLICKHOUSE_CLIENT} --query "SELECT count() > 0 FROM system.processes WHERE query_id = 'sleep_${CLICKHOUSE_TEST_UNIQUE_NAME}'" | grep -F '1' >/dev/null && break || sleep 1
done

${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{http_code}\n' "${CLICKHOUSE_URL}&max_concurrent_queries_for_all_users=1" -d 'SELECT 1'
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&max_concurrent_queries_for_all_users=1" -d 'SELECT 1' | grep -o -m1 'TOO_MANY_SIMULTANEOUS_QUERIES'

$CLICKHOUSE_CLIENT --query "KILL QUERY WHERE query_id = 'sleep_${CLICKHOUSE_TEST_UNIQUE_NAME}' SYNC" >/dev/null
wait
