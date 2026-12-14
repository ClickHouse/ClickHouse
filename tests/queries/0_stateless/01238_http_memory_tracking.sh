#!/usr/bin/env bash
# Tags: no-replicated-database, no-fasttest, no-msan
# Tag no-fasttest: max_memory_usage_for_user can interfere another queries running concurrently

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

set -o pipefail

MISTER_USER="test_01238_http_${CLICKHOUSE_DATABASE}"
# Create another user to check limit on the amount of memory reliabily
${CLICKHOUSE_CLIENT} --format Null -q "CREATE USER $MISTER_USER"

# This is needed to keep at least one running query for user for the time of test.
# (100 http queries take well under 5 seconds)
${CLICKHOUSE_CLIENT} --user ${MISTER_USER} --function_sleep_max_microseconds_per_block 5000000 --format Null <<<'SELECT sleepEachRow(1) FROM numbers(5)' &

# One curl process sends all the queries, each one a separate HTTP request.
for i in {1..100}; do
    [ "$i" -gt 1 ] && echo 'next'
    echo "url = \"${CLICKHOUSE_URL}&user=${MISTER_USER}&http_wait_end_of_query=1&max_memory_usage_for_user=$((1<<26))\""
    echo 'data = "SELECT 1"'
done | ${CLICKHOUSE_CURL} -sS --config - | grep -x -c 1

wait

${CLICKHOUSE_CLIENT} -q "DROP USER ${MISTER_USER}"
