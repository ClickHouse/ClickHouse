#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The alias makes the structure of the queries unique for this test run.
# Queries that differ only in literals have the same normalized query hash.
# Identifiers with more than two digits are normalized as well, so the digits of the database name are replaced with letters.
ALIAS="c_$(echo "${CLICKHOUSE_DATABASE}" | tr "0-9" "a-j")"
LONG_QUERY="SELECT count() FROM numbers(1000000) WHERE NOT ignore(sleepEachRow(0.1)) AS ${ALIAS}"
SHORT_QUERY="SELECT count() FROM numbers(1) WHERE NOT ignore(sleepEachRow(0)) AS ${ALIAS}"
LONG_QUERY_ID="${CLICKHOUSE_DATABASE}_long"

$CLICKHOUSE_CLIENT --query_id "$LONG_QUERY_ID" --max_block_size 1 --query "$LONG_QUERY" > /dev/null 2>&1 &

while [[ $($CLICKHOUSE_CLIENT --query "SELECT count() FROM system.processes WHERE query_id = '$LONG_QUERY_ID'") != 1 ]]
do
    sleep 0.1
done

echo "limit 1"
$CLICKHOUSE_CLIENT --max_concurrent_queries_for_normalized_query_hash 1 --query "$SHORT_QUERY" 2>&1 | grep -o -m1 'TOO_MANY_SIMULTANEOUS_QUERIES'

echo "limit 1, short wait"
$CLICKHOUSE_CLIENT --max_concurrent_queries_for_normalized_query_hash 1 --queue_max_wait_ms_for_normalized_query_hash 100 --query "$SHORT_QUERY" 2>&1 | grep -o -m1 'TOO_MANY_SIMULTANEOUS_QUERIES'

echo "limit 2"
$CLICKHOUSE_CLIENT --max_concurrent_queries_for_normalized_query_hash 2 --query "$SHORT_QUERY"

echo "different structure"
$CLICKHOUSE_CLIENT --max_concurrent_queries_for_normalized_query_hash 1 --query "SELECT 1 AS ${ALIAS}"

echo "secondary queries are not limited"
$CLICKHOUSE_CLIENT --max_concurrent_queries_for_normalized_query_hash 1 --query "SELECT count() FROM remote('127.0.0.{1,2}:${CLICKHOUSE_PORT_TCP}', numbers(1)) AS ${ALIAS}"

echo "limit 1, wait until the other query finishes"
$CLICKHOUSE_CLIENT --max_concurrent_queries_for_normalized_query_hash 1 --queue_max_wait_ms_for_normalized_query_hash 600000 --send_logs_level error --query "$SHORT_QUERY" &
WAITING_PID=$!

$CLICKHOUSE_CLIENT --query "KILL QUERY WHERE query_id = '$LONG_QUERY_ID' SYNC" > /dev/null
wait $WAITING_PID
wait
