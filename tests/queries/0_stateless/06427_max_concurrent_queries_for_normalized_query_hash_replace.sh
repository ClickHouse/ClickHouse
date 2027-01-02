#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Two queries replace running queries of different structures, and have the same structure themselves.
# The replacement wait releases the lock, so the limit must be checked after it: only one of them may run.

# The digits of the database name are replaced with letters, because identifiers with digits are normalized.
ALIAS="c_$(echo "${CLICKHOUSE_DATABASE}" | tr "0-9" "a-j")"
NEW_QUERY="SELECT count() FROM numbers(1000000) WHERE NOT ignore(sleepEachRow(0.1)) AS new_${ALIAS}"

for id in a b
do
    $CLICKHOUSE_CLIENT --query_id "${CLICKHOUSE_DATABASE}_$id" --max_block_size 1 \
        --query "SELECT count() FROM numbers(1000000) WHERE NOT ignore(sleepEachRow(0.1)) AS old_${id}_${ALIAS}" > /dev/null 2>&1 &
done

while [[ $($CLICKHOUSE_CLIENT --query "SELECT count() FROM system.processes WHERE query_id IN ('${CLICKHOUSE_DATABASE}_a', '${CLICKHOUSE_DATABASE}_b')") != 2 ]]
do
    sleep 0.1
done

for id in a b
do
    $CLICKHOUSE_CLIENT --query_id "${CLICKHOUSE_DATABASE}_$id" --max_block_size 1 \
        --replace_running_query 1 --replace_running_query_max_wait_ms 600000 \
        --max_concurrent_queries_for_normalized_query_hash 1 \
        --query "$NEW_QUERY" 2>&1 | grep -o -m1 'TOO_MANY_SIMULTANEOUS_QUERIES' > "${CLICKHOUSE_TMP}/replace_$id" &
done

# One of the new queries is rejected, while the other one keeps running.
while [[ ! -s "${CLICKHOUSE_TMP}/replace_a" && ! -s "${CLICKHOUSE_TMP}/replace_b" ]]
do
    sleep 0.1
done

$CLICKHOUSE_CLIENT --query "KILL QUERY WHERE query_id IN ('${CLICKHOUSE_DATABASE}_a', '${CLICKHOUSE_DATABASE}_b') SYNC" > /dev/null
wait

cat "${CLICKHOUSE_TMP}/replace_a" "${CLICKHOUSE_TMP}/replace_b"
