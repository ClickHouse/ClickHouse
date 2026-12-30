#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: creates a user

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A query waits for `max_concurrent_queries_for_normalized_query_hash` behind a query of another user.
# The wait releases the lock, and meanwhile another query of its own user takes the only slot of `max_concurrent_queries_for_user`.
# When the waiting query wakes up, it must be rejected by the per-user limit instead of starting.

USER="u_${CLICKHOUSE_DATABASE}"
# The digits of the database name are replaced with letters, because identifiers with digits are normalized.
ALIAS="c_$(echo "${CLICKHOUSE_DATABASE}" | tr "0-9" "a-j")"
HASH_QUERY="SELECT count() FROM numbers(1000000) WHERE NOT ignore(sleepEachRow(0.1)) AS hash_${ALIAS}"

$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS ${USER};
    CREATE USER ${USER} SETTINGS max_concurrent_queries_for_user = 1 CONST;
    GRANT SELECT ON *.* TO ${USER};
"

function wait_for_query()
{
    while [[ $($CLICKHOUSE_CLIENT --query "SELECT count() FROM system.processes WHERE query_id = '$1'") != 1 ]]
    do
        sleep 0.1
    done
}

# Occupies the normalized query hash.
$CLICKHOUSE_CLIENT --query_id "${CLICKHOUSE_DATABASE}_a" --max_block_size 1 \
    --max_concurrent_queries_for_normalized_query_hash 1 \
    --query "$HASH_QUERY" > /dev/null 2>&1 &
wait_for_query "${CLICKHOUSE_DATABASE}_a"

# Waits for the normalized query hash.
$CLICKHOUSE_CLIENT --user "${USER}" --query_id "${CLICKHOUSE_DATABASE}_b" --max_block_size 1 \
    --max_concurrent_queries_for_normalized_query_hash 1 --queue_max_wait_ms_for_normalized_query_hash 600000 \
    --query "$HASH_QUERY" 2>&1 | grep -o -m1 'Too many simultaneous queries for user' > "${CLICKHOUSE_TMP}/b" &

# Wait until the query is queued. If this is missed, the query is rejected by the per-user limit before waiting, with the same result.
for _ in {1..100}
do
    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS text_log"
    [[ $($CLICKHOUSE_CLIENT --query "SELECT count() FROM system.text_log WHERE event_date >= yesterday() AND message LIKE 'Too many simultaneous queries with the same normalized query hash, will wait%' AND query_id = '${CLICKHOUSE_DATABASE}_b'") != 0 ]] && break
    sleep 0.1
done

# Takes the only slot of the user.
$CLICKHOUSE_CLIENT --user "${USER}" --query_id "${CLICKHOUSE_DATABASE}_c" --max_block_size 1 \
    --query "SELECT count() FROM numbers(1000000) WHERE NOT ignore(sleepEachRow(0.1)) AS other_${ALIAS}" > /dev/null 2>&1 &
wait_for_query "${CLICKHOUSE_DATABASE}_c"

# Releases the normalized query hash.
$CLICKHOUSE_CLIENT --query "KILL QUERY WHERE query_id = '${CLICKHOUSE_DATABASE}_a' SYNC" > /dev/null

# The waiting query must be rejected.
while [[ ! -s "${CLICKHOUSE_TMP}/b" && $($CLICKHOUSE_CLIENT --query "SELECT count() FROM system.processes WHERE query_id = '${CLICKHOUSE_DATABASE}_b'") == 0 ]]
do
    sleep 0.1
done
$CLICKHOUSE_CLIENT --query "SELECT count() FROM system.processes WHERE query_id = '${CLICKHOUSE_DATABASE}_b'"

$CLICKHOUSE_CLIENT --query "KILL QUERY WHERE query_id IN ('${CLICKHOUSE_DATABASE}_b', '${CLICKHOUSE_DATABASE}_c') SYNC" > /dev/null
wait

cat "${CLICKHOUSE_TMP}/b"

$CLICKHOUSE_CLIENT --query "DROP USER ${USER}"
