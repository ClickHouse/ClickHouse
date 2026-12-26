#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-simple-replicated-merge-tree
# Tag no-simple-replicated-merge-tree: `FETCH PARTITION` is not supported
# no-shared-merge-tree: FETCH PARTITION is not supported by SharedMergeTree
# no-replicated-database: the test creates replicas with explicit Keeper paths and replica names
# When the parts that failed to fetch were merged on the source before the retry, the retry must fetch
# their covering part once, not once per merged part.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} -q "
CREATE TABLE src (p UInt8, x UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/src', 'r1') PARTITION BY p ORDER BY x;
CREATE TABLE dst (p UInt8, x UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/dst', 'r1') PARTITION BY p ORDER BY x;
SYSTEM STOP MERGES src;
"

for i in {0..7}; do
    ${CLICKHOUSE_CLIENT} --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "INSERT INTO src VALUES (1, $i)"
done
${CLICKHOUSE_CLIENT} -q "SELECT 'parts on the source', count() FROM system.parts WHERE database = currentDatabase() AND table = 'src' AND active"

# wait_for <query>: polls until the query returns 1, for at most 120 seconds.
function wait_for()
{
    local deadline=$((SECONDS + 120))
    while [ $SECONDS -lt $deadline ]; do
        [ "$(${CLICKHOUSE_CLIENT} -q "$1")" = 1 ] && return 0
        sleep 0.1
    done
    echo "Timeout waiting for: $1"
}

# Every fetch from the source fails until the sends are started again, so the ALTER keeps retrying.
${CLICKHOUSE_CLIENT} -q "SYSTEM STOP REPLICATED SENDS src"
qid="${CLICKHOUSE_DATABASE}_fetch_$(random_str 10)"
${CLICKHOUSE_CLIENT} --query_id "$qid" --max_fetch_partition_retries_count 1000000 \
    -q "ALTER TABLE dst FETCH PARTITION 1 FROM '/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/src'" &
pid=$!

# Each fetch of a part sends one HTTP request to the source.
requests="SELECT ProfileEvents['ReadWriteBufferFromHTTPRequestsSent'] FROM system.processes WHERE query_id = '$qid'"

# The first attempt has requested all 8 parts.
wait_for "SELECT ($requests) >= 8"

${CLICKHOUSE_CLIENT} -q "SYSTEM START MERGES src; OPTIMIZE TABLE src PARTITION 1 FINAL SETTINGS optimize_throw_if_noop = 0"
wait_for "SELECT count() = 1 FROM system.parts WHERE database = currentDatabase() AND table = 'src' AND active"
requests_at_merge=$(${CLICKHOUSE_CLIENT} -q "$requests")

# The attempt running at the merge sends at most 8 more requests, so the next request comes from an attempt
# that started after the merge and retries the covering part.
wait_for "SELECT ($requests) > $requests_at_merge + 8"

${CLICKHOUSE_CLIENT} -q "SYSTEM START REPLICATED SENDS src"
wait $pid

${CLICKHOUSE_CLIENT} -q "
SELECT 'fetched part', min_block_number, max_block_number FROM system.detached_parts WHERE database = currentDatabase() AND table = 'dst';
SYSTEM FLUSH LOGS query_log;
SELECT 'downloads', ProfileEvents['ReplicatedPartFetches'] FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND event_time >= now() - 600 AND query_id = '$qid' AND type = 'QueryFinish';
DROP TABLE src SYNC;
DROP TABLE dst SYNC;
"
