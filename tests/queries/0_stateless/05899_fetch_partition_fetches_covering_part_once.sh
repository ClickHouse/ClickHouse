#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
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

# wait_for <query>: polls until the query returns 1, for at most 60 seconds.
function wait_for()
{
    for _ in {1..600}; do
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

# The first attempt has failed for all 8 parts.
wait_for "SYSTEM FLUSH LOGS text_log; SELECT count() > 0 FROM system.text_log WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id = '$qid' AND message LIKE 'Some of parts (8) are missing%'"

${CLICKHOUSE_CLIENT} -q "SYSTEM START MERGES src; OPTIMIZE TABLE src PARTITION 1 FINAL SETTINGS optimize_throw_if_noop = 0"
wait_for "SELECT count() = 1 FROM system.parts WHERE database = currentDatabase() AND table = 'src' AND active"
merged_at=$(${CLICKHOUSE_CLIENT} -q "SELECT toUnixTimestamp64Micro(now64(6))")

# An attempt has started after the merge, so it retries the covering part.
wait_for "SYSTEM FLUSH LOGS text_log; SELECT count() > 0 FROM system.text_log WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id = '$qid' AND message LIKE 'Some of parts % are missing%' AND toUnixTimestamp64Micro(event_time_microseconds) > $merged_at"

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
