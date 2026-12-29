#!/usr/bin/env bash
# Tags: no-parallel
# The singleton `MEMORY RESERVATION` resource is created and dropped by this test.

# An adaptive set that its query has built spills when the memory of the workload passes the soft limit while the
# query probes the set: in the lookups of `IN`, and in `PREWHERE`, whose set the analysis of the primary key built.
# Each set takes a few MiB, so `min_bytes_to_spill` lies below that.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

workload=w_$CLICKHOUSE_TEST_UNIQUE_NAME
function cleanup()
{
    $CLICKHOUSE_CLIENT -nm -q "DROP TABLE IF EXISTS adaptive_set_spill; DROP WORKLOAD IF EXISTS $workload; DROP RESOURCE IF EXISTS memory" >/dev/null 2>&1 || :
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -nm -q "
CREATE OR REPLACE RESOURCE memory (MEMORY RESERVATION);
CREATE WORKLOAD $workload SETTINGS max_memory = '1Gi', max_memory_before_spill = '64Mi';
CREATE TABLE adaptive_set_spill (k UInt128) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
INSERT INTO adaptive_set_spill SELECT number FROM numbers(30000);
"

# Only workload pressure may request spills.
settings=(
    --workload "$workload"
    --enable_adaptive_set 1
    --max_bytes_before_external_set 0
    --max_bytes_ratio_before_external_set 0
    --enable_adaptive_aggregator 0
    --enable_parallel_replicas 0
    --use_index_for_in_with_subqueries 1
    --use_index_for_in_with_subqueries_max_values 0
    --max_rows_to_read 0
    --max_threads 4
    --max_block_size 16384
    --max_untracked_memory 0
    --min_bytes_to_spill 1Mi
    --log_profile_events 1
)

# The strings of the kept rows pass the soft limit after the set is built.
$CLICKHOUSE_CLIENT "${settings[@]}" --log_comment "$CLICKHOUSE_TEST_UNIQUE_NAME/reading" -q "
    WITH toUInt128(number) NOT IN (SELECT toUInt128(number * 2) FROM numbers(140000)) AS keep
    SELECT countIf(keep), sumIf(number, keep), length(groupArrayIf(repeat('x', 4096), keep))
    FROM numbers_mt(81920)
"

# Blocks of one granule keep the readers running until the strings pass the soft limit.
$CLICKHOUSE_CLIENT "${settings[@]}" --log_comment "$CLICKHOUSE_TEST_UNIQUE_NAME/prewhere" -q "
    SELECT count(), sum(k), length(groupArray(repeat('x', 16384))) FROM adaptive_set_spill
    PREWHERE k IN (SELECT toUInt128(if(number < 10000, number * 2, 10000000 + number)) FROM numbers(140000))
    SETTINGS max_block_size = 1024
"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
SELECT splitByChar('/', log_comment)[-1], ProfileEvents['SetsSpilledToDisk'], ProfileEvents['MemoryReservationSpilledBytes'] > 0
FROM system.query_log
WHERE current_database = currentDatabase()
    AND event_date >= yesterday()
    AND startsWith(log_comment, '$CLICKHOUSE_TEST_UNIQUE_NAME/')
    AND type = 'QueryFinish'
    AND is_initial_query
ORDER BY log_comment
"
