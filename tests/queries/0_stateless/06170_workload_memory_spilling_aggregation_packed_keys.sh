#!/usr/bin/env bash
# Tags: no-parallel
# The singleton `MEMORY RESERVATION` resource is created and dropped by these tests.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

workload=w_$CLICKHOUSE_TEST_UNIQUE_NAME

function cleanup()
{
  $CLICKHOUSE_CLIENT -nm -q "DROP WORKLOAD $workload" >& /dev/null || :
  $CLICKHOUSE_CLIENT -q "DROP RESOURCE IF EXISTS memory" >& /dev/null || :
}
trap cleanup EXIT

# The keys have a narrow range, so the aggregation collects them in a lookup table of packed keys
# (see `use_block_hints_for_aggregation_key_ranges`). The table has few keys, but their states hold 32 MiB of arrays.
# The thresholds of the aggregation are disabled, so the only reason to write the states to disk is the soft limit of
# the workload, which is below them: the lookup table must take part in it, like the hash table that it stands for.
# The adaptive aggregation is disabled to test the tables of the threads themselves.
settings=(
  --workload "$workload"
  --max_rows_to_read 0
  --enable_adaptive_aggregator 0
  --max_bytes_before_external_group_by 0
  --max_bytes_ratio_before_external_group_by 0
  --group_by_two_level_threshold 0
  --group_by_two_level_threshold_bytes 0
  --max_block_size 65536
  --max_threads 2
  --min_bytes_to_spill 4Mi
)
$CLICKHOUSE_CLIENT -nm "${settings[@]}" --log_comment "$CLICKHOUSE_TEST_UNIQUE_NAME" -q "
CREATE OR REPLACE RESOURCE memory (MEMORY RESERVATION);
CREATE OR REPLACE WORKLOAD $workload SETTINGS max_memory = '4Gi', max_memory_before_spill = '16Mi';
SELECT count(), sum(length(a)) FROM (SELECT toUInt64(number % 16) AS k, groupArray(number) AS a FROM numbers_mt(4194304) GROUP BY k) SETTINGS use_block_hints_for_aggregation_key_ranges = 1;
"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
SELECT ProfileEvents['AggregationBlocksWithNarrowKeys'] > 0, ProfileEvents['MemoryReservationSpilledBytes'] > 0, ProfileEvents['ExternalAggregationWritePart'] > 0
FROM system.query_log
WHERE current_database = currentDatabase()
    AND event_date >= yesterday()
    AND log_comment = '$CLICKHOUSE_TEST_UNIQUE_NAME'
    AND type = 'QueryFinish'
    AND query LIKE 'SELECT count(), sum(length(a))%'
"
