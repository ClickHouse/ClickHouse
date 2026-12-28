#!/usr/bin/env bash
# Tags: long, no-parallel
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

# The shuffle that can replace the sorting by `rand` does not spill, so it must not be used when the workload decides on
# spilling. Without spilling, the sorted rows do not fit into `max_memory_usage`.
settings=(
  --workload "$workload"
  --enable_workload_memory_spilling 1
  --query_plan_enable_optimizations 1
  --query_plan_use_shuffle_for_order_by_rand 1
  --max_rows_to_read 0
  --max_threads 1
  --min_bytes_to_spill 0
  --max_bytes_before_external_sort 0
  --max_bytes_ratio_before_external_sort 0
  --max_memory_usage 128Mi
  --log_comment "$CLICKHOUSE_TEST_UNIQUE_NAME"
)
$CLICKHOUSE_CLIENT -nm "${settings[@]}" -q "
CREATE OR REPLACE RESOURCE memory (MEMORY RESERVATION);
CREATE OR REPLACE WORKLOAD $workload SETTINGS max_memory = '1Gi', max_memory_before_spill = '16Mi';
SELECT number FROM numbers(20e6) ORDER BY rand() FORMAT Null;
SELECT number FROM numbers(20e6) ORDER BY rand64() FORMAT Null;
"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
SELECT type, ProfileEvents['MemoryReservationSpilledBytes'] > 0, ProfileEvents['ExternalSortWritePart'] > 0
FROM system.query_log
WHERE current_database = currentDatabase()
    AND event_date >= yesterday()
    AND log_comment = '$CLICKHOUSE_TEST_UNIQUE_NAME'
    AND type != 'QueryStart'
    AND query LIKE 'SELECT number%'
ORDER BY event_time_microseconds
"
