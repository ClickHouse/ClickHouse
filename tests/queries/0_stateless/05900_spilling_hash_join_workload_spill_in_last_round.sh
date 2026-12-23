#!/usr/bin/env bash
# Tags: long, no-parallel
# The singleton `MEMORY RESERVATION` resource is created and dropped by this test.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

# Two joins run at once in one workload. Each fits under the soft limit alone, but not both. They build their tables
# after reading the last right block, and the scheduler must still be able to make one spill then. Under a hard limit
# alone, neither may be killed: the join that finds no room spills instead.

workload=w_$CLICKHOUSE_TEST_UNIQUE_NAME

function cleanup()
{
  $CLICKHOUSE_CLIENT -q "DROP WORKLOAD IF EXISTS $workload" >& /dev/null || :
  $CLICKHOUSE_CLIENT -q "DROP RESOURCE IF EXISTS memory" >& /dev/null || :
}
trap cleanup EXIT

settings=(
  --workload "$workload"
  --max_threads 1
  --max_rows_to_read 0
  --max_bytes_to_read 0
  --min_bytes_to_spill 5Mi
  --join_algorithm 'hash'
  --query_plan_join_swap_table false
  --max_bytes_ratio_before_external_join 0
  --max_bytes_before_external_join 1Ti
)
query="SELECT count() FROM numbers(10) l INNER JOIN numbers(5e6) r USING (number)"

function run_two()
{
  $CLICKHOUSE_CLIENT "${settings[@]}" --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_$1_a" -q "$query" &
  local first=$!
  $CLICKHOUSE_CLIENT "${settings[@]}" --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_$1_b" -q "$query" &
  local second=$! status=0
  wait "$first" || status=$?
  wait "$second" || status=$?
  return "$status"
}

$CLICKHOUSE_CLIENT -q "CREATE OR REPLACE RESOURCE memory (MEMORY RESERVATION)"
$CLICKHOUSE_CLIENT -q "CREATE WORKLOAD $workload SETTINGS max_memory = '768Mi', max_memory_before_spill = '256Mi'"
run_two soft

# Under 448Mi only one join has room for its tables in memory, and the other spills with room to spare.
for limit in 512Mi 448Mi; do
  $CLICKHOUSE_CLIENT -q "CREATE OR REPLACE WORKLOAD $workload SETTINGS max_memory = '$limit'"
  run_two "hard_$limit"
done

# One join alone, under a hard limit too low even after it spills: it may finish or be killed. A split that frees
# nothing must not repeat up to the bucket limit, because the write buffers of the bucket files would take gigabytes.
$CLICKHOUSE_CLIENT -q "CREATE OR REPLACE WORKLOAD $workload SETTINGS max_memory = '64Mi'"
$CLICKHOUSE_CLIENT "${settings[@]}" --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_alone" -q "$query
SETTINGS grace_hash_join_initial_buckets = 1, temporary_files_buffer_size = 1048576, max_block_size = 65409" > /dev/null 2>&1 || :

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
SELECT count(), sum(ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin']) > 0, sum(ProfileEvents['MemoryReservationSpilledBytes']) > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '${CLICKHOUSE_TEST_UNIQUE_NAME}_soft_%'"
$CLICKHOUSE_CLIENT -q "
SELECT count(), max(memory_usage) < 512 * 1024 * 1024
FROM system.query_log
WHERE current_database = currentDatabase() AND type != 'QueryStart' AND log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_alone'
  AND (type = 'QueryFinish' OR errorCodeToName(exception_code) IN ('MEMORY_RESERVATION_KILLED', 'MEMORY_LIMIT_EXCEEDED'))"
