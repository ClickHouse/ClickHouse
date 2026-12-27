#!/usr/bin/env bash
# Tags: long, no-parallel
# The singleton `MEMORY RESERVATION` resource is created and dropped by this test.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Two hash joins with a spill threshold run at once in one workload. Each fits under the soft limit alone, so neither spills by
# its own check, but together their tables do not. The tables come in the last round, after the right side ended: the
# scheduler must still be able to ask a join to spill then. Under a hard limit alone, neither query may be killed: the join
# that finds no room for its tables spills instead. The left side is small, so a query that built its tables in memory
# allocates almost nothing after that, when the spilling join may have taken the rest of the limit.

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
  $CLICKHOUSE_CLIENT "${settings[@]}" --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_$1_b" -q "$query" &
  wait
}

$CLICKHOUSE_CLIENT -q "CREATE OR REPLACE RESOURCE memory (MEMORY RESERVATION)"
$CLICKHOUSE_CLIENT -q "CREATE WORKLOAD $workload SETTINGS max_memory = '768Mi', max_memory_before_spill = '256Mi'"
run_two soft

# Under 448Mi only one join has room for its tables in memory, and the other spills with room to spare.
for limit in 512Mi 448Mi; do
  $CLICKHOUSE_CLIENT -q "CREATE OR REPLACE WORKLOAD $workload SETTINGS max_memory = '$limit'"
  run_two "hard_$limit"
done

# One join alone, under a hard limit too low for its tables even after it spills: it may finish or be killed, but a split that
# frees no memory must not repeat up to the bucket limit, as the write buffers of the files of the buckets take gigabytes.
$CLICKHOUSE_CLIENT -q "CREATE OR REPLACE WORKLOAD $workload SETTINGS max_memory = '64Mi'"
$CLICKHOUSE_CLIENT "${settings[@]}" --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_alone" -q "$query
SETTINGS grace_hash_join_initial_buckets = 1, temporary_files_buffer_size = 1048576, max_block_size = 65409" > /dev/null 2>&1

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
SELECT count(), sum(ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin']) > 0, sum(ProfileEvents['MemoryReservationSpilledBytes']) > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '${CLICKHOUSE_TEST_UNIQUE_NAME}_soft_%'"
$CLICKHOUSE_CLIENT -q "
SELECT count(), max(memory_usage) < 512 * 1024 * 1024
FROM system.query_log
WHERE current_database = currentDatabase() AND type != 'QueryStart' AND log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_alone'"
