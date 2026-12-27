#!/usr/bin/env bash
# Tags: long, no-parallel
# The singleton `MEMORY RESERVATION` resource is created and dropped by these tests.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

workload=w_$CLICKHOUSE_TEST_UNIQUE_NAME
table=result_$CLICKHOUSE_TEST_UNIQUE_NAME
fifo=$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.fifo
block=$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.native
query_id=
fifo_fd=

function cleanup()
{
  [[ -n $fifo_fd ]] && exec {fifo_fd}>&-
  [[ -n $query_id ]] && $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '$query_id' SYNC FORMAT Null" >& /dev/null
  $CLICKHOUSE_CLIENT -nm -q "DROP WORKLOAD IF EXISTS $workload; DROP TABLE IF EXISTS $table" >& /dev/null || :
  $CLICKHOUSE_CLIENT -q "DROP RESOURCE IF EXISTS memory" >& /dev/null || :
  rm -f "$fifo" "$block"
}
trap cleanup EXIT

function metric()
{
  $CLICKHOUSE_CLIENT -q "SELECT ProfileEvents['$1'] FROM system.processes WHERE query_id = '$query_id'"
}

# An insert of a radix `uniqExact` reads one block of keys and then waits for more input, so its route transform keeps the
# keys and stays unfinished. The source of `input` blocks its thread while it waits, so the second thread runs the spills. A soft limit below the memory of the keys then makes the stream spill them all. With its keys
# on disk, the stream has nothing to spill until more input arrives, so the spilling stops.
function run_case()
{
  local name=$1 rows=$2
  shift 2
  query_id=q_${name}_$CLICKHOUSE_TEST_UNIQUE_NAME
  echo "$name"

  $CLICKHOUSE_CLIENT -nm -q "
  CREATE OR REPLACE WORKLOAD $workload SETTINGS max_memory = '512Mi';
  TRUNCATE TABLE $table;
  "
  $CLICKHOUSE_CLIENT -q "SELECT number FROM numbers($rows) SETTINGS max_block_size = $rows FORMAT Native" > "$block"

  rm -f "$fifo"
  mkfifo "$fifo"
  $CLICKHOUSE_CLIENT --query_id "$query_id" --workload "$workload" --max_threads 2 \
    --optimize_uniq_exact_radix_partitioning 1 --collect_hash_table_stats_during_aggregation 0 \
    --max_bytes_ratio_before_external_group_by 0 "$@" \
    --max_insert_block_size "$rows" --min_insert_block_size_rows 0 --min_insert_block_size_bytes 0 --input_format_parallel_parsing 0 \
    -q "INSERT INTO $table SELECT uniqExact(number) FROM input('number UInt64') UNION ALL SELECT toUInt64(0) FORMAT Native" < "$fifo" &
  # Not a fixed descriptor: `clickhouse-test --trace` writes the bash trace to descriptor 3.
  exec {fifo_fd}>"$fifo"
  cat "$block" >&"$fifo_fd"

  for _ in {1..600}; do
    [[ $(metric MemoryReservationReclaimableBytes) -gt 1048576 ]] && break
  done
  echo "reclaimable: $([[ $(metric MemoryReservationReclaimableBytes) -gt 1048576 ]] && echo 1 || echo 0)"

  $CLICKHOUSE_CLIENT -q "CREATE OR REPLACE WORKLOAD $workload SETTINGS max_memory = '512Mi', max_memory_before_spill = '2Mi'"
  for _ in {1..600}; do
    [[ $(metric MemoryReservationSpilledBytes) -gt 0 ]] && break
  done
  echo "spilled: $([[ $(metric MemoryReservationSpilledBytes) -gt 0 ]] && echo 1 || echo 0)"

  local previous=-1 current stable
  for _ in {1..100}; do
    current=$(metric MemoryReservationSpillingMicroseconds)
    [[ $current == "$previous" ]] && break
    previous=$current
  done
  stable=$previous
  for _ in {1..20}; do
    current=$(metric MemoryReservationSpillingMicroseconds)
  done
  echo "spilling stopped: $([[ $current == "$stable" ]] && echo 1 || echo 0)"

  exec {fifo_fd}>&-
  fifo_fd=
  wait
  query_id=
  $CLICKHOUSE_CLIENT -q "SELECT n FROM $table ORDER BY n"
}

$CLICKHOUSE_CLIENT -nm -q "
CREATE OR REPLACE RESOURCE memory (MEMORY RESERVATION);
CREATE OR REPLACE WORKLOAD $workload SETTINGS max_memory = '512Mi';
CREATE TABLE $table (n UInt64) ENGINE = Memory;
"

# Every spill request is honoured, down to the last keys.
run_case no_static_threshold 262144 --min_bytes_to_spill 0 --max_bytes_before_external_group_by 0
# The static threshold is far above the workload soft limit: a request still writes the keys instead of compacting them.
run_case high_static_threshold 125000 --min_bytes_to_spill 128Ki --max_bytes_before_external_group_by 1Gi
