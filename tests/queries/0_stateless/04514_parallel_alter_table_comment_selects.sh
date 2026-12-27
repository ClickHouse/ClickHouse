#!/usr/bin/env bash
# Tags: no-fasttest, long
# Tag no-fasttest: a concurrency stress test.

# Regression test for issue #104692: `ALTER TABLE ... MODIFY COMMENT` replaces the `.sql` file of the table
# while another query reads it. With metadata on object storage (the "db disk" jobs) the replacement deletes
# the old object and copies the new file to the same key, and a read buffer that took the size of the old
# object failed the assertion `file_offset_of_buffer_end <= getFileSize()`.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

set -e

TIMELIMIT=5

$CLICKHOUSE_CLIENT -q "
  CREATE TABLE dst (a UInt64, b String) ENGINE = MergeTree ORDER BY a;
  CREATE TABLE t (a UInt64, b String) ENGINE = Buffer(currentDatabase(), dst, 1, 1, 1, 100, 1000, 1000000, 10000000);
"

# Every ALTER makes the file longer than the previous one, only a longer file breaks the assertion.
alters=$(for len in $(seq 3 3 300); do echo "ALTER TABLE t MODIFY COMMENT '$(printf 'x%.0s' $(seq "$len"))'"; done)
select="SELECT create_table_query FROM system.tables WHERE database = currentDatabase() AND name = 't' FORMAT Null"

# The output is printed only if a query fails, then the test fails too.
function run_queries()
{
  local connections=$1 queries=$2 output
  output=$($CLICKHOUSE_BENCHMARK -d 0 -t $TIMELIMIT -c "$connections" <<< "$queries" 2>&1) || echo "$output"
}

run_queries 1 "$alters" &
run_queries 32 "$select" &
wait

# The race is rare, so also check that the file is read neither by `AsynchronousBoundedReadBuffer`
# nor by `ReaderExecutor`: both take the size in advance.
for use_reader_executor in 0 1; do
  $CLICKHOUSE_CLIENT --log_queries 1 --use_reader_executor $use_reader_executor -q "SHOW CREATE TABLE t FORMAT Null"
done

$CLICKHOUSE_CLIENT -q "
  SYSTEM FLUSH LOGS query_log;

  SELECT
    ProfileEvents['RemoteFSPrefetchedReads'] + ProfileEvents['RemoteFSUnprefetchedReads'] AS async_reads,
    ProfileEvents['ReaderExecutorSourceRequests'] AS executor_reads
  FROM system.query_log
  WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query LIKE 'SHOW CREATE TABLE t%'
  ORDER BY event_time_microseconds;

  DROP TABLE t;
  DROP TABLE dst;
"
