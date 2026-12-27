#!/usr/bin/env bash
# Tags: no-parallel
# no-parallel: the server allows only one CPU resource at a time

# A materialized view runs its SELECT over every inserted block in a nested pipeline executor, on a thread of the
# insert's executor, which already runs on a CPU lease. The nested executor must not take a CPU slot of its own:
# in a workload with one slot it would wait for the slot that this thread holds.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORKLOAD="${CLICKHOUSE_DATABASE}_one_slot"
# Not per database: `CREATE OR REPLACE` then also replaces the resource of a killed run
RESOURCE="test_06191_cpu"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id LIKE '${CLICKHOUSE_DATABASE}_insert_%' FORMAT Null" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP WORKLOAD IF EXISTS ${WORKLOAD}" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP RESOURCE IF EXISTS ${RESOURCE}" 2>/dev/null
}
trap cleanup EXIT

# The aggregation in the view makes its SELECT over one block take several CPU quanta.
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE src (k UInt64, s String) ENGINE = MergeTree ORDER BY k;
    CREATE TABLE dst (k UInt64, h UInt64) ENGINE = MergeTree ORDER BY k;
    CREATE MATERIALIZED VIEW mv TO dst AS SELECT k % 10 AS k, sum(cityHash64(repeat(s, 30))) AS h FROM src GROUP BY k;

    CREATE OR REPLACE RESOURCE ${RESOURCE} (CONSUME CPU);
    CREATE WORKLOAD ${WORKLOAD} SETTINGS max_concurrent_threads = 1;
"

SETTINGS="SETTINGS workload = '${WORKLOAD}', use_concurrency_control = 1, max_threads = 1, max_insert_threads = 1,
    use_async_executor_for_materialized_views = 0, max_block_size = 1000000, min_insert_block_size_rows = 1000000"

# The client parses the data of the asynchronous INSERT. Randomized parallel parsing with tiny chunks
# (`min_chunk_bytes_for_parallel_parsing = 1024`) makes it slower than the timeout under sanitizers.
insert()
{
    timeout 60 $CLICKHOUSE_CLIENT --input_format_parallel_parsing 0 --query_id "${CLICKHOUSE_DATABASE}_insert_$1" -q "$2" \
        || echo "The query has failed or has not finished"
}

inserts()
{
    $CLICKHOUSE_CLIENT -q "TRUNCATE TABLE src; TRUNCATE TABLE dst"

    echo "INSERT SELECT"
    insert "select_$1" "INSERT INTO src ${SETTINGS} SELECT number, toString(number) FROM numbers(1000000)"

    echo "asynchronous INSERT"
    seq 1000000 1999999 | awk '{print $1 "\t" $1}' | insert "async_$1" "INSERT INTO src ${SETTINGS},
        async_insert = 1, wait_for_async_insert = 1, async_insert_busy_timeout_max_ms = 100,
        async_insert_max_data_size = 100000000 FORMAT TSV"

    $CLICKHOUSE_CLIENT -q "SELECT count() FROM src; SELECT uniqExact(k) FROM dst"
}

inserts one_slot
