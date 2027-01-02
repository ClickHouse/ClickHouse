#!/usr/bin/env bash
# Tags: no-parallel
# no-parallel: the server allows only one MASTER THREAD / WORKER THREAD resource at a time

# The data of `input` comes from a query of the same workload with one slot,
# so while the INSERT waits for its client, it must give the slot back.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORKLOAD="${CLICKHOUSE_DATABASE}_one_slot"
# Not per database: `CREATE OR REPLACE` then also replaces the resource of a killed run
RESOURCE="test_06507_cpu"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP WORKLOAD IF EXISTS ${WORKLOAD}" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP RESOURCE IF EXISTS ${RESOURCE}" 2>/dev/null
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE OR REPLACE RESOURCE ${RESOURCE} (MASTER THREAD, WORKER THREAD);
    CREATE WORKLOAD ${WORKLOAD} SETTINGS max_concurrent_threads = 1;
"

SETTINGS="workload = '${WORKLOAD}', use_concurrency_control = 1, max_threads = 1, max_execution_time = 60"

$CLICKHOUSE_CLIENT -q "
    SELECT number FROM numbers(20000) WHERE NOT ignore(arrayMap(i -> sipHash64(number, i), range(1000)))
    SETTINGS ${SETTINGS}, max_block_size = 1000 FORMAT TSV" |
    $CLICKHOUSE_CLIENT --max_insert_block_size=1000 --min_insert_block_size_rows=1 -q "
        INSERT INTO t SELECT x FROM input('x UInt64') SETTINGS ${SETTINGS} FORMAT TSV"

$CLICKHOUSE_CLIENT -q "SELECT count(), sum(x) FROM t"
$CLICKHOUSE_CLIENT -q "DROP TABLE t"
