#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree
# no-replicated-database: the database adds replicas of each table, so a quorum of 3 can be reached
# no-shared-merge-tree: `insert_quorum` works only with `ReplicatedMergeTree`

# A materialized view can set `insert_quorum` for the write into its target table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Pinned, so that the number of streams does not depend on the machine.
SETTINGS="--async_insert=0 --max_threads=8 --max_threads_min_free_memory_per_thread=0 --max_insert_threads_min_free_memory_per_thread=0 --max_insert_threads=4 --parallel_view_processing=1 --use_strict_insert_block_limits=0 --insert_quorum=0 --insert_keeper_fault_injection_probability=0"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS mv;
    DROP TABLE IF EXISTS src;
    DROP TABLE IF EXISTS dst1 SYNC;
    DROP TABLE IF EXISTS dst2 SYNC;
    CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE dst1 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/dst', '1') ORDER BY x;
    CREATE TABLE dst2 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/dst', '2') ORDER BY x;
"

echo "a quorum of 3 cannot be reached with 2 replicas"
$CLICKHOUSE_CLIENT -q "CREATE MATERIALIZED VIEW mv TO dst1 AS SELECT x FROM src SETTINGS insert_quorum = 3"
$CLICKHOUSE_CLIENT $SETTINGS -q "INSERT INTO src VALUES (1)" 2>&1 | grep -o -m1 "TOO_FEW_LIVE_REPLICAS"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM dst1; DROP TABLE mv"

echo "sinks with a parallel quorum in the view: 4 for each table"
$CLICKHOUSE_CLIENT -q "CREATE MATERIALIZED VIEW mv TO dst1 AS SELECT x FROM src SETTINGS insert_quorum = 2, insert_quorum_parallel = 1"
$CLICKHOUSE_CLIENT $SETTINGS -q "EXPLAIN PIPELINE INSERT INTO src VALUES (1)" | grep -c "MergeTreeSink"
$CLICKHOUSE_CLIENT -q "DROP TABLE mv"

echo "sinks with a non-parallel quorum in the view: 1 for each table"
$CLICKHOUSE_CLIENT -q "CREATE MATERIALIZED VIEW mv TO dst1 AS SELECT x FROM src SETTINGS insert_quorum = 2, insert_quorum_parallel = 0"
$CLICKHOUSE_CLIENT $SETTINGS -q "EXPLAIN PIPELINE INSERT INTO src VALUES (1)" | grep -c "MergeTreeSink"

echo "both replicas have the rows as soon as the INSERT returns"
$CLICKHOUSE_CLIENT $SETTINGS -q "INSERT INTO src SELECT number FROM numbers(10)"
$CLICKHOUSE_CLIENT -q "SELECT (SELECT count() FROM dst1), (SELECT count() FROM dst2)"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE mv;
    DROP TABLE src;
    DROP TABLE dst1 SYNC;
    DROP TABLE dst2 SYNC;
"
