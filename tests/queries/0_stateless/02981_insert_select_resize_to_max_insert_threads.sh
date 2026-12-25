#!/usr/bin/env bash
# Tags: no-random-settings

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh


${CLICKHOUSE_CLIENT} -q """
    CREATE TABLE t1_local
    (
        n UInt64,
    )
    ENGINE = MergeTree
    ORDER BY n;

    CREATE TABLE t3_dist
    (
        n UInt64,
    )
    ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), 't1_local', rand());

    CREATE TABLE t4_pr
    (
        n UInt64,
    )
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/02981_insert_select', '1')
    ORDER BY n;

    SYSTEM STOP MERGES t1_local;

    INSERT INTO t1_local SELECT * FROM numbers_mt(1e6);

    -- A read from an empty table has one stream. An insert with one input stream into a Distributed table
    -- keeps a single sink to preserve the input order, so the table must have data to check the resize.
    SYSTEM STOP MERGES t4_pr;

    INSERT INTO t4_pr SELECT * FROM numbers_mt(1e6);
"""

max_insert_threads=8

# The pipeline shape depends on the exact thread count;
# disable the free-memory limiter (max_threads_min_free_memory_per_thread,
# max_insert_threads_min_free_memory_per_thread) to keep `max_insert_threads`
# at the requested value regardless of concurrent memory pressure.
# Without these flags the test is flaky on `per_test_coverage` and other
# memory-constrained builds. See PR #100383.
# Also disable lowering of the auto `max_threads` (which caps `max_insert_threads`)
# to the fair share of CPU slots, which depends on the concurrently running tests.
NO_MEM_THROTTLE='--max_threads_min_free_memory_per_thread=0 --max_insert_threads_min_free_memory_per_thread=0 --use_concurrency_control_for_max_threads=0 --parallel_view_processing=1'

echo "inserting into a remote table from local with concurrency equal to max_insert_threads"
${CLICKHOUSE_CLIENT} --max_insert_threads "$max_insert_threads" $NO_MEM_THROTTLE -q """
    EXPLAIN PIPELINE
    INSERT INTO t3_dist
    SELECT * FROM t1_local;
""" | grep -v -e EmptySink -e InsertCommitSink | grep -c Sink

echo "inserting into a remote table from remote with concurrency max_insert_threads"
${CLICKHOUSE_CLIENT} --max_insert_threads "$max_insert_threads" $NO_MEM_THROTTLE --parallel_distributed_insert_select 0 -q """
    EXPLAIN PIPELINE
    INSERT INTO t3_dist
    SELECT * FROM t3_dist;
""" | grep -v -e EmptySink -e InsertCommitSink | grep -c Sink

echo "inserting into a remote table from remote (reading with parallel replicas) with concurrency max_insert_threads"
${CLICKHOUSE_CLIENT} --max_insert_threads "$max_insert_threads" $NO_MEM_THROTTLE --enable_parallel_replicas 2 --cluster_for_parallel_replicas 'parallel_replicas' --max_parallel_replicas 3 -q """
    EXPLAIN PIPELINE
    INSERT INTO t3_dist
    SELECT * FROM t4_pr;
""" | grep -v -e EmptySink -e InsertCommitSink | grep -c Sink
