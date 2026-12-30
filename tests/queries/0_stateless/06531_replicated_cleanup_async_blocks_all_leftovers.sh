#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-fasttest, no-shared-merge-tree
# Tag zookeeper: ReplicatedMergeTree needs a Keeper
# Tag no-replicated-database: the explicit ZooKeeper path is used as is
# Tag no-fasttest: the fasttest build runs without a Keeper
# Tag no-shared-merge-tree: the test reads the ZooKeeper layout of ReplicatedMergeTree

# `async_blocks` is the legacy directory of async-insert deduplication hashes. Only replicas of an
# older version still write it during a rolling upgrade; the current leader drains it. Its entries
# can therefore be leftovers of a previous server version, and such a leftover can have children.
# `replicated_deduplication_window_for_async_inserts = 0` "retains none of them - the next cleanup
# pass removes every entry" (the documentation of the setting in
# src/Storages/MergeTree/MergeTreeSettings.cpp), so one pass has to clear the whole directory.
# Every entry here has a child: the leader removes each of them on its own and never collects one in
# the batch of removals, so the pass ends with nothing left to send as a batch. Check that the
# directory still ends up empty and that the pass leaves the deduplication of ordinary inserts,
# which uses `deduplication_hashes`, untouched.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLICKHOUSE_TEST_ZOOKEEPER_PREFIX="${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/${CLICKHOUSE_DATABASE}"
ZK_PATH="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t_async_blocks_leftovers"
ASYNC_BLOCKS="$ZK_PATH/async_blocks"
COUNT_ASYNC_BLOCKS="SELECT count() FROM system.zookeeper WHERE path = '$ASYNC_BLOCKS'"
POLL_TRIES=300
POLL_INTERVAL=0.2
INSERT_SETTINGS=(--async_insert=0 --insert_keeper_fault_injection_probability=0 --max_insert_threads=1)

# Bounded poll: wait until the counting query $1 returns $2.
function wait_for_count()
{
    local i
    for ((i = 0; i < POLL_TRIES; i++)); do
        [ "$($CLICKHOUSE_CLIENT -q "$1")" = "$2" ] && return
        sleep "$POLL_INTERVAL"
    done
}

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_async_blocks_leftovers SYNC"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_async_blocks_leftovers (n UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t_async_blocks_leftovers', '{replica}')
    ORDER BY n
    SETTINGS replicated_deduplication_window_for_async_inserts = 0, cleanup_delay_period = 1,
             cleanup_delay_period_random_add = 0, cleanup_thread_preferred_points_per_iteration = 0"

# Three leftover entries, each with a child. The sink of system.zookeeper creates the missing
# parents of a path in the same ZooKeeper transaction as the node itself, so each entry and its
# child appear together and the leader can never see one of the entries without a child.
$CLICKHOUSE_CLIENT "${INSERT_SETTINGS[@]}" -q "
    INSERT INTO system.zookeeper (path, name, value) VALUES
        ('$ASYNC_BLOCKS/leftover_1', 'part', ''), ('$ASYNC_BLOCKS/leftover_2', 'part', ''),
        ('$ASYNC_BLOCKS/leftover_3', 'part', '')"

wait_for_count "$COUNT_ASYNC_BLOCKS" 0
$CLICKHOUSE_CLIENT -q "$COUNT_ASYNC_BLOCKS"

# The deduplication of ordinary inserts is kept: the second insert of the same block is a duplicate.
$CLICKHOUSE_CLIENT "${INSERT_SETTINGS[@]}" --insert_deduplication_token=live -q "
    INSERT INTO t_async_blocks_leftovers SELECT number FROM numbers(3)"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t_async_blocks_leftovers"
$CLICKHOUSE_CLIENT "${INSERT_SETTINGS[@]}" --insert_deduplication_token=live -q "
    INSERT INTO t_async_blocks_leftovers SELECT number FROM numbers(3)"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t_async_blocks_leftovers"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_async_blocks_leftovers SYNC"
