#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table.
# no-parallel, no-fasttest: the test enables a fail point.

# A replica finds out about the new parts from Keeper. A replica that has lost its session with Keeper does not know
# what it is missing, so it must not look up to date: its delay is the time since its last synchronization with Keeper,
# and a query from a Distributed table does not consider such a replica fresh.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT=simple_replicated_merge_tree_session_expired
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

SETTINGS="prefer_localhost_replica = 1, max_replica_delay_for_distributed_queries = 1, enable_parallel_replicas = 0"

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS d;
    DROP TABLE IF EXISTS r1 SYNC;

    -- The replica checks its session every second.
    CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key
        SETTINGS zookeeper_session_expiration_check_period = 1;

    -- Both replicas of the shard of this cluster are this server, so they are the same table.
    CREATE TABLE d AS r1 ENGINE = Distributed(test_cluster_one_shard_two_replicas, currentDatabase(), r1);

    INSERT INTO r1 VALUES (1);

    SELECT 'the replica has a session', is_readonly, absolute_delay FROM system.replicas WHERE database = currentDatabase() AND table = 'r1';
    SELECT 'stale replicas are not allowed', count() FROM d SETTINGS $SETTINGS, fallback_to_stale_replicas_for_distributed_queries = 0;

    -- The replica behaves as if it has lost the session and cannot get a new one.
    SYSTEM ENABLE FAILPOINT $FAILPOINT;
"

for _ in {1..600}
do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'r1'")" == "1" ] && break
    sleep 0.1
done

# The delay of the replica is measured in seconds, and it grows from the last synchronization, which was not long ago.
for _ in {1..50}
do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT absolute_delay >= 2 FROM system.replicas WHERE database = currentDatabase() AND table = 'r1'")" == "1" ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "
    SELECT 'the replica has no session', is_readonly, absolute_delay >= 2 FROM system.replicas WHERE database = currentDatabase() AND table = 'r1';

    -- The other replica is not better than the local one: the query reads what the stale replica has.
    SELECT 'stale replicas are allowed', count() FROM d SETTINGS $SETTINGS, fallback_to_stale_replicas_for_distributed_queries = 1;
    SELECT 'stale replicas are not allowed', count() FROM d SETTINGS $SETTINGS, fallback_to_stale_replicas_for_distributed_queries = 0; -- { serverError ALL_REPLICAS_ARE_STALE }

    SYSTEM DISABLE FAILPOINT $FAILPOINT;

    -- The replica gets a session at once, without waiting for the next attempt.
    SYSTEM RESTART REPLICA r1;

    SELECT 'the replica has a session again', is_readonly, absolute_delay FROM system.replicas WHERE database = currentDatabase() AND table = 'r1';
    SELECT 'stale replicas are not allowed', count() FROM d SETTINGS $SETTINGS, fallback_to_stale_replicas_for_distributed_queries = 0;

    DROP TABLE d;
    DROP TABLE r1 SYNC;
"
