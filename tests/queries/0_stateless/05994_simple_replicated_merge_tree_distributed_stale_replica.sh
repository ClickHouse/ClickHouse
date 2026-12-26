#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table.

# A query from a Distributed table whose local replica is stale looks for a better replica among the other replicas of the shard,
# and it compares their delays with the delay of the local table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS d;
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
    CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

    -- Both replicas of the shard of this cluster are this server, so they are the same table.
    CREATE TABLE d AS r2 ENGINE = Distributed(test_cluster_one_shard_two_replicas, currentDatabase(), r2);

    SYSTEM STOP FETCHES r2;
    INSERT INTO r1 VALUES (1);
    SYSTEM SYNC REPLICA r2 PULL;
"

# The delay of the replica is measured in seconds.
for _ in {1..600}
do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT absolute_delay >= 2 FROM system.replicas WHERE database = currentDatabase() AND table = 'r2'")" == "1" ] && break
    sleep 0.1
done

SETTINGS="prefer_localhost_replica = 1, max_replica_delay_for_distributed_queries = 1, enable_parallel_replicas = 0"

$CLICKHOUSE_CLIENT -q "
    SELECT 'r2 is stale', absolute_delay >= 2 FROM system.replicas WHERE database = currentDatabase() AND table = 'r2';

    -- The other replica is not better than the local one: the query reads what the stale replica has.
    SELECT 'stale replicas are allowed', count() FROM d SETTINGS $SETTINGS, fallback_to_stale_replicas_for_distributed_queries = 1;
    SELECT 'stale replicas are not allowed', count() FROM d SETTINGS $SETTINGS, fallback_to_stale_replicas_for_distributed_queries = 0; -- { serverError ALL_REPLICAS_ARE_STALE }

    SYSTEM START FETCHES r2;
    SYSTEM SYNC REPLICA r2;
    SELECT 'r2 is not stale', count() FROM d SETTINGS $SETTINGS, fallback_to_stale_replicas_for_distributed_queries = 0;

    DROP TABLE d;
    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
