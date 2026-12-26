#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test stops the sends of one replica: in a `Replicated` database the tables have replicas
# on the other servers as well, and the lagging replica can obtain the parts from them.

# The parts that a replica does not have are merged by another replica while the replica is not running.
# The replica has never seen those parts, and only the entry of the result tells since when their rows are in the table.
# The delay of the replica is counted from the time of the rows that it does not have:
# not from the time of the merge, which is later, and not from the time of the rows that it has, which is earlier.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    -- The parts are merged only by the queries.
    CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key
        SETTINGS max_replicated_merges_in_queue = 0;
    CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key
        SETTINGS max_replicated_merges_in_queue = 0;

    -- Both replicas have the first part.
    INSERT INTO r1 VALUES (0);
    SYSTEM SYNC REPLICA r2;
    SELECT 'rows on the second replica', count() FROM r2;

    -- The first replica does not send parts, so the second replica does not obtain anything when it starts.
    SYSTEM STOP REPLICATED SENDS r1;
    DETACH TABLE r2 SYNC;
"

# The first part is much older than the rows that the second replica is going to miss.
sleep 6
start_time=$($CLICKHOUSE_CLIENT -q "SELECT toUnixTimestamp(now())")

$CLICKHOUSE_CLIENT -q "INSERT INTO r1 VALUES (1)"

# The rows are much older than the merges.
sleep 3

$CLICKHOUSE_CLIENT -q "
    -- The parts are replaced twice: the result of the first merge is merged with one more part.
    OPTIMIZE TABLE r1 FINAL;
    INSERT INTO r1 VALUES (2);
    OPTIMIZE TABLE r1 FINAL;
    SELECT 'parts', arraySort(groupArray(name)) FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active;

    ATTACH TABLE r2;
    SYSTEM SYNC REPLICA r2 PULL;

    -- The replica does not have the rows that were inserted three seconds ago or earlier,
    -- but it has the rows of the first part, which was inserted six seconds before that.
    SELECT 'the replica has started', absolute_delay >= 3, absolute_delay <= toUnixTimestamp(now()) - $start_time + 3, queue_size
        FROM system.replicas WHERE database = currentDatabase() AND table = 'r2';

    SELECT count() FROM remote('127.0.0.1', currentDatabase(), r2)
        SETTINGS prefer_localhost_replica = 1, max_replica_delay_for_distributed_queries = 2,
            fallback_to_stale_replicas_for_distributed_queries = 0, enable_parallel_replicas = 0; -- { serverError ALL_REPLICAS_ARE_STALE }

    SYSTEM START REPLICATED SENDS r1;
    SYSTEM SYNC REPLICA r2;
    SELECT 'the replica has caught up', absolute_delay FROM system.replicas WHERE database = currentDatabase() AND table = 'r2';
    SELECT 'rows on the second replica', count() FROM r2;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
