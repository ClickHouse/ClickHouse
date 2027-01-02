#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test creates three replicas of a table in one server and reads the nodes of the table by its path.

# A replica stops working. After `distributed_inactive_replica_timeout` it does not count as a replica that stores its parts,
# and the other replicas obtain the parts that are stored by too few replicas without it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PARTS_PATH="/clickhouse/tables/$CLICKHOUSE_DATABASE/t/parts/all"

for i in 1 2 3; do
    $CLICKHOUSE_CLIENT --enable_distributed_merge_tree 1 -q "
        DROP TABLE IF EXISTS r$i SYNC;
        CREATE TABLE r$i (k UInt64, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r$i') ORDER BY k
            SETTINGS distributed_replicas_per_part = 2, distributed_inactive_replica_timeout = 1, max_replicated_merges_in_queue = 0;
    "
done

# How many parts are on two of the replicas `r2` and `r3`.
parts_on_other_replicas="
    SELECT count() FROM
    (
        SELECT path FROM system.zookeeper
        WHERE path IN (SELECT '$PARTS_PATH/' || name FROM system.zookeeper WHERE path = '$PARTS_PATH') AND name IN ('replica:r2', 'replica:r3')
        GROUP BY path
        HAVING count() = 2
    )"

$CLICKHOUSE_CLIENT -q "
    INSERT INTO r1 SELECT number, toString(number) FROM numbers(1000);
    INSERT INTO r1 SELECT 1000 + number, toString(number) FROM numbers(1000);
    INSERT INTO r1 SELECT 2000 + number, toString(number) FROM numbers(1000);
    INSERT INTO r1 SELECT 3000 + number, toString(number) FROM numbers(1000);

    SYSTEM SYNC REPLICA r1;
    SYSTEM SYNC REPLICA r2;
    SYSTEM SYNC REPLICA r3;

    SELECT 'The parts and the replicas that have each of them', count(), min(replicas), max(replicas) FROM
    (
        SELECT path, countIf(name LIKE 'replica:%') AS replicas FROM system.zookeeper
        WHERE path IN (SELECT '$PARTS_PATH/' || name FROM system.zookeeper WHERE path = '$PARTS_PATH')
        GROUP BY path
    );

    -- The first replica has written the parts, so every part is on it and on one of the other replicas.
    SELECT 'The parts that are on both of the other replicas';
    $parts_on_other_replicas;

    DETACH TABLE r1;
"

for _ in $(seq 1 300); do
    [ "$($CLICKHOUSE_CLIENT -q "$parts_on_other_replicas")" = "4" ] && break
    sleep 0.2
done

$CLICKHOUSE_CLIENT -q "
    SELECT 'The parts that are on both of the other replicas after the first replica has stopped';
    $parts_on_other_replicas;

    SELECT 'r2', count(), sum(k) FROM r2;
    SELECT 'r3', count(), sum(k) FROM r3;

    ATTACH TABLE r1;
    SYSTEM SYNC REPLICA r1;
    SELECT 'r1', count(), sum(k) FROM r1;

    -- The replica has kept its parts.
    SELECT 'The local parts of the first replica', count() FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
    DROP TABLE r3 SYNC;
"
