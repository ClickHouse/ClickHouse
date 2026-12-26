#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test creates four replicas of a table in one server and reads the nodes of the table by its path.

# A merge of parts that are on different replicas. The parts to merge are selected by what is recorded in Keeper,
# also by a replica that has none of them. The result is produced by one replica, which reads the source parts
# that it does not have from other replicas, and it is fetched by the other replica that stores it.
# The replicas that do not store the result remove the source parts.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PARTS_PATH="/clickhouse/tables/$CLICKHOUSE_DATABASE/t/parts/all"

for i in 1 2 3 4; do
    $CLICKHOUSE_CLIENT --enable_distributed_merge_tree 1 -q "
        DROP TABLE IF EXISTS r$i SYNC;
        CREATE TABLE r$i (k UInt64, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r$i') ORDER BY k
            SETTINGS distributed_replicas_per_part = 2, max_replicated_merges_in_queue = 0;
    "
done

$CLICKHOUSE_CLIENT -q "
    INSERT INTO r1 SELECT number, toString(number) FROM numbers(1000);
    INSERT INTO r2 SELECT 1000 + number, toString(number) FROM numbers(1000);
    INSERT INTO r3 SELECT 2000 + number, toString(number) FROM numbers(1000);
    INSERT INTO r4 SELECT 3000 + number, toString(number) FROM numbers(1000);

    SYSTEM SYNC REPLICA r1;
    SYSTEM SYNC REPLICA r2;
    SYSTEM SYNC REPLICA r3;
    SYSTEM SYNC REPLICA r4;

    SELECT 'The parts before the merge', count() FROM system.zookeeper WHERE path = '$PARTS_PATH';

    -- The query waits until the result is produced, whichever replica produces it.
    OPTIMIZE TABLE r1 FINAL;

    SELECT 'The rows right after the merge', count(), sum(k) FROM r1;

    SYSTEM SYNC REPLICA r1;
    SYSTEM SYNC REPLICA r2;
    SYSTEM SYNC REPLICA r3;
    SYSTEM SYNC REPLICA r4;

    SELECT 'The parts after the merge', name FROM system.zookeeper WHERE path = '$PARTS_PATH';
    SELECT 'The replicas that have the result', count() FROM system.zookeeper WHERE path = '$PARTS_PATH/all_0_3_1' AND name LIKE 'replica:%';
"

# The replicas that do not store the result remove the source parts when the result is on enough replicas.
for _ in $(seq 1 300); do
    active_parts=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND active")
    [ "$active_parts" = "2" ] && break
    sleep 0.2
done

$CLICKHOUSE_CLIENT -q "
    SELECT 'The local parts of the replicas', name, count() FROM system.parts WHERE database = currentDatabase() AND active GROUP BY name ORDER BY name;

    SELECT 'r1', count(), sum(k), sum(length(v)) FROM r1;
    SELECT 'r2', count(), sum(k), sum(length(v)) FROM r2;
    SELECT 'r3', count(), sum(k), sum(length(v)) FROM r3;
    SELECT 'r4', count(), sum(k), sum(length(v)) FROM r4;

    SYSTEM FLUSH LOGS part_log;
    SELECT 'How many times the parts were merged', count() FROM system.part_log
        WHERE database = currentDatabase() AND event_type = 'MergeParts' AND part_name = 'all_0_3_1' AND error = 0;
    SELECT 'How many times the result was fetched', count() FROM system.part_log
        WHERE database = currentDatabase() AND event_type = 'DownloadPart' AND part_name = 'all_0_3_1' AND error = 0;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
    DROP TABLE r3 SYNC;
    DROP TABLE r4 SYNC;
"
