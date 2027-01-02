#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test creates five replicas of a table in one server and reads the nodes of the table by its path.

# A replica that does not store parts (a stateless compute replica) and the availability zones of the replicas.
# The parts that the compute replica writes are obtained by two replicas in different availability zones,
# and then the compute replica removes them. It still reads all rows of the table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PARTS_PATH="/clickhouse/tables/$CLICKHOUSE_DATABASE/t/parts/all"

# The replica `r1` does not store parts. The replicas `r2` and `r3` are in the zone `a`, `r4` and `r5` are in the zone `b`.
$CLICKHOUSE_CLIENT --enable_distributed_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;
    DROP TABLE IF EXISTS r3 SYNC;
    DROP TABLE IF EXISTS r4 SYNC;
    DROP TABLE IF EXISTS r5 SYNC;

    CREATE TABLE r1 (k UInt64, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY k
        SETTINGS distributed_replicas_per_part = 2, distributed_availability_zones_per_part = 2, max_replicated_merges_in_queue = 0,
            distributed_store_parts = 0, distributed_availability_zone = 'a';
    CREATE TABLE r2 (k UInt64, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY k
        SETTINGS distributed_replicas_per_part = 2, distributed_availability_zones_per_part = 2, max_replicated_merges_in_queue = 0,
            distributed_availability_zone = 'a';
    CREATE TABLE r3 (k UInt64, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r3') ORDER BY k
        SETTINGS distributed_replicas_per_part = 2, distributed_availability_zones_per_part = 2, max_replicated_merges_in_queue = 0,
            distributed_availability_zone = 'a';
    CREATE TABLE r4 (k UInt64, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r4') ORDER BY k
        SETTINGS distributed_replicas_per_part = 2, distributed_availability_zones_per_part = 2, max_replicated_merges_in_queue = 0,
            distributed_availability_zone = 'b';
    CREATE TABLE r5 (k UInt64, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r5') ORDER BY k
        SETTINGS distributed_replicas_per_part = 2, distributed_availability_zones_per_part = 2, max_replicated_merges_in_queue = 0,
            distributed_availability_zone = 'b';

    INSERT INTO r1 SELECT number, toString(number) FROM numbers(1000);
    INSERT INTO r1 SELECT 1000 + number, toString(number) FROM numbers(1000);
    INSERT INTO r1 SELECT 2000 + number, toString(number) FROM numbers(1000);
    INSERT INTO r1 SELECT 3000 + number, toString(number) FROM numbers(1000);
    INSERT INTO r2 SELECT 4000 + number, toString(number) FROM numbers(1000);
    INSERT INTO r4 SELECT 5000 + number, toString(number) FROM numbers(1000);

    SYSTEM SYNC REPLICA r1;
    SYSTEM SYNC REPLICA r2;
    SYSTEM SYNC REPLICA r3;
    SYSTEM SYNC REPLICA r4;
    SYSTEM SYNC REPLICA r5;
"

# The compute replica removes its parts when the other replicas have them.
for _ in $(seq 1 300); do
    active_parts=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active")
    [ "$active_parts" = "0" ] && break
    sleep 0.2
done

$CLICKHOUSE_CLIENT -q "
    SELECT 'The local parts of the compute replica', count() FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active;

    SELECT 'The parts: the number of replicas, whether the compute replica has it, whether the replicas are in both zones';
    SELECT
        substring(path, length('$PARTS_PATH/') + 1) AS part,
        count(),
        has(groupArray(name), 'replica:r1'),
        hasAny(groupArray(name), ['replica:r2', 'replica:r3']) AND hasAny(groupArray(name), ['replica:r4', 'replica:r5'])
    FROM system.zookeeper
    WHERE path IN (SELECT '$PARTS_PATH/' || name FROM system.zookeeper WHERE path = '$PARTS_PATH')
    GROUP BY part
    ORDER BY part;

    SELECT 'The compute replica', count(), sum(k) FROM r1;
    SELECT 'The compute replica reads the parts by itself', count(), sum(k) FROM r1 SETTINGS distributed_merge_tree_read_with_remote_io = 1;
    SELECT 'Another replica', count(), sum(k) FROM r5;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
    DROP TABLE r3 SYNC;
    DROP TABLE r4 SYNC;
    DROP TABLE r5 SYNC;
"
