#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-object-storage
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test creates three replicas of a table in one server and reads the nodes of the table by its path.
# no-object-storage: the test defines a local disk for its tables.

# A disk that is shared between the replicas. A part that a replica has written to such a disk is recorded in Keeper
# by the node `disk:{disk}` of the part, and it does not have to be stored by other replicas: every replica reads it from the disk,
# also when the replica that has written it does not work.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PARTS_PATH="/clickhouse/tables/$CLICKHOUSE_DATABASE/t/parts/all"
DISK="shared_disk_$CLICKHOUSE_DATABASE"

# The first replica is on the shared disk, and the other replicas are on the default disk.
$CLICKHOUSE_CLIENT --enable_distributed_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;
    DROP TABLE IF EXISTS r3 SYNC;

    CREATE TABLE r1 (k UInt64, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY k
        SETTINGS distributed_replicas_per_part = 2, distributed_shared_disks = '$DISK', max_replicated_merges_in_queue = 0,
            distributed_inactive_replica_timeout = 1, disk = disk(name = '$DISK', type = 'local', path = '${CLICKHOUSE_DISKS_FILES}/$DISK/');
    CREATE TABLE r2 (k UInt64, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY k
        SETTINGS distributed_replicas_per_part = 2, distributed_shared_disks = '$DISK', max_replicated_merges_in_queue = 0,
            distributed_inactive_replica_timeout = 1;
    CREATE TABLE r3 (k UInt64, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r3') ORDER BY k
        SETTINGS distributed_replicas_per_part = 2, distributed_shared_disks = '$DISK', max_replicated_merges_in_queue = 0,
            distributed_inactive_replica_timeout = 1;

    INSERT INTO r1 SELECT number, toString(number) FROM numbers(1000);
    INSERT INTO r1 SELECT 1000 + number, toString(number) FROM numbers(1000);
    -- A part that is written to the default disk is stored by two replicas.
    INSERT INTO r2 SELECT 2000 + number, toString(number) FROM numbers(1000);
"

$CLICKHOUSE_CLIENT -q "
    SYSTEM SYNC REPLICA r1;
    SYSTEM SYNC REPLICA r2;
    SYSTEM SYNC REPLICA r3;

    SELECT 'The parts: the number of replicas, whether it is on the shared disk';
    SELECT substring(path, length('$PARTS_PATH/') + 1) AS part, countIf(name LIKE 'replica:%'), countIf(name = 'disk:$DISK')
    FROM system.zookeeper
    WHERE path IN (SELECT '$PARTS_PATH/' || name FROM system.zookeeper WHERE path = '$PARTS_PATH')
    GROUP BY part
    ORDER BY part;

    SELECT 'r2', count(), sum(k) FROM r2;
    SELECT 'r3', count(), sum(k) FROM r3 SETTINGS distributed_merge_tree_read_with_remote_io = 1;

    -- The replica that has written the parts to the shared disk stops.
    DETACH TABLE r1;
    SELECT sleep(3) FORMAT Null;
    SYSTEM SYNC REPLICA r2;
    SYSTEM SYNC REPLICA r3;

    SELECT 'The local parts of the other replicas', table, count() FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table ORDER BY table;
    SELECT 'r2 without the first replica', count(), sum(k) FROM r2;
    SELECT 'r3 without the first replica', count(), sum(k) FROM r3;

    -- The parts on a shared disk belong to the replica that has written them: when it is dropped, they are deleted,
    -- and the other replicas do not look for them on the disk anymore.
    ATTACH TABLE r1;
    DROP TABLE r1 SYNC;

    SELECT 'The parts on the shared disk after the first replica is dropped';
    SELECT count() FROM system.zookeeper
    WHERE path IN (SELECT '$PARTS_PATH/' || name FROM system.zookeeper WHERE path = '$PARTS_PATH') AND name = 'disk:$DISK';

    DROP TABLE r2 SYNC;
    DROP TABLE r3 SYNC;
"
