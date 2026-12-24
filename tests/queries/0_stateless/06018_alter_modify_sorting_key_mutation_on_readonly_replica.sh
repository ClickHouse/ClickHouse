#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree, no-ordinary-database
# Tag no-replicated-database, no-ordinary-database: the full-definition ATTACH below needs the explicit UUID of an Atomic database.
# Tag no-shared-merge-tree: the readonly state of a replica is the one of ReplicatedMergeTree.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A mutation can be assigned on a readonly replica. If the table has previous sorting keys, the mutation is checked
# against the keys of the data parts that it covers, and the replica looks at its queue for the parts that it has to get.
# A readonly replica has no queue (here the replica is attached while Keeper has no metadata for it), so it does not
# know the parts: it refuses a mutation that changes a column of a previous sorting key, and it assigns the other ones.

# A full-definition ATTACH warns on stderr.
CLIENT="$CLICKHOUSE_CLIENT --server_logs_file=/dev/null --allow_experimental_modify_sorting_key 1 --insert_keeper_fault_injection_probability 0"

function wait_for()
{
    for _ in {1..600}; do
        [ "$($CLIENT -q "$1")" == "$2" ] && return
        sleep 0.1
    done
    echo "timed out waiting for: $1"
}

$CLIENT -q "
    CREATE TABLE t_modify_key_readonly_r2 (a UInt64, b UInt64, v UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t_modify_key_readonly', 'r2') ORDER BY a
    SETTINGS merge_parts_with_previous_sorting_key = 0;

    INSERT INTO t_modify_key_readonly_r2 VALUES (1, 30, 0), (2, 20, 0), (3, 10, 0);
    ALTER TABLE t_modify_key_readonly_r2 MODIFY ORDER BY b;
"

$CLIENT -q "ATTACH TABLE t_modify_key_readonly_r1 UUID '$($CLIENT -q "SELECT generateUUIDv4()")' (a UInt64, b UInt64, v UInt64)
            ENGINE = ReplicatedMergeTree('/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t_modify_key_readonly', 'r1') ORDER BY b PREVIOUS ORDER BY a
            SETTINGS merge_parts_with_previous_sorting_key = 0"

$CLIENT -q "
    SELECT table, is_readonly FROM system.replicas WHERE database = currentDatabase() AND table LIKE 't\\_modify\\_key\\_readonly\\_r%' ORDER BY table;
    SELECT name, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_readonly_r2' AND active ORDER BY name;
"

echo "-- a mutation of a column of the previous sorting key: the readonly replica does not know the keys of the parts"
$CLIENT -q "ALTER TABLE t_modify_key_readonly_r1 UPDATE a = a + 1 WHERE 1" 2>&1 | grep -o -m1 "CANNOT_ASSIGN_ALTER"

echo "-- a mutation of another column is assigned, and the other replica does it"
$CLIENT -q "ALTER TABLE t_modify_key_readonly_r1 UPDATE v = v + 1 WHERE 1 SETTINGS mutations_sync = 0"
wait_for "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_modify_key_readonly_r2' AND is_done" 1
$CLIENT -q "
    SELECT command FROM system.mutations WHERE database = currentDatabase() AND table = 't_modify_key_readonly_r2';
    SELECT a, b, v FROM t_modify_key_readonly_r2 ORDER BY a;
"

$CLIENT -q "
    DROP TABLE t_modify_key_readonly_r1 SYNC;
    DROP TABLE t_modify_key_readonly_r2 SYNC;
"
