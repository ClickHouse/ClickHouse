#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree
# no-shared-merge-tree: the test is about the block numbers of ReplicatedMergeTree in Keeper

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A change of the keys and a lightweight update exclude each other, and ALTER finds an update in progress by its block
# number in Keeper. A replica with an older version does not write the kind of the operation along with the block number,
# neither do the operations on partitions. Such a block number can be the one of a lightweight update, so the keys
# are not changed while it is there.

CLIENT="$CLICKHOUSE_CLIENT --allow_experimental_modify_sorting_key 1 --insert_keeper_fault_injection_probability 0"

$CLIENT -q "
    DROP TABLE IF EXISTS t_modify_key_unknown_op SYNC;

    CREATE TABLE t_modify_key_unknown_op (a UInt64, b UInt64, v UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_unknown_op', 'r1') ORDER BY a;

    INSERT INTO t_modify_key_unknown_op VALUES (1, 30, 0), (2, 20, 0), (3, 10, 0);
"

BLOCK_NUMBERS_PATH=$($CLIENT -q "
    SELECT zookeeper_path || '/block_numbers/all' FROM system.replicas WHERE database = currentDatabase() AND table = 't_modify_key_unknown_op'")

echo "-- a block number of an operation in progress that does not tell its kind"
$CLIENT -q "INSERT INTO system.zookeeper (name, path, value) VALUES ('block-0000000000', '$BLOCK_NUMBERS_PATH', '')"
$CLIENT -q "ALTER TABLE t_modify_key_unknown_op MODIFY ORDER BY b" 2>&1 \
    | grep -o -m1 "because an operation that does not tell its kind, which can be a lightweight update of a replica with an older version, is in progress. Try again later. (CANNOT_ASSIGN_ALTER)"
$CLIENT -q "SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_key_unknown_op'"

echo "-- the operation has finished"
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$BLOCK_NUMBERS_PATH/block-0000000000'"
$CLIENT -q "
    ALTER TABLE t_modify_key_unknown_op MODIFY ORDER BY b;
    SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_key_unknown_op';
    SELECT a, b, v FROM t_modify_key_unknown_op ORDER BY b;

    DROP TABLE t_modify_key_unknown_op SYNC;
"
