#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-catalog, no-shared-merge-tree

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A replica that lags behind in merges or mutations must apply the patch parts created on the replica that does not.

for version in v1 v2; do
    echo "$version"

    for r in 1 2; do
        $CLICKHOUSE_CLIENT --query "
            DROP TABLE IF EXISTS t_r$r SYNC;
            CREATE TABLE t_r$r (id UInt64, a UInt64, b UInt64)
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_lwu_lagging_$version', 'r$r') ORDER BY id
            SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = '$version'"
    done

    $CLICKHOUSE_CLIENT --query "
        SET insert_keeper_fault_injection_probability = 0;
        SET enable_lightweight_update = 1;
        SET lightweight_delete_mode = 'lightweight_update_force';
        SET mutations_sync = 1, alter_sync = 1, optimize_throw_if_noop = 1;

        INSERT INTO t_r1 VALUES (1, 0, 0), (3, 0, 0), (5, 0, 0);
        INSERT INTO t_r1 VALUES (2, 0, 0), (4, 0, 0), (6, 0, 0);
        SYSTEM SYNC REPLICA t_r2;

        SYSTEM STOP MERGES t_r2;
        OPTIMIZE TABLE t_r1 FINAL;
        UPDATE t_r1 SET a = a + 1 WHERE id <= 4;
        DELETE FROM t_r1 WHERE id = 6;
        SYSTEM SYNC REPLICA t_r2 LIGHTWEIGHT;
        SELECT 'merge is pending', groupArray((id, a, b)) FROM (SELECT * FROM t_r2 ORDER BY id);
        UPDATE t_r2 SET a = a + 10 WHERE id >= 3;
        SYSTEM START MERGES t_r2;
        SYSTEM SYNC REPLICA t_r2;
        SELECT 'merge is done', groupArray((id, a, b)) FROM (SELECT * FROM t_r2 ORDER BY id);

        SYSTEM STOP MERGES t_r2;
        ALTER TABLE t_r1 UPDATE b = 7 WHERE 1;
        UPDATE t_r1 SET a = a + 100 WHERE id <= 4;
        SYSTEM SYNC REPLICA t_r2 LIGHTWEIGHT;
        SELECT 'mutation is pending', groupArray((id, a)) FROM (SELECT * FROM t_r2 ORDER BY id);
        UPDATE t_r2 SET a = a + 1000 WHERE id >= 3;
        SYSTEM START MERGES t_r2;
        SYSTEM SYNC REPLICA t_r2;
        SELECT 'mutation is done', groupArray((id, a, b)) FROM (SELECT * FROM t_r2 ORDER BY id);

        -- The patch refers to the rows by the new values of the cleared columns, so it must not be applied to other rows.
        ALTER TABLE t_r1 APPLY PATCHES SETTINGS mutations_sync = 2;
        SYSTEM STOP MERGES t_r2;
        ALTER TABLE t_r1 CLEAR COLUMN _block_number, CLEAR COLUMN _block_offset;
        UPDATE t_r1 SET a = 0 WHERE id = 2;
        SYSTEM SYNC REPLICA t_r2 LIGHTWEIGHT;
        SELECT 'clear is pending', groupArray((id, a, b)) FROM (SELECT * FROM t_r2 WHERE id != 2 ORDER BY id);
        SYSTEM START MERGES t_r2;
        SYSTEM SYNC REPLICA t_r2;
        SYSTEM SYNC REPLICA t_r1;
        SELECT 'clear is done', groupArray((id, a, b)) FROM (SELECT * FROM t_r2 ORDER BY id);
        SELECT 'the other replica', groupArray((id, a, b)) FROM (SELECT * FROM t_r1 ORDER BY id);

        DROP TABLE t_r1 SYNC;
        DROP TABLE t_r2 SYNC;
    "
done
