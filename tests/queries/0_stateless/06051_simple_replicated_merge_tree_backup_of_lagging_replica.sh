#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-shared-merge-tree, no-replicated-database
# no-fasttest: the test needs the disk for backups.
# no-parallel: the test enables a fail point, which is server-global state.
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the definition of a table in a `Replicated` database is taken from the database.

# A replica can lag behind in applying the `ALTER` queries of the other replicas.
# The definition of the table in its backup is made of the metadata in Keeper, not of the metadata of the replica.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BACKUP_NAME="${CLICKHOUSE_TEST_UNIQUE_NAME}"

# If a query fails, the client stops before it disables the fail point: disable it on exit.
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT simple_replicated_merge_tree_postpone_applying_metadata"' EXIT

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
    CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

    INSERT INTO r1 SELECT number FROM numbers(10);
    SYSTEM SYNC REPLICA r2;

    -- The replica that executes an \`ALTER\` applies its metadata, the other replica does not.
    SYSTEM ENABLE FAILPOINT simple_replicated_merge_tree_postpone_applying_metadata;
    ALTER TABLE r1 ADD COLUMN c UInt32 DEFAULT 7 SETTINGS alter_sync = 1;
    SELECT 'columns of the lagging replica', groupArray(name) FROM (SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 'r2' ORDER BY position);

    BACKUP TABLE r2 TO Disk('backups', '$BACKUP_NAME') FORMAT Null;
    SYSTEM DISABLE FAILPOINT simple_replicated_merge_tree_postpone_applying_metadata;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;

    RESTORE TABLE r2 FROM Disk('backups', '$BACKUP_NAME') FORMAT Null;
    SELECT 'columns of the restored table', groupArray(name) FROM (SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 'r2' ORDER BY position);
    SELECT 'the restored data', count(), sum(key), sum(c) FROM r2;

    DROP TABLE r2 SYNC;
"
