#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-shared-merge-tree, no-replicated-database
# no-fasttest: the test needs the disk for backups.
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table.

# A backup of a replica contains the parts of the replica.
# The restored parts are added to the common set of parts as new parts, so all replicas get them.
# If several replicas are backed up or restored by one query, every part is written to the backup once,
# the parts covered by the parts of another replica are not written, and the data is restored by one of the replicas,
# so the rows are not duplicated.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BACKUP_OF_TABLE="${CLICKHOUSE_TEST_UNIQUE_NAME}_table"
BACKUP_OF_PARTITION="${CLICKHOUSE_TEST_UNIQUE_NAME}_partition"
BACKUP_OF_REPLICAS="${CLICKHOUSE_TEST_UNIQUE_NAME}_replicas"
BACKUP_OF_TABLE_WITH_UUID="${CLICKHOUSE_TEST_UNIQUE_NAME}_uuid"

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY key % 2 ORDER BY key;
    CREATE TABLE r2 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') PARTITION BY key % 2 ORDER BY key;

    INSERT INTO r1 SELECT number, toString(number) FROM numbers(10);
    INSERT INTO r2 SELECT number, toString(number) FROM numbers(10, 10);
    SYSTEM SYNC REPLICA r1;
    SYSTEM SYNC REPLICA r2;
    SELECT 'before the backup', count(), sum(key) FROM r2;

    BACKUP TABLE r2 TO Disk('backups', '$BACKUP_OF_TABLE') FORMAT Null;
    BACKUP TABLE r1 PARTITION 1 TO Disk('backups', '$BACKUP_OF_PARTITION') FORMAT Null;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;

    RESTORE TABLE r2 FROM Disk('backups', '$BACKUP_OF_TABLE') FORMAT Null;
    SELECT 'the restored replica', count(), sum(key) FROM r2;

    CREATE TABLE r1 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY key % 2 ORDER BY key;
    SYSTEM SYNC REPLICA r1;
    SELECT 'a new replica', count(), sum(key) FROM r1;

    RESTORE TABLE r1 FROM Disk('backups', '$BACKUP_OF_PARTITION') SETTINGS allow_non_empty_tables = 1 FORMAT Null;
    SYSTEM SYNC REPLICA r2;
    SELECT 'a partition is restored to r1', count(), sum(key) FROM r1;
    SELECT 'and it is replicated to r2', count(), sum(key) FROM r2;

    -- r2 does not have a part of r1, and it has parts that are merged on r1.
    SYSTEM STOP FETCHES r2;
    SYSTEM STOP MERGES r2;
    INSERT INTO r1 SELECT number, toString(number) FROM numbers(30, 10);
    OPTIMIZE TABLE r1 PARTITION 0 FINAL;
    SELECT 'parts of the merged partition on r1', count() FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active AND partition = '0';
    SELECT 'r1 before the backup of both replicas', count(), sum(key) FROM r1;
    SELECT 'r2 before the backup of both replicas', count(), sum(key) FROM r2;

    BACKUP TABLE r1, TABLE r2 TO Disk('backups', '$BACKUP_OF_REPLICAS') FORMAT Null;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;

    RESTORE TABLE r1, TABLE r2 FROM Disk('backups', '$BACKUP_OF_REPLICAS') FORMAT Null;
    SYSTEM SYNC REPLICA r1;
    SYSTEM SYNC REPLICA r2;
    SELECT 'r1 is restored along with r2', count(), sum(key) FROM r1;
    SELECT 'r2 is restored along with r1', count(), sum(key) FROM r2;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"

# The path in Keeper of the table contains the UUID of the table literally (a path with the `{uuid}` macro is stored as is,
# and it does not need the replacement). The definition of the table in a backup has the `{uuid}` macro instead of the UUID,
# so the restored table has its own path, and it is not a replica of the original table.
UUID=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS t SYNC;
    DROP TABLE IF EXISTS t_restored SYNC;

    CREATE TABLE t UUID '$UUID' (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/$UUID', 'r1') ORDER BY key;
    INSERT INTO t SELECT number FROM numbers(10);

    BACKUP TABLE t TO Disk('backups', '$BACKUP_OF_TABLE_WITH_UUID') FORMAT Null;
    RESTORE TABLE t AS t_restored FROM Disk('backups', '$BACKUP_OF_TABLE_WITH_UUID') FORMAT Null;

    SELECT 'the original table', count(), sum(key) FROM t;
    SELECT 'the restored table', count(), sum(key) FROM t_restored;
    SELECT 'the path has the UUID of the restored table',
        zookeeper_path = '/clickhouse/tables/' || currentDatabase() || '/' || (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 't_restored')
    FROM system.replicas WHERE database = currentDatabase() AND table = 't_restored';

    DROP TABLE t SYNC;
    DROP TABLE t_restored SYNC;
"
