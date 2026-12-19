#!/usr/bin/env bash
# Tags: zookeeper, no-encrypted-storage, no-shared-merge-tree
# no-encrypted-storage: as the other tests of the `Backup` database.
# no-shared-merge-tree: the test is about another table engine.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `Backup` database shows the tables of a backup as tables of the plain `MergeTree` family, which do not use Keeper.
# A table of the `SimpleReplicatedMergeTree` family loses the path in Keeper and the name of the replica, and keeps its other arguments.

CH="$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1"

SOURCE_DATABASE=${CLICKHOUSE_TEST_UNIQUE_NAME}_source
BACKUP_DATABASE=${CLICKHOUSE_TEST_UNIQUE_NAME}_backup

$CH -q "
    DROP DATABASE IF EXISTS $SOURCE_DATABASE SYNC;
    DROP DATABASE IF EXISTS $BACKUP_DATABASE;
    CREATE DATABASE $SOURCE_DATABASE;

    CREATE TABLE $SOURCE_DATABASE.t (key UInt64, value String)
    ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t', 'r1')
    ORDER BY key;

    CREATE TABLE $SOURCE_DATABASE.replacing (key UInt64, version UInt64, value String)
    ENGINE = SimpleReplicatedReplacingMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/replacing', 'r1', version)
    ORDER BY key;

    -- A merge of the two parts would replace the rows before the backup and change its number of rows.
    SYSTEM STOP MERGES $SOURCE_DATABASE.replacing;

    INSERT INTO $SOURCE_DATABASE.t SELECT number, toString(number) FROM numbers(1000);
    INSERT INTO $SOURCE_DATABASE.replacing VALUES (1, 1, 'a'), (2, 1, 'b');
    INSERT INTO $SOURCE_DATABASE.replacing VALUES (1, 2, 'c');

    BACKUP DATABASE $SOURCE_DATABASE TO Disk('backups', '$SOURCE_DATABASE') FORMAT Null;

    -- The tables are removed from Keeper, so the tables of the backup have nothing to use there.
    DROP DATABASE $SOURCE_DATABASE SYNC;

    CREATE DATABASE $BACKUP_DATABASE ENGINE = Backup('$SOURCE_DATABASE', Disk('backups', '$SOURCE_DATABASE'));

    SELECT name, engine, total_rows FROM system.tables WHERE database = '$BACKUP_DATABASE' ORDER BY name;
    SELECT count(), sum(key) FROM $BACKUP_DATABASE.t;
    SELECT * FROM $BACKUP_DATABASE.replacing FINAL ORDER BY key;

    DROP DATABASE $BACKUP_DATABASE;
"
