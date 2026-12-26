#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database, no-shared-merge-tree, no-encrypted-storage

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BACKUP_DATABASE_NAME=${CLICKHOUSE_TEST_UNIQUE_NAME}_backup
RESTORE_DATABASE_NAME=${CLICKHOUSE_TEST_UNIQUE_NAME}_restore
TABLE_UUID=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")

$CLICKHOUSE_CLIENT -nm -q """
DROP DATABASE IF EXISTS $BACKUP_DATABASE_NAME;
CREATE DATABASE $BACKUP_DATABASE_NAME;

CREATE TABLE $BACKUP_DATABASE_NAME.test_table UUID '$TABLE_UUID' (k UInt64, version UInt64, value String)
ENGINE = ReplicatedReplacingMergeTree(version) ORDER BY k;

CREATE TABLE $BACKUP_DATABASE_NAME.test_table_explicit (k UInt64, version UInt64, value String)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/test_table_explicit', 'r1', version) ORDER BY k;

SYSTEM STOP MERGES $BACKUP_DATABASE_NAME.test_table;
INSERT INTO $BACKUP_DATABASE_NAME.test_table VALUES (1, 2, 'correct');
INSERT INTO $BACKUP_DATABASE_NAME.test_table VALUES (1, 1, 'wrong');

SYSTEM STOP MERGES $BACKUP_DATABASE_NAME.test_table_explicit;
INSERT INTO $BACKUP_DATABASE_NAME.test_table_explicit VALUES (1, 2, 'correct');
INSERT INTO $BACKUP_DATABASE_NAME.test_table_explicit VALUES (1, 1, 'wrong');

SELECT * FROM $BACKUP_DATABASE_NAME.test_table FINAL;
SELECT * FROM $BACKUP_DATABASE_NAME.test_table_explicit FINAL;

BACKUP DATABASE $BACKUP_DATABASE_NAME TO Disk('backups', '$BACKUP_DATABASE_NAME') FORMAT Null;

DROP DATABASE IF EXISTS $RESTORE_DATABASE_NAME;
CREATE DATABASE $RESTORE_DATABASE_NAME ENGINE = Backup('$BACKUP_DATABASE_NAME', Disk('backups', '$BACKUP_DATABASE_NAME'));

SELECT * FROM $RESTORE_DATABASE_NAME.test_table FINAL;
SELECT * FROM $RESTORE_DATABASE_NAME.test_table_explicit FINAL;

DROP DATABASE $RESTORE_DATABASE_NAME;

DROP DATABASE $BACKUP_DATABASE_NAME;
"""
