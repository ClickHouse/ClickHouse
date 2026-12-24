#!/usr/bin/env bash
# Tags: no-encrypted-storage

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

SOURCE_DATABASE_NAME=${CLICKHOUSE_TEST_UNIQUE_NAME}_source
BACKUP_DATABASE_NAME=${CLICKHOUSE_TEST_UNIQUE_NAME}_backup
BACKUP_PATH=${CLICKHOUSE_TEST_UNIQUE_NAME}_backup

# A Backup database reads the table definitions of the backup as stored definitions:
# a column `Nested` that was not flattened stays one column, and both part types read its values.
$CLICKHOUSE_CLIENT -q """
DROP DATABASE IF EXISTS $SOURCE_DATABASE_NAME;
CREATE DATABASE $SOURCE_DATABASE_NAME;

SET flatten_nested = 0;
CREATE TABLE $SOURCE_DATABASE_NAME.compact (k UInt64, n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY k SETTINGS min_bytes_for_wide_part = '1G';
CREATE TABLE $SOURCE_DATABASE_NAME.wide (k UInt64, n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY k SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO $SOURCE_DATABASE_NAME.compact VALUES (1, [(1, 'x'), (2, 'y')]);
INSERT INTO $SOURCE_DATABASE_NAME.wide VALUES (1, [(1, 'x'), (2, 'y')]);
SELECT table, part_type FROM system.parts WHERE database = '$SOURCE_DATABASE_NAME' AND active ORDER BY table;

BACKUP DATABASE $SOURCE_DATABASE_NAME TO Disk('backups', '$BACKUP_PATH') FORMAT Null;

DROP DATABASE IF EXISTS $BACKUP_DATABASE_NAME;
CREATE DATABASE $BACKUP_DATABASE_NAME ENGINE = Backup('$SOURCE_DATABASE_NAME', Disk('backups', '$BACKUP_PATH'));

SELECT table, name, type FROM system.columns WHERE database = '$BACKUP_DATABASE_NAME' ORDER BY table, name;
SELECT * FROM $BACKUP_DATABASE_NAME.compact;
SELECT * FROM $BACKUP_DATABASE_NAME.wide;

DROP DATABASE $BACKUP_DATABASE_NAME;
DROP DATABASE $SOURCE_DATABASE_NAME;
"""
