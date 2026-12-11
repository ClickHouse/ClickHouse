#!/usr/bin/env bash
# Tags: no-encrypted-storage

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

SOURCE_DATABASE_NAME=${CLICKHOUSE_TEST_UNIQUE_NAME}_source
BACKUP_DATABASE_NAME=${CLICKHOUSE_TEST_UNIQUE_NAME}_backup
BACKUP_PATH=${CLICKHOUSE_TEST_UNIQUE_NAME}_backup

$CLICKHOUSE_CLIENT -q """
DROP DATABASE IF EXISTS $SOURCE_DATABASE_NAME;
CREATE DATABASE $SOURCE_DATABASE_NAME;

SET allow_deprecated_syntax_for_merge_tree = 1;
CREATE TABLE $SOURCE_DATABASE_NAME.deprecated_syntax (d Date, id UInt64) ENGINE = MergeTree(d, id, 8192);
INSERT INTO $SOURCE_DATABASE_NAME.deprecated_syntax SELECT '2026-01-01', number FROM numbers(10);

CREATE TABLE $SOURCE_DATABASE_NAME.extended_syntax (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO $SOURCE_DATABASE_NAME.extended_syntax SELECT number FROM numbers(10);

CREATE TABLE $SOURCE_DATABASE_NAME.edited (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO $SOURCE_DATABASE_NAME.edited SELECT number FROM numbers(20);

BACKUP DATABASE $SOURCE_DATABASE_NAME TO Disk('backups', '$BACKUP_PATH') FORMAT Null;

SELECT 'a table with the deprecated syntax is skipped';

DROP DATABASE IF EXISTS $BACKUP_DATABASE_NAME;
CREATE DATABASE $BACKUP_DATABASE_NAME ENGINE = Backup('$SOURCE_DATABASE_NAME', Disk('backups', '$BACKUP_PATH'));

SELECT name FROM system.tables WHERE database = '$BACKUP_DATABASE_NAME' ORDER BY name;
SELECT count(), sum(id) FROM $BACKUP_DATABASE_NAME.extended_syntax;

DROP DATABASE $BACKUP_DATABASE_NAME;
"""

# The definitions below are never written by the server, so the metadata file inside the backup is edited in place.
BACKUPS_DISK_PATH=$($CLICKHOUSE_CLIENT -q "SELECT path FROM system.disks WHERE name = 'backups'")
EDITED_METADATA_FILE="${BACKUPS_DISK_PATH}${BACKUP_PATH}/metadata/${SOURCE_DATABASE_NAME}/edited.sql"

echo '--'
echo 'a definition without the SETTINGS clause is loaded'
sed -i 's/ SETTINGS .*$//' "$EDITED_METADATA_FILE"

$CLICKHOUSE_CLIENT -q """
CREATE DATABASE $BACKUP_DATABASE_NAME ENGINE = Backup('$SOURCE_DATABASE_NAME', Disk('backups', '$BACKUP_PATH'));

SELECT name FROM system.tables WHERE database = '$BACKUP_DATABASE_NAME' ORDER BY name;
SELECT count(), sum(id) FROM $BACKUP_DATABASE_NAME.edited;
SELECT position(create_table_query, ' SETTINGS storage_policy = ') > 0 FROM system.tables WHERE database = '$BACKUP_DATABASE_NAME' AND name = 'edited';

DROP DATABASE $BACKUP_DATABASE_NAME;
"""

echo '--'
echo 'a definition without the ENGINE clause is rejected'
sed -i 's/ ENGINE = .*$/ SETTINGS index_granularity = 8192/' "$EDITED_METADATA_FILE"

$CLICKHOUSE_CLIENT -q "CREATE DATABASE $BACKUP_DATABASE_NAME ENGINE = Backup('$SOURCE_DATABASE_NAME', Disk('backups', '$BACKUP_PATH'))" 2>&1 \
    | grep -oF 'has a storage definition without an engine' | head -n 1

$CLICKHOUSE_CLIENT -q """
SELECT count() FROM system.databases WHERE name = '$BACKUP_DATABASE_NAME';

DROP DATABASE $SOURCE_DATABASE_NAME;
"""
