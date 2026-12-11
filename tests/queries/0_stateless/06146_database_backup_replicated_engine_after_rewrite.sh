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

CREATE TABLE $SOURCE_DATABASE_NAME.test_table (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO $SOURCE_DATABASE_NAME.test_table SELECT number FROM numbers(10);

BACKUP DATABASE $SOURCE_DATABASE_NAME TO Disk('backups', '$BACKUP_PATH') FORMAT Null;
"""

# The Backup database removes one Replicated prefix from the engine name, and the definition below keeps a
# replicated engine after that. The server never writes it, so the metadata file inside the backup is edited in place.
BACKUPS_DISK_PATH=$($CLICKHOUSE_CLIENT -q "SELECT path FROM system.disks WHERE name = 'backups'")
sed -i 's/ ENGINE = .*$/ ENGINE = ReplicatedReplicatedMergeTree ORDER BY id/' \
    "${BACKUPS_DISK_PATH}${BACKUP_PATH}/metadata/${SOURCE_DATABASE_NAME}/test_table.sql"

$CLICKHOUSE_CLIENT -q "CREATE DATABASE $BACKUP_DATABASE_NAME ENGINE = Backup('$SOURCE_DATABASE_NAME', Disk('backups', '$BACKUP_PATH'))" 2>&1 \
    | grep -oF 'Table engine ReplicatedReplicatedMergeTree is not supported in Backup database' | head -n 1

$CLICKHOUSE_CLIENT -q """
SELECT count() FROM system.databases WHERE name = '$BACKUP_DATABASE_NAME';

DROP DATABASE $SOURCE_DATABASE_NAME;
"""
