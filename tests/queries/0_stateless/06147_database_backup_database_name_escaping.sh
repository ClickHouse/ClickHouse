#!/usr/bin/env bash
# Tags: no-encrypted-storage

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The names of the database and of the table contain a character that is escaped in the paths inside a backup.
SOURCE_DATABASE_NAME=${CLICKHOUSE_TEST_UNIQUE_NAME}-source
BACKUP_DATABASE_NAME=${CLICKHOUSE_TEST_UNIQUE_NAME}_backup
BACKUP_PATH=${CLICKHOUSE_TEST_UNIQUE_NAME}_backup

$CLICKHOUSE_CLIENT -q """
DROP DATABASE IF EXISTS \`$SOURCE_DATABASE_NAME\`;
CREATE DATABASE \`$SOURCE_DATABASE_NAME\`;

CREATE TABLE \`$SOURCE_DATABASE_NAME\`.\`test-table\` (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO \`$SOURCE_DATABASE_NAME\`.\`test-table\` SELECT number FROM numbers(10);

BACKUP DATABASE \`$SOURCE_DATABASE_NAME\` TO Disk('backups', '$BACKUP_PATH') FORMAT Null;

DROP DATABASE IF EXISTS $BACKUP_DATABASE_NAME;
CREATE DATABASE $BACKUP_DATABASE_NAME ENGINE = Backup('$SOURCE_DATABASE_NAME', Disk('backups', '$BACKUP_PATH'));

SELECT name FROM system.tables WHERE database = '$BACKUP_DATABASE_NAME' ORDER BY name;
SELECT count(), sum(id) FROM $BACKUP_DATABASE_NAME.\`test-table\`;

DROP DATABASE $BACKUP_DATABASE_NAME;
DROP DATABASE \`$SOURCE_DATABASE_NAME\`;
"""
