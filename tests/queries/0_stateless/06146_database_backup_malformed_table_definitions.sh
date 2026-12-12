#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The definitions below are never written by ClickHouse, so the metadata file inside the backup is edited in place.
# clickhouse-local is used to keep the backup in a directory of the test.
WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORK_DIR}"
mkdir -p "${WORK_DIR}/backups" "${WORK_DIR}/local"

CONFIG_FILE="${WORK_DIR}/config.yaml"
> "${CONFIG_FILE}" echo "
storage_configuration:
  disks:
    backups:
      type: local
      path: \"${WORK_DIR}/backups/\"
backups:
  allowed_disk: backups
"

function run_local()
{
    ${CLICKHOUSE_LOCAL} --config-file "${CONFIG_FILE}" --path "${WORK_DIR}/local" "$@"
}

run_local -q "
CREATE DATABASE source;
CREATE TABLE source.test_table (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO source.test_table SELECT number FROM numbers(20);
BACKUP DATABASE source TO Disk('backups', 'backup') FORMAT Null;
"

METADATA_FILE="${WORK_DIR}/backups/backup/metadata/source/test_table.sql"

echo 'a definition without the SETTINGS clause is loaded'
sed -i 's/ SETTINGS .*$//' "${METADATA_FILE}"

run_local -q "
CREATE DATABASE backup_database ENGINE = Backup('source', Disk('backups', 'backup'));
SELECT count(), sum(id) FROM backup_database.test_table;
SELECT position(create_table_query, ' SETTINGS storage_policy = ') > 0 FROM system.tables WHERE database = 'backup_database';
DROP DATABASE backup_database;
"

echo 'a definition with an engine that stays replicated without one Replicated prefix is rejected'
sed -i 's/ ENGINE = [A-Za-z]*/ ENGINE = ReplicatedReplicatedMergeTree/' "${METADATA_FILE}"

run_local -q "CREATE DATABASE backup_database ENGINE = Backup('source', Disk('backups', 'backup'))" 2>&1 \
    | grep -oF 'Table engine ReplicatedReplicatedMergeTree is not supported in Backup database' | head -n 1

echo 'a definition without the ENGINE clause is rejected'
sed -i 's/ ENGINE = .*$/ SETTINGS index_granularity = 8192/' "${METADATA_FILE}"

run_local -q "CREATE DATABASE backup_database ENGINE = Backup('source', Disk('backups', 'backup'))" 2>&1 \
    | grep -oF 'has a storage definition without an engine' | head -n 1

run_local -q "SELECT count() FROM system.databases WHERE name = 'backup_database'"

rm -rf "${WORK_DIR}"
