#!/usr/bin/env bash

# A table on a custom disk can have the name of the storage policy of a `Backup` database. The `Backup` database cannot
# register its policy then, which must not keep the server from starting.
# clickhouse-local with its own path stands in for the server and its restarts.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORK_DIR}"
mkdir -p "${WORK_DIR}"

# Runs clickhouse-local with the disk `backups` in the directory `$1`.
function run_local()
{
    local backups="$1"
    shift
    echo "
storage_configuration:
  disks:
    backups:
      type: local
      path: '${WORK_DIR}/${backups}/'
backups:
  allowed_disk: backups
custom_local_disks_base_directory: '${WORK_DIR}/disks/'
" > "${WORK_DIR}/config.yaml"
    ${CLICKHOUSE_LOCAL} --config-file "${WORK_DIR}/config.yaml" --path "${WORK_DIR}/local" "$@"
}

policy=$(run_local backups -q "
CREATE DATABASE source;
CREATE TABLE source.t (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO source.t VALUES (42);
BACKUP DATABASE source TO Disk('backups', 'b') FORMAT Null;
CREATE DATABASE view ENGINE = Backup('source', Disk('backups', 'b'));
SELECT storage_policy FROM system.tables WHERE database = 'view';
")

echo '--- the backup is unavailable: the policy is not registered, a custom disk takes its name'
# The database `a` is loaded before the database `view`.
run_local no_backups -q "
SELECT count() FROM system.tables WHERE database = 'view';
CREATE DATABASE a;
CREATE TABLE a.t (x UInt64) ENGINE = MergeTree ORDER BY x
    SETTINGS disk = disk(name = '${policy#__}', type = local, path = '${WORK_DIR}/disks/d/');
INSERT INTO a.t VALUES (7);
" 2>/dev/null

echo '--- the backup is available again: the Backup database is loaded without tables, a query cannot attach it'
run_local backups --ignore-error -q "
SELECT name FROM system.databases WHERE name = 'view';
SELECT database, name FROM system.tables WHERE storage_policy = '${policy}';
SELECT x FROM a.t;
DETACH DATABASE view;
ATTACH DATABASE view;
DROP DATABASE a SYNC;
" 2>&1 | grep -o -P '^(view|a\tt|\d+)$|\([A-Z_]+\)$'

echo '--- the table is dropped: the next start reads the backup'
run_local backups -q "SELECT x FROM view.t" 2>&1 | grep -o -P '^\d+$|\([A-Z_]+\)$'

rm -rf "${WORK_DIR}"
