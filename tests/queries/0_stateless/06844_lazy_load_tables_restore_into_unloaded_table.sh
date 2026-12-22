#!/usr/bin/env bash
# Tags: no-replicated-database
# RESTORE into an existing table of a database with `lazy_load_tables` that has not been loaded yet.
# The restorer kept the proxy, which does not forward `restoreDataFromBackup`, so the default
# `IStorage` implementation refused the non-empty backup folder with CANNOT_RESTORE_TABLE.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_lazy"
BACKUP_NAME="${CLICKHOUSE_TEST_UNIQUE_NAME}_$$"

cleanup() {
    ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS \`${DB}\` SYNC" 2>/dev/null
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE DATABASE \`${DB}\` ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE \`${DB}\`.t (a UInt32, b String) ENGINE = MergeTree ORDER BY a;
    INSERT INTO \`${DB}\`.t VALUES (1, 'x'), (2, 'y'), (3, 'z');
    BACKUP TABLE \`${DB}\`.t TO Disk('backups', '${BACKUP_NAME}') FORMAT Null;
    TRUNCATE TABLE \`${DB}\`.t;
    DETACH DATABASE \`${DB}\` SYNC;
    ATTACH DATABASE \`${DB}\`;
    RESTORE TABLE \`${DB}\`.t FROM Disk('backups', '${BACKUP_NAME}') FORMAT Null;
    SELECT a, b FROM \`${DB}\`.t ORDER BY a;
"
