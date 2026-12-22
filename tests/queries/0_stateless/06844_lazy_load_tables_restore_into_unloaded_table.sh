#!/usr/bin/env bash
# RESTORE into an existing table of a lazy_load_tables database that has not been loaded yet.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_lazy"
BACKUP_NAME="${CLICKHOUSE_TEST_UNIQUE_NAME}_$$"

${CLICKHOUSE_CLIENT} -m -q "
    DROP DATABASE IF EXISTS \`${DB}\` SYNC;
    CREATE DATABASE \`${DB}\` ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE \`${DB}\`.t (a UInt32, b String) ENGINE = MergeTree ORDER BY a;
    INSERT INTO \`${DB}\`.t VALUES (1, 'x'), (2, 'y'), (3, 'z');
    BACKUP TABLE \`${DB}\`.t TO Disk('backups', '${BACKUP_NAME}') FORMAT Null;
    TRUNCATE TABLE \`${DB}\`.t;
    DETACH DATABASE \`${DB}\` SYNC;
    ATTACH DATABASE \`${DB}\`;
    RESTORE TABLE \`${DB}\`.t FROM Disk('backups', '${BACKUP_NAME}') FORMAT Null;
    SELECT a, b FROM \`${DB}\`.t ORDER BY a;
    DROP DATABASE \`${DB}\` SYNC;
"
