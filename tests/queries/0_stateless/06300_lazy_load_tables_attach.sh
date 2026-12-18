#!/usr/bin/env bash
# Tags: no-replicated-database, no-shared-merge-tree
# The database must retain its Atomic settings and the table must use a non-replicated engine and a local disk.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB=$CLICKHOUSE_DATABASE_1
USER_NAME="u_${CLICKHOUSE_DATABASE}_lazy"
DISK_PATH="${CLICKHOUSE_DISKS_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}_lazy/"
TABLE_UUID=$($CLICKHOUSE_CLIENT -q 'SELECT generateUUIDv4()')
BAD_UUID=$($CLICKHOUSE_CLIENT -q 'SELECT generateUUIDv4()')

trap '$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $USER_NAME"' EXIT

$CLICKHOUSE_CLIENT --multiline -q "
DROP DATABASE IF EXISTS $DB SYNC;
CREATE DATABASE $DB ENGINE = Atomic SETTINGS lazy_load_tables = 1;
ATTACH TABLE $DB.invalid_key UUID '$BAD_UUID' (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a PRIMARY KEY b; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM system.tables WHERE database = '$DB' AND name = 'invalid_key';
CREATE TABLE $DB.invalid_key (a UInt64) ENGINE = MergeTree ORDER BY a;
DROP TABLE $DB.invalid_key SYNC;

CREATE USER $USER_NAME IDENTIFIED WITH no_password;
GRANT CREATE TABLE ON $DB.* TO $USER_NAME;
GRANT TABLE ENGINE ON MergeTree TO $USER_NAME;
"

# The disk's source grant must be checked in the attaching user's context.
${CLICKHOUSE_CLIENT/--database=$CLICKHOUSE_DATABASE/--database=$DB} --user "$USER_NAME" -q "
ATTACH TABLE $DB.denied UUID '$BAD_UUID' (n UInt64) ENGINE = MergeTree ORDER BY n
    SETTINGS disk = disk(type = object_storage, object_storage_type = s3,
        endpoint = 'http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}_denied/',
        access_key_id = 'clickhouse', secret_access_key = 'clickhouse');
" 2>&1 | grep -om1 -F 'READ, WRITE ON S3'

$CLICKHOUSE_CLIENT --multiline -q "
EXISTS TABLE $DB.denied;
ATTACH TABLE $DB.archive UUID '$TABLE_UUID' (n UInt64) ENGINE = MergeTree ORDER BY n
    SETTINGS disk = disk(type = local, path = '$DISK_PATH');
SELECT engine, empty(data_paths), metadata_version FROM system.tables WHERE database = '$DB' AND name = 'archive';
SELECT count() FROM $DB.archive;
SELECT engine FROM system.tables WHERE database = '$DB' AND name = 'archive';
INSERT INTO $DB.archive VALUES (42);

DETACH TABLE $DB.archive SYNC;
ATTACH TABLE $DB.archive;
SELECT engine FROM system.tables WHERE database = '$DB' AND name = 'archive';

DETACH DATABASE $DB;
ATTACH DATABASE $DB;
SELECT engine FROM system.tables WHERE database = '$DB' AND name = 'archive';
SELECT count() FROM system.parts WHERE database = '$DB' AND table = 'archive' AND active;
SELECT n FROM $DB.archive;
SELECT count() FROM system.parts WHERE database = '$DB' AND table = 'archive' AND active;

DROP DATABASE $DB SYNC;
"
