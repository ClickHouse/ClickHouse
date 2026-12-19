#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Needs S3 support; Atomic settings and non-replicated MergeTree must be preserved.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB=$CLICKHOUSE_DATABASE_1
USER_NAME="u_${CLICKHOUSE_DATABASE}_lazy"
TABLE_UUID=$($CLICKHOUSE_CLIENT -q 'SELECT generateUUIDv4()')

trap '$CLICKHOUSE_CLIENT --multiline -q "DROP USER IF EXISTS $USER_NAME; DROP DATABASE IF EXISTS $DB SYNC;"' EXIT
$CLICKHOUSE_CLIENT --multiline -q "
DROP DATABASE IF EXISTS $DB SYNC;
CREATE DATABASE $DB ENGINE = Atomic SETTINGS lazy_load_tables = 1;
CREATE USER $USER_NAME IDENTIFIED WITH no_password;
GRANT CREATE TABLE ON $DB.* TO $USER_NAME;
GRANT TABLE ENGINE ON MergeTree TO $USER_NAME;
"

# Reject before accessing the disk or publishing the table, under the attaching user's grants.
${CLICKHOUSE_CLIENT/--database=$CLICKHOUSE_DATABASE/--database=$DB} --user "$USER_NAME" -q "
ATTACH TABLE $DB.denied UUID '$TABLE_UUID' (n UInt64) ENGINE = MergeTree ORDER BY n
    SETTINGS disk = disk(type = object_storage, object_storage_type = s3,
        endpoint = 'http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}_denied/',
        access_key_id = 'clickhouse', secret_access_key = 'clickhouse');
" 2>&1 | grep -om1 -F 'READ, WRITE ON S3'
$CLICKHOUSE_CLIENT -q "EXISTS TABLE $DB.denied"
