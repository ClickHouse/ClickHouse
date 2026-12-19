#!/usr/bin/env bash
# Tags: no-replicated-database, no-shared-merge-tree
# The database must retain its Atomic settings and the table must use a non-replicated engine and a local disk.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

DB=$CLICKHOUSE_DATABASE_1
DISK_PATH="${CLICKHOUSE_DISKS_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}_lazy/"
TABLE_UUID=$($CLICKHOUSE_CLIENT -q 'SELECT generateUUIDv4()')
EMPTY_UUID=$($CLICKHOUSE_CLIENT -q 'SELECT generateUUIDv4()')
BAD_UUID=$($CLICKHOUSE_CLIENT -q 'SELECT generateUUIDv4()')

$CLICKHOUSE_CLIENT --multiline -q "
DROP DATABASE IF EXISTS $DB SYNC;
CREATE DATABASE $DB ENGINE = Atomic SETTINGS lazy_load_tables = 1, disk = 'default';
ATTACH TABLE $DB.invalid_key UUID '$BAD_UUID' (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a PRIMARY KEY b; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM system.tables WHERE database = '$DB' AND name = 'invalid_key';
CREATE TABLE $DB.invalid_key (a UInt64) ENGINE = MergeTree ORDER BY a;
DROP TABLE $DB.invalid_key SYNC;

CREATE TABLE $DB.seed (n UInt64) ENGINE = MergeTree ORDER BY n
    SETTINGS disk = disk(type = local, path = '$DISK_PATH');
INSERT INTO $DB.seed VALUES (42);
"

seed_path=$($CLICKHOUSE_CLIENT -q "SELECT data_paths[1] FROM system.tables WHERE database = '$DB' AND name = 'seed'")
archive_path="${DISK_PATH}store/${TABLE_UUID:0:3}/$TABLE_UUID"
mkdir -p "$(dirname "$archive_path")"
cp -a "${seed_path%/}" "$archive_path"
# An incompatible format is detected only when opening the data; repair it and retry.
restore_format() { cp -- "$seed_path/format_version.txt" "$archive_path/format_version.txt"; }
trap restore_format EXIT
printf '0' > "$archive_path/format_version.txt"

$CLICKHOUSE_CLIENT --multiline -q "
ATTACH TABLE $DB.archive UUID '$TABLE_UUID' (n UInt64) ENGINE = MergeTree ORDER BY n
    SETTINGS disk = disk(type = local, path = '$DISK_PATH');
SELECT engine, empty(data_paths), metadata_version FROM system.tables WHERE database = '$DB' AND name = 'archive';
SELECT count() FROM system.parts WHERE database = '$DB' AND table = 'archive' AND active;
RENAME TABLE $DB.archive TO $DB.renamed;
SELECT engine FROM system.tables WHERE database = '$DB' AND name = 'renamed';
SELECT n FROM $DB.renamed; -- { serverError METADATA_MISMATCH }
"

server_path=$($CLICKHOUSE_CLIENT -q "SELECT path FROM system.disks WHERE name = 'default'")
link="$server_path/data/$DB/renamed"
test -L "$link"
test "$link" -ef "$archive_path"
restore_format
trap - EXIT

$CLICKHOUSE_CLIENT --multiline -q "
SELECT n FROM $DB.renamed;
SELECT count() FROM system.parts WHERE database = '$DB' AND table = 'renamed' AND active;
DETACH TABLE $DB.renamed SYNC;
ATTACH TABLE $DB.renamed;
SELECT engine FROM system.tables WHERE database = '$DB' AND name = 'renamed';

DETACH DATABASE $DB;
ATTACH DATABASE $DB;
RENAME TABLE $DB.renamed TO $DB.archive;
SELECT engine FROM system.tables WHERE database = '$DB' AND name = 'archive';
SELECT n FROM $DB.archive;

ATTACH TABLE $DB.empty UUID '$EMPTY_UUID' (n UInt64) ENGINE = MergeTree ORDER BY n
    SETTINGS disk = disk(type = local, path = '$DISK_PATH');
"
test -L "$server_path/data/$DB/archive"
test "$server_path/data/$DB/archive" -ef "$archive_path"
test ! -e "${DISK_PATH}store/${EMPTY_UUID:0:3}/$EMPTY_UUID"
$CLICKHOUSE_CLIENT --multiline -q "DROP TABLE $DB.empty SYNC; DROP DATABASE $DB SYNC;"
