#!/usr/bin/env bash
# Tags: no-fasttest

# The cursor of a `STREAM` query from a `FileLog` table is given by the user: an inode in it must not let the query
# read a file of the directory whose name does not match the path of the table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}
rm -rf "$dir"
mkdir -p "$dir"

printf '42\n' > "$dir/secret.txt"
printf '1\n' > "$dir/a.log"
inode=$(stat -c %i "$dir/secret.txt")

$STREAMING_CLIENT -q "CREATE TABLE file_log (k UInt64) ENGINE = FileLog('$dir/*.log', 'CSV')"
$STREAMING_CLIENT -q "SELECT groupArray((_filename, k)) FROM file_log STREAM BOUNDED"
$STREAMING_CLIENT -q "SELECT groupArray((_filename, k)) FROM file_log STREAM BOUNDED CURSOR {'x': {'inode': $inode}}"
$STREAMING_CLIENT -q "SELECT groupArray((_filename, k)) FROM file_log STREAM BOUNDED CURSOR {'x%2Elog': {'inode': $inode}}"

$STREAMING_CLIENT -q "DROP TABLE file_log"
rm -rf "$dir"
