#!/usr/bin/env bash
# Tags: no-fasttest

# A malformed record of a stream from a `FileLog` table with `handle_error_mode = 'stream'` gives the default values of
# the data types of the columns, as an ordinary read does: the first value of an `Enum` without zero, not zero.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}
rm -rf "$dir"
mkdir -p "$dir"

printf 'broken\na\n' > "$dir/a.log"

$STREAMING_CLIENT -q "CREATE TABLE file_log (v Enum8('a' = 1, 'b' = 2)) ENGINE = FileLog('$dir/*.log', 'CSV') SETTINGS handle_error_mode = 'stream'"

$STREAMING_CLIENT -q "SELECT v, toInt8(v), _error IS NOT NULL FROM file_log STREAM BOUNDED ORDER BY _offset"

$STREAMING_CLIENT -q "DROP TABLE file_log"
rm -rf "$dir"
