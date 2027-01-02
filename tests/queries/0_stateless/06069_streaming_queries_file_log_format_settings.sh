#!/usr/bin/env bash
# Tags: no-fasttest

# A stream from a `FileLog` table parses the records with the format settings of the table, as an ordinary read does.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}
rm -rf "$dir"
mkdir -p "$dir"

printf '  hello  ;x\n' > "$dir/a.log"

$STREAMING_CLIENT -q "CREATE TABLE file_log (v String, w String) ENGINE = FileLog('$dir/*.log', 'CSV') SETTINGS input_format_csv_trim_whitespaces = 0, format_csv_delimiter = ';'"

$STREAMING_CLIENT -q "SELECT hex(v), w FROM file_log SETTINGS stream_like_engine_allow_direct_select = 1"
$STREAMING_CLIENT -q "SELECT hex(v), w FROM file_log STREAM BOUNDED"

$STREAMING_CLIENT -q "DROP TABLE file_log"
rm -rf "$dir"
