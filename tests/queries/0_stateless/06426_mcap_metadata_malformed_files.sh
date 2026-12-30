#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

find "$TMP_DIR/malformed" -name '*.mcap' | LC_ALL=C sort | while read -r path; do
    echo "SELECT '$(basename "$path")';"
    echo "SELECT * EXCEPT chunks FROM file('$path', MCAPMetadata) FORMAT Null; -- { serverError INCORRECT_DATA }"
    echo "SELECT * FROM file('$path', MCAPMetadata) FORMAT Null; -- { serverError INCORRECT_DATA }"
done | $CLICKHOUSE_LOCAL

# The offsets at the end of this file are from the start of its second recording, so they find the summary section of the first one.
cat "$TMP_DIR/valid/recording.mcap" "$TMP_DIR/valid/recording.mcap" > "$TMP_DIR/two_recordings.mcap"
$CLICKHOUSE_LOCAL -q "
SELECT * FROM file('$TMP_DIR/two_recordings.mcap', MCAPMetadata); -- { serverError INCORRECT_DATA }
SELECT chunks FROM file('$TMP_DIR/chunk_outside_of_data.mcap', MCAPMetadata); -- { serverError INCORRECT_DATA }
SELECT chunks FROM file('$TMP_DIR/chunk_at_start_of_file.mcap', MCAPMetadata); -- { serverError INCORRECT_DATA }
SELECT chunks FROM file('$TMP_DIR/chunk_of_zero_bytes.mcap', MCAPMetadata); -- { serverError INCORRECT_DATA }"
