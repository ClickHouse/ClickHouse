#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
mkdir -p "$TMP_DIR"

head -c 20 "$CUR_DIR/data_mcap/attachments.mcap" > "$TMP_DIR/inside_header.mcap"
head -c 2000 "$CUR_DIR/data_mcap/attachments.mcap" > "$TMP_DIR/inside_chunk.mcap"
echo "not an MCAP file, but it is long enough to have a Footer record" > "$TMP_DIR/text"
# The cache of the number of rows is not used for a file that was changed a moment ago.
touch -d '2026-01-01 00:00:00' "$TMP_DIR"/*.mcap

$CLICKHOUSE_LOCAL --session_timezone UTC -q "
SELECT num_messages FROM file('$TMP_DIR/inside_header.mcap', MCAPMetadata); -- { serverError INCORRECT_DATA }
SELECT num_messages FROM file('$TMP_DIR/inside_chunk.mcap', MCAPMetadata); -- { serverError INCORRECT_DATA }

SET input_format_mcap_allow_truncated_file = 1;
SELECT _file, * EXCEPT (profile, library) FROM file('$TMP_DIR/*.mcap', MCAPMetadata) ORDER BY _file;
SELECT num_messages FROM file('$TMP_DIR/text', MCAPMetadata); -- { serverError INCORRECT_DATA }

SELECT 'the Header record is at the start of the file';
SELECT library FROM file('$TMP_DIR/inside_chunk.mcap', MCAPMetadata);
SELECT library FROM file('$TMP_DIR/inside_header.mcap', MCAPMetadata); -- { serverError INCORRECT_DATA }

SELECT 'metadata that the file does not have, in columns with other types';
SELECT * FROM file('$TMP_DIR/inside_chunk.mcap', MCAPMetadata,
    'num_messages UInt64 DEFAULT 5, num_chunks Nullable(UInt32), message_start_time DateTime64(9)');

SELECT 'the cached number of rows is only for the same value of the setting';
SELECT count() FROM file('$TMP_DIR/inside_chunk.mcap', MCAPMetadata);
SELECT count() FROM file('$TMP_DIR/inside_chunk.mcap', MCAPMetadata) SETTINGS input_format_mcap_allow_truncated_file = 0; -- { serverError INCORRECT_DATA }"
