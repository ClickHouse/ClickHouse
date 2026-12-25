#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"
TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$DATA_DIR/generate.py" "$TMP_DIR"

$CLICKHOUSE_LOCAL --session_timezone UTC -q "
SELECT '--- schema ---';
DESCRIBE file('$DATA_DIR/attachments.mcap', MCAPMetadata) SETTINGS describe_compact_output = 1, print_pretty_type_names = 0 FORMAT TSVRaw;

SELECT '--- all columns of a file of the reference Python writer ---';
SELECT * FROM file('$DATA_DIR/attachments.mcap', MCAPMetadata) FORMAT Vertical;

SELECT '--- a file of the reference command line tool ---';
SELECT library, num_messages, num_chunks, channels.topic, channels.num_messages, attachments.name, metadata
FROM file('$DATA_DIR/cli_zstd.mcap', MCAPMetadata);

SELECT '--- a subset of the tuple elements and other types ---';
SELECT * FROM file('$DATA_DIR/attachments.mcap', MCAPMetadata,
    'num_messages UInt64, channels Array(Tuple(topic LowCardinality(String), num_messages UInt32)), attachments Array(Tuple(name String, data_size UInt32))');

SELECT topics FROM file('$DATA_DIR/attachments.mcap', MCAPMetadata, 'topics Array(String)'); -- { serverError THERE_IS_NO_COLUMN }
"

# The file is read by offset with `pread`, and with `read` as a stream with seeks.
for read_method in pread read; do
    echo "--- optional parts of the summary section, storage_file_read_method = $read_method ---"
    $CLICKHOUSE_LOCAL --session_timezone UTC --storage_file_read_method "$read_method" -q "
    SELECT _file, profile, is_truncated, num_messages, num_chunks, message_start_time, message_end_time,
        schemas.name, channels.topic, channels.num_messages, length(chunks), length(attachments), length(metadata)
    FROM file('$TMP_DIR/valid/*.mcap', MCAPMetadata) ORDER BY _file"
done

echo "--- the input does not support seek ---"
cat "$DATA_DIR/attachments.mcap" | $CLICKHOUSE_LOCAL -q "SELECT num_messages FROM file('-', MCAPMetadata); -- { serverError NOT_IMPLEMENTED }"
$CLICKHOUSE_LOCAL -q "
SELECT num_messages FROM file('$DATA_DIR/attachments.mcap', MCAPMetadata) SETTINGS input_format_allow_seeks = 0; -- { serverError NOT_IMPLEMENTED }"
