#!/usr/bin/env bash
# With parallel parsing, `JSONEachRow` reads the start of the input while the format is created, through the buffer
# that decodes UTF-16. Malformed UTF-16 there is an error of the input file, which
# `engine_file_skip_failed_data_files` skips, as with sequential parsing.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR=${CLICKHOUSE_USER_FILES_UNIQUE:?}

cleanup() {
    rm -rf "$DATA_DIR"
}
trap cleanup EXIT

mkdir -p "$DATA_DIR"

echo '{"a":1}' > "$DATA_DIR/good1.jsonl"
echo '{"a":2}' > "$DATA_DIR/good2.jsonl"
# The byte order mark of UTF-16 LE and a low surrogate without a high one.
printf '\xff\xfe\x00\xdc' > "$DATA_DIR/broken.jsonl"

QUERY="SELECT sum(a) FROM file(['$DATA_DIR/good1.jsonl', '$DATA_DIR/broken.jsonl', '$DATA_DIR/good2.jsonl'], JSONEachRow, 'a UInt32')
    SETTINGS input_format_detect_utf_bom = 1, input_format_utf_replace_invalid_sequences = 0, input_format_parallel_parsing = 1, max_threads = 1"

for max_parsing_threads in 4 1; do
    $CLICKHOUSE_CLIENT -q "$QUERY, max_parsing_threads = $max_parsing_threads, engine_file_skip_failed_data_files = 0" 2>&1 | grep -o -m1 'INCORRECT_DATA'
    # Every skipped file is logged with a warning, so silence server logs.
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "
        $QUERY, max_parsing_threads = $max_parsing_threads, engine_file_skip_failed_data_files = 1" 2>&1
done
