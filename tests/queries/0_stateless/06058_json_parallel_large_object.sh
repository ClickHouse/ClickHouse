#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

test_dir=$(mktemp -d "${CLICKHOUSE_TMP}/json_large_object.XXXXXXXX")
trap 'rm -rf -- "$test_dir"' EXIT

# Use a small object limit and read across buffer boundaries.
settings=(--max_threads 1 --max_parsing_threads 4 --input_format_parallel_parsing 1
          --input_format_json_max_object_size 1000 --max_read_buffer_size 8)

printf '{"s":"%02000d"}\n' 0 > "$test_dir/object.json"
$CLICKHOUSE_LOCAL "${settings[@]}" --query "SELECT length(s) FROM file('$test_dir/object.json', JSON, 's String')"

# The first object fits in the probe. A later object can exceed the target chunk size.
# With two rows per segment, the later segments must parse rows without a document suffix.
{
    printf '{"s":"%s"}\n' a bb ccc
    printf '{"s":"%0100d"}\n' 0
    printf '{"s":"%s"}\n' dddd eeeee
} > "$test_dir/lines.json"
$CLICKHOUSE_LOCAL "${settings[@]}" --max_block_size 2 --min_chunk_bytes_for_parallel_parsing 32 --query "
    SELECT length(s) FROM file('$test_dir/lines.json', auto, 's String');
"

# Once parallel parsing starts, the same object size limit applies to every subsequent row.
cat "$test_dir/object.json" >> "$test_dir/lines.json"
for format in auto JSONEachRow; do
    if error=$($CLICKHOUSE_LOCAL "${settings[@]}" --max_block_size 2 --query "
        SELECT length(s) FROM file('$test_dir/lines.json', $format, 's String')
    " 2>&1); then
        echo "Expected $format to reject the oversized row" >&2
        exit 1
    fi
    grep -Fq 'input_format_json_max_object_size' <<< "$error"
    grep -Fq '(INCORRECT_DATA)' <<< "$error"
done
