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

# The second segment contains a complete row before the oversized one.
# All rows, including the ones after the handoff, must appear exactly once in order.
{
    printf '{"s":"%s"}\n' a bb ccc
    cat "$test_dir/object.json"
    printf '{"s":"%s"}\n' dddd eeeee
} > "$test_dir/lines.json"
$CLICKHOUSE_LOCAL "${settings[@]}" --max_block_size 2 --query "
    SELECT length(s) FROM file('$test_dir/lines.json', auto, 's String');
"

# Explicit `JSONEachRow` still enforces the parallel object size limit.
if error=$($CLICKHOUSE_LOCAL "${settings[@]}" --query "
    SELECT length(s) FROM file('$test_dir/lines.json', JSONEachRow, 's String')
" 2>&1); then
    echo "Expected JSONEachRow to reject the oversized row" >&2
    exit 1
fi
grep -Fq 'input_format_json_max_object_size' <<< "$error"
grep -Fq '(INCORRECT_DATA)' <<< "$error"
