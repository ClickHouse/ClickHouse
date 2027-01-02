#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

test_dir=$(mktemp -d "${CLICKHOUSE_TMP}/json_lines.XXXXXXXX")
trap 'rm -rf -- "$test_dir"' EXIT

# A `.json` glob can mix JSON Lines and wrapped `JSON` files. Also cover
# a top-level array, which has its own enclosing brackets.
printf '%s\n' '{"x":1}' '{"x":2}' > "$test_dir/lines.json"
printf '%s\n' '{"meta":[{"name":"x","type":"UInt64"}],"data":[{"x":3},{"x":5}],"rows":2}' > "$test_dir/wrapped.json"
printf '%s\n' '[{"x":8},{"x":9}]' > "$test_dir/array.json"
printf '%s\n' '{"x":1}' '{"x":"bad"}' > "$test_dir/bad.json"

# Use one file-reading stream with four parser threads and a small read buffer
# for prefix detection.
parallel_settings=(--max_threads 1 --max_parsing_threads 4 --input_format_parallel_parsing 1 --max_read_buffer_size 8)

# Expect 11 from the mixed glob and 17 from the array. `sum(x)` forces the
# reader to parse the values.
$CLICKHOUSE_LOCAL "${parallel_settings[@]}" --query "
    SELECT sum(x) FROM file('$test_dir/{lines,wrapped}.json', auto, 'x UInt64');
    SELECT sum(x) FROM file('$test_dir/array.json');
"

# Either parser can return the expected sums. The invalid `UInt64` value
# makes the error identify the processor. The reference expects
# `ParallelParsingBlockInputFormat` for JSON Lines read with format `auto`.
if error=$($CLICKHOUSE_LOCAL "${parallel_settings[@]}" --query "SELECT sum(x) FROM file('$test_dir/bad.json', auto, 'x UInt64')" 2>&1); then
    echo "Expected the invalid UInt64 value to fail" >&2
    exit 1
fi
grep -Fq '(CANNOT_PARSE_INPUT_ASSERTION_FAILED)' <<< "$error"
grep -oE 'While executing (ParallelParsingBlockInputFormat|JSONRowInputFormat)' <<< "$error"
