#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs pyarrow to check record batch size.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

TMP_DIR=$(mktemp -d)
trap 'rm -rf "$TMP_DIR"' EXIT

check_batches()
{
    local format="$1"
    local query="$2"
    local filename="$TMP_DIR/out_${format}.arrow"

    # CLICKHOUSE_CLIENT intentionally contains the binary plus test-runner options.
    # shellcheck disable=SC2086
    ${CLICKHOUSE_CLIENT} --query "${query} FORMAT ${format}" > "$filename"

    python3 - "$format" "$filename" <<'PY'
import sys
import pyarrow as pa
import pyarrow.ipc as ipc

fmt = sys.argv[1]
path = sys.argv[2]

# A Python file object here can hang the interpreter at exit: https://github.com/apache/arrow/issues/50482
with pa.OSFile(path, "rb") as f:
    if fmt == "ArrowStream":
        reader = ipc.open_stream(f)
        batch_sizes = [batch.num_rows for batch in reader]
    else:
        reader = ipc.open_file(f)
        batch_sizes = [
            reader.get_batch(i).num_rows
            for i in range(reader.num_record_batches)
        ]

if len(batch_sizes) > 5:
    print(fmt, len(batch_sizes), "batches, distinct sizes", sorted(set(batch_sizes)), "total", sum(batch_sizes))
else:
    print(fmt, batch_sizes)
PY
}

NUMBERS_QUERY="
    SELECT number
    FROM numbers(5)
    SETTINGS
        max_block_size = 5,
        output_format_arrow_row_group_size = 2"

check_batches ArrowStream "$NUMBERS_QUERY"
check_batches Arrow "$NUMBERS_QUERY"

# A large block with a column whose byte size is measured by scanning the rows.
VARIANT_QUERY="
    SELECT CAST(number, 'Variant(UInt64, String)') AS v
    FROM numbers(10000)
    SETTINGS
        max_threads = 1,
        max_block_size = 10000,
        output_format_arrow_row_group_size = 300,
        output_format_arrow_variant_as_json_string = 1"

check_batches ArrowStream "$VARIANT_QUERY"

# CLICKHOUSE_CLIENT intentionally contains the binary plus test-runner options.
# shellcheck disable=SC2086
${CLICKHOUSE_CLIENT} --query "
    SELECT number
    FROM numbers(1)
    SETTINGS output_format_arrow_row_group_size = 0
    FORMAT ArrowStream
" 2>&1 >/dev/null | grep -q "BAD_ARGUMENTS" && echo "zero rejected"
