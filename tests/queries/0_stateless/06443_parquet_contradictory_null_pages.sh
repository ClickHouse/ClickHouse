#!/usr/bin/env bash
# Tags: no-fasttest
# The fast test build lacks Parquet support.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e
file="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet"
trap 'rm -f "$file"' EXIT

# One row group with four pages. Only the last page is genuinely all `NULL`.
$CLICKHOUSE_LOCAL -q "
    SELECT arrayJoin([1., nan, 3., 1., nan, NULL, 4., 5., 6., NULL, NULL, NULL]) AS x
    SETTINGS output_format_parquet_write_page_index = 1,
             output_format_parquet_data_page_row_limit = 3, output_format_parquet_batch_size = 3
    FORMAT Parquet" > "$file"

# Reproduce pola-rs/polars#29867 by changing the first two entries of `null_pages`.
# Thrift compact encoding of `ColumnIndex` starts with four booleans (false, false, false, true)
# followed by the list header for four binary `min_values`. Leave `null_counts` at [0, 1, 0, 3].
python3 - "$file" <<'PY'
import pathlib
import sys

path = pathlib.Path(sys.argv[1])
data = path.read_bytes()
prefix = bytes.fromhex("19 41 02 02 02 01 19 48")
assert data.count(prefix) == 1
path.write_bytes(data.replace(prefix, bytes.fromhex("19 41 01 01 02 01 19 48")))
PY

# Only the all-`NULL` page should be pruned for the first query, and both valid pages for equality.
for predicate in 'x IS NOT NULL' 'x = 1' 'x IS NULL'; do
    $CLICKHOUSE_LOCAL -q "
        SELECT count() FROM file('$file', Parquet, 'x Nullable(Float64)') WHERE $predicate
        SETTINGS input_format_parquet_filter_push_down = 0, input_format_parquet_page_filter_push_down = 1;
        SELECT sum(value) FROM system.events WHERE event = 'ParquetPrunedPages'"
done
