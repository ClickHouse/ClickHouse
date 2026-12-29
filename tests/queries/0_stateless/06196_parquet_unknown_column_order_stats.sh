#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: Parquet support is not built in fast-test images

# The statistics of a column whose `column_orders` entry is not `TYPE_ORDER` are ignored, as parquet.thrift requires:
# row group pruning and page pruning used their min/max and dropped matching rows.
# In both files the INT32 column `c` has an unknown column order and min/max that do not hold under the type order:
# c = 1..4 with the row group statistics min = max = 7, and c = 0..999 with no row group statistics and a column index.
# The `missing` files are the same with an empty `column_orders` list, so the column has no column order at all.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ROW_GROUP_STATS_FILE="$CUR_DIR/data_parquet/06196_unknown_column_order_row_group_stats.parquet"
PAGE_INDEX_FILE="$CUR_DIR/data_parquet/06196_unknown_column_order_page_index.parquet"
MISSING_ROW_GROUP_STATS_FILE="$CUR_DIR/data_parquet/06196_missing_column_order_row_group_stats.parquet"
MISSING_PAGE_INDEX_FILE="$CUR_DIR/data_parquet/06196_missing_column_order_page_index.parquet"

$CLICKHOUSE_LOCAL -q "
    SELECT count() FROM file('$ROW_GROUP_STATS_FILE') WHERE c = 1;
    SELECT count() FROM file('$PAGE_INDEX_FILE') WHERE c < 500;
    SELECT count() FROM file('$MISSING_ROW_GROUP_STATS_FILE') WHERE c = 1;
    SELECT count() FROM file('$MISSING_PAGE_INDEX_FILE') WHERE c < 500;
"
