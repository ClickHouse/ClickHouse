#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the fast test build does not include `Parquet`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

dir=$(mktemp -d "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.XXXXXX")
trap 'rm -rf "$dir"' EXIT

# All eight row groups contribute to the first ten rows, but only their first pages can contribute.
$CLICKHOUSE_LOCAL --max_threads 1 -q "
    INSERT INTO FUNCTION file('$dir/groups.parquet')
    SELECT (number % 8192) * 8 + intDiv(number, 8192) AS k FROM numbers(65536)
    SETTINGS max_insert_threads = 1, max_block_size = 8192, output_format_parquet_row_group_size = 8192,
        output_format_parquet_data_page_size = 4096, output_format_parquet_batch_size = 512, output_format_parquet_max_dictionary_size = 0;"
touch -d '2020-01-01 00:00:00' "$dir/groups.parquet"

# Warm the sort column. With eight parsers all groups could start before sorting sees a block.
# Read each group in several blocks on one query thread so sorting sets the threshold during the first group.
$CLICKHOUSE_LOCAL --max_threads 1 --max_parsing_threads 8 --input_format_parquet_max_block_size 512 \
    --use_columns_cache 1 --use_query_condition_cache 0 --use_top_k_dynamic_filtering 1 --query_plan_max_limit_for_top_k_optimization 1000 \
    --input_format_parquet_preserve_order 0 --input_format_parquet_filter_push_down 1 --input_format_parquet_page_filter_push_down 1 -q "
    SELECT sum(k) FROM file('$dir/groups.parquet') FORMAT Null;
    SELECT k FROM file('$dir/groups.parquet') ORDER BY k LIMIT 10;
    SELECT sumIf(value, event = 'ColumnsCacheHits') > 0, sumIf(value, event = 'ParquetTopKPrunedPages') > 0 FROM system.events;
" -- --columns_cache_size=16777216
