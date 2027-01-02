#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the fast test build does not include `Parquet`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

dir=$(mktemp -d "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.XXXXXX")
trap 'rm -rf "$dir"' EXIT

$CLICKHOUSE_LOCAL -q "
    INSERT INTO FUNCTION file('$dir/first.parquet') SELECT toInt64(5000 + number) AS k, number AS v FROM numbers(10);
    INSERT INTO FUNCTION file('$dir/second.parquet') SELECT toInt64(9999 - number) AS k, number AS v FROM numbers(10000)
        SETTINGS output_format_parquet_data_page_size = 800, output_format_parquet_batch_size = 100, output_format_parquet_max_dictionary_size = 0;"
touch -d '1 minute ago' "$dir"/*.parquet

# Warm only the sort column of the second file. With one thread, the first file sets the threshold
# before the second file is read. The index of the cached column can still skip pages of `v`.
$CLICKHOUSE_LOCAL --max_threads 1 --max_parsing_threads 1 --use_columns_cache 1 --use_query_condition_cache 0 \
    --use_top_k_dynamic_filtering 1 --query_plan_max_limit_for_top_k_optimization 1000 \
    --input_format_parquet_preserve_order 1 --input_format_parquet_filter_push_down 1 --input_format_parquet_page_filter_push_down 1 -q "
    SELECT sum(k) FROM file('$dir/second.parquet') FORMAT Null;
    SELECT k, v FROM file('$dir/{first,second}.parquet') ORDER BY k LIMIT 3;
    SELECT sumIf(value, event = 'ColumnsCacheHits') > 0, sumIf(value, event = 'ParquetTopKPrunedPages') > 0 FROM system.events;
" -- --columns_cache_size=16777216
