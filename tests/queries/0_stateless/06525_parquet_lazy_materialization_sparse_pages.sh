#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

# The five rows are in four pages, including both sides of a page boundary. A read can span
# several adjacent pages, but the gaps between the requested pages are longer than a seek.
file="${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet"
trap 'rm -f "${USER_FILES_PATH}/${file}"' EXIT

$CLICKHOUSE_CLIENT --query "
    INSERT INTO FUNCTION file('${file}')
    SELECT number AS id, number * 3 AS a, number * 5 AS b, number * 7 AS c, number * 11 AS d FROM numbers(262144)
    SETTINGS max_threads = 1, max_block_size = 262144, engine_file_truncate_on_insert = 1,
        output_format_parquet_max_dictionary_size = 0, output_format_parquet_compression_method = 'none',
        output_format_parquet_write_page_index = 1, output_format_parquet_write_bloom_filter = 0,
        output_format_parquet_data_page_size = 1048576, output_format_parquet_data_page_row_limit = 4096,
        output_format_parquet_batch_size = 1024, output_format_parquet_row_group_size = 262144,
        output_format_parquet_row_group_size_bytes = 536870912;

    SELECT * FROM file('${file}') WHERE id IN (0, 4095, 4096, 138777, 262143) ORDER BY id LIMIT 5
    SETTINGS max_threads = 1, query_plan_optimize_lazy_materialization = 1, query_plan_optimize_lazy_materialization_for_file = 1,
        query_plan_max_limit_for_lazy_materialization = 10, use_columns_cache = 0, use_query_condition_cache = 0,
        use_parquet_metadata_cache = 0, input_format_parquet_local_file_min_bytes_for_seek = 262144,
        input_format_parquet_max_block_size = 4096, input_format_parquet_prefer_block_bytes = 16777216,
        input_format_parquet_footer_read_size = 65536, input_format_parquet_filter_push_down = 1,
        input_format_parquet_page_filter_push_down = 1,
        log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}';

    SYSTEM FLUSH LOGS query_log;
    -- Four 32 KiB pages per column plus metadata, well below the 8 MiB of the four deferred columns.
    SELECT count() > 0 AND max(ProfileEvents['ParquetPrefetcherReadBytes']) BETWEEN 1 AND 2097152
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}'
    SETTINGS enable_parallel_replicas = 0;"
