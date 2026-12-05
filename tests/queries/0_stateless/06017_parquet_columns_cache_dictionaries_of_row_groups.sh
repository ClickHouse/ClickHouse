#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-random-settings
# no-fasttest: Parquet support is not built in fast-test images
# no-parallel: the columns cache is system-wide, and the test drops it and checks what it holds
# no-random-settings: the memory limit depends on the settings

# A dictionary page of a column to write to the columns cache, which `PREWHERE` does not need, is read early only if it
# is small compared to the memory limit of the query. The budget of such pages is shared by all row groups of a reader:
# each of 8 row groups of the file has a dictionary page of 1.5 MiB, which fits the budget alone, but not all of them
# together. The row groups are read in parallel, and the query succeeds with the cache as it does without it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./05448_parquet_columns_cache_skewed_sizes.lib
. "$CUR_DIR"/05448_parquet_columns_cache_skewed_sizes.lib

write_with_pyarrow row_groups
run_query "SELECT count(), sum(length(s)) FROM file('${FILE}', Parquet, 'id UInt64, s String') PREWHERE id % 2 = 1
    SETTINGS max_threads = 1, max_parsing_threads = 8, max_download_threads = 8, input_format_parquet_max_block_size = 1000,
    input_format_parquet_memory_low_watermark = 0, input_format_parquet_memory_high_watermark = '64Mi',
    max_memory_usage = '8Mi', max_untracked_memory = 65536, max_read_buffer_size = 65536, use_query_condition_cache = 0"

rm -f "${FILE_PATH}" "${FILE_PATH}.tmp"
