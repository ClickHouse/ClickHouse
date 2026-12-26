#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-random-settings
# no-fasttest: Parquet support is not built in fast-test images
# no-parallel: the columns cache is system-wide, and the test drops it and checks what it holds
# no-random-settings: the memory limit depends on the settings

# A dictionary of a column to write to the columns cache, which `PREWHERE` does not need, is decoded early only if it is
# small compared to the memory limit of the query. Its compressed page may be small while the decoded dictionary is not,
# and the memory watermark of the reader may be larger than the memory limit of the query: the decoded size is bounded
# too, and the query succeeds with the cache as it does without it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./05448_parquet_columns_cache_skewed_sizes.lib
. "$CUR_DIR"/05448_parquet_columns_cache_skewed_sizes.lib

write_with_pyarrow compressed_large_dictionary
run_query "SELECT count(), sum(length(s)) FROM file('${FILE}', Parquet, 'id UInt64, s String') PREWHERE id % 2 = 1
    SETTINGS max_threads = 1, input_format_parquet_max_block_size = 1000, input_format_parquet_memory_high_watermark = '256Mi',
    max_memory_usage = '8Mi', use_query_condition_cache = 0"

rm -f "${FILE_PATH}" "${FILE_PATH}.tmp"
