#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: Parquet support is not built in fast-test images

# A missing `Tuple` of `Variant` is filled with defaults, each of which takes a discriminator and an offset in every
# element. The maximum size of a `Variant` does not include them, so the columns cache must not take the maximum size
# of the `Tuple` as the size of its default: it would read the whole chunk at once and exceed the memory limit.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE="${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet"
FILE_PATH="${USER_FILES_PATH}/${FILE}"

$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION file('${FILE}', Parquet) SELECT number AS id FROM numbers(65536)
    SETTINGS output_format_parquet_row_group_size = 65536, engine_file_truncate_on_insert = 1"
# The columns cache does not take the files modified just now.
touch -d "1 minute ago" "${FILE_PATH}"

V='Variant(UInt8, FixedString(1))'
STRUCTURE="id UInt64, missing Tuple($V, $V, $V, $V, $V, $V, $V, $V, $V, $V, $V, $V, $V, $V, $V, $V)"

for cache in 0 1
do
    $CLICKHOUSE_CLIENT -q "
        SELECT count(), sum(id), sum(byteSize(missing))
        FROM file('${FILE}', Parquet, '${STRUCTURE}')
        SETTINGS use_columns_cache = ${cache},
            input_format_parquet_use_native_reader_v3 = 1,
            input_format_parquet_allow_missing_columns = 1,
            input_format_parquet_max_block_size = 1000,
            input_format_parquet_prefer_block_bytes = 0,
            input_format_parquet_memory_low_watermark = 0,
            input_format_parquet_memory_high_watermark = '256Ki',
            max_threads = 1, max_memory_usage = '8Mi', max_untracked_memory = 65536"
done

rm -f "${FILE_PATH}"
