#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# no-fasttest: Parquet support is not built in fast-test images
# no-parallel: the columns cache is system-wide, and the test drops it and checks what it holds

# A row group of a `Parquet` file that is written to the columns cache is decoded in whole chunks of 65536 rows.
# A chunk of long values can be heavier than the room that the cache has for an entry (the cache of the tests is
# 100 MiB). The cache would reject it, but only after the row group was decoded in whole chunks for it: such a row
# group is read in the blocks that the settings ask for, as without the cache, also when the query reads
# other columns that would fit.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE="${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet"
FILE_PATH="${USER_FILES_PATH}/${FILE}"
SOURCE="file('${FILE}', Parquet, 'id UInt64, s String')"
# Blocks of 16 MiB: 16384 rows of the long strings.
SETTINGS="max_threads = 1, use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1,
    input_format_parquet_max_block_size = 65409, input_format_parquet_prefer_block_bytes = 16777216,
    input_format_parquet_enable_row_group_prefetch = 0, max_memory_usage = 0"
ENTRIES="SELECT column, count(), sum(rows) FROM system.columns_cache WHERE database = '' AND endsWith(part, '/${FILE}') GROUP BY column ORDER BY column"

# One row group of 65536 rows with strings of 1024 bytes, 64 MiB in memory: dictionary-encoded, so the file is small.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION file('${FILE}', Parquet, 'id UInt64, s String')
    SELECT number, leftPad(toString(number % 16), 1024, 'x') FROM numbers(65536)
    SETTINGS output_format_parquet_row_group_size = 1000000, max_block_size = 65536, max_threads = 1, engine_file_truncate_on_insert = 1"
$CLICKHOUSE_CLIENT -q "SELECT num_row_groups, num_rows FROM file('${FILE}', ParquetMetadata)"
# Only a file that has not been modified for a few seconds is cached.
touch -d "1 minute ago" "${FILE_PATH}"

$CLICKHOUSE_CLIENT -q "SYSTEM DROP COLUMNS CACHE"

echo "--- the long strings: read in the blocks of the settings, not cached"
$CLICKHOUSE_CLIENT -q "SELECT max(blockSize()) < 65536, count(), sum(length(s)) FROM ${SOURCE} SETTINGS ${SETTINGS}"
$CLICKHOUSE_CLIENT -q "${ENTRIES}"

echo "--- together with a narrow column: the same, and the narrow column is not cached either"
$CLICKHOUSE_CLIENT -q "SELECT max(blockSize()) < 65536, count(), sum(length(s)), sum(id) FROM ${SOURCE} SETTINGS ${SETTINGS}"
$CLICKHOUSE_CLIENT -q "${ENTRIES}"

echo "--- the narrow column alone: read in whole chunks and cached"
$CLICKHOUSE_CLIENT -q "SELECT max(blockSize()), count(), sum(id) FROM ${SOURCE} SETTINGS ${SETTINGS}"
$CLICKHOUSE_CLIENT -q "${ENTRIES}"

rm -f "${FILE_PATH}"
