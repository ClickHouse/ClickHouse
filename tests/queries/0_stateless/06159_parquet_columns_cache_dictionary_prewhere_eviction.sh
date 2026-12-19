#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-random-settings
# no-fasttest: Parquet support is not built in fast-test images
# no-parallel: the columns cache is system-wide, and the test drops it, fills it and checks what it holds
# no-random-settings: what is written to the cache, and so what is evicted from it, depends on the settings

# The last step of `PREWHERE` leaves a column with a small dictionary in the columns cache and decodes it from the file
# as dictionary indexes, see `06146_parquet_columns_cache_dictionary_prewhere`. It looks at the entries to decide that,
# and this is not an access: a column that queries only leave alone is evicted like one that no query has read, while a
# column that a query has read from the cache stays.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE="${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet"
FILE_PATH="${USER_FILES_PATH}/${FILE}"
FILL="${CLICKHOUSE_TEST_UNIQUE_NAME}_fill.parquet"
FILL_PATH="${USER_FILES_PATH}/${FILL}"
SOURCE="file('${FILE}', Parquet, 'left_alone String, read String')"
SETTINGS="max_threads = 1, use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1,
    input_format_parquet_filter_push_down = 1, input_format_parquet_dictionary_filter_push_down = 1, use_query_condition_cache = 0"

function entries()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT column, count(), sum(rows) FROM system.columns_cache
        WHERE database = '' AND endsWith(part, '/${FILE}') GROUP BY column ORDER BY column"
}

# Two row groups of 100000 rows, each column has 16 distinct values.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION file('${FILE}', Parquet, 'left_alone String, read String')
    SELECT 'value ' || toString(number % 16), 'other ' || toString(number % 16) FROM numbers(200000)
    SETTINGS output_format_parquet_row_group_size = 100000, output_format_parquet_row_group_size_bytes = 536870912,
        max_block_size = 100000, max_threads = 1, engine_file_truncate_on_insert = 1"
# One row group of 32 chunks. The strings are dictionary-encoded, so the file is small, but decoded, the column takes
# about 146 MiB, more than the cache of the tests (100 MiB): writing it evicts everything that is first in line.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION file('${FILL}', Parquet)
    SELECT leftPad(toString(number % 16), 64, 'x') AS s FROM numbers(2097152)
    SETTINGS output_format_parquet_row_group_size = 10000000, engine_file_truncate_on_insert = 1"
# Only a file that has not been modified for a few seconds is cached.
touch -d "1 minute ago" "${FILE_PATH}" "${FILL_PATH}"

$CLICKHOUSE_CLIENT -q "SYSTEM DROP COLUMNS CACHE"

echo "--- both columns are written to the cache"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(length(left_alone)), sum(length(read)) FROM ${SOURCE} SETTINGS ${SETTINGS}"
entries

echo "--- PREWHERE leaves one of them alone, twice; the other one is read from the cache"
for _ in 1 2; do
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM ${SOURCE} PREWHERE left_alone IN ('value 3', 'value 5') SETTINGS ${SETTINGS}"
done
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(length(read)) FROM ${SOURCE} SETTINGS ${SETTINGS}"
entries

echo "--- a write of more than the cache holds evicts the column that was left alone"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(length(s)) FROM file('${FILL}', Parquet, 's String') SETTINGS max_threads = 1, use_columns_cache = 1"
entries

rm -f "${FILE_PATH}" "${FILL_PATH}"
