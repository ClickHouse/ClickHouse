#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-random-settings
# no-fasttest: Parquet support is not built in fast-test images
# no-parallel: the columns cache is system-wide, and the test drops it and checks what it holds
# no-random-settings: the block sizes depend on the settings

# A row group of a `Parquet` file that is written to the columns cache is read in the chunks of the cache, of 65536
# rows, whatever the block size settings ask for. A column of a row group is written only whole. So when the column
# index leaves only a part of a row group, nothing of it is written, and it is read in the blocks that the settings
# ask for, as without the cache: larger blocks would be for nothing, and so would be the chunks put into the cache
# before the first incomplete one. A row group that the column index leaves whole is still written.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE="${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet"
FILE_PATH="${USER_FILES_PATH}/${FILE}"

# Two row groups of 131072 rows, two chunks of the cache each, in pages of about 1000 rows with the page index.
# A row group ends at the end of a block, so the blocks are written in order and are as large as a row group.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION file('${FILE}', Parquet)
    SELECT number AS id, toString(number) AS s FROM numbers(262144)
    SETTINGS max_threads = 1, max_block_size = 131072,
        output_format_parquet_row_group_size = 131072, output_format_parquet_data_page_size = 8192,
        output_format_parquet_batch_size = 1024, output_format_parquet_write_page_index = 1, engine_file_truncate_on_insert = 1"
$CLICKHOUSE_CLIENT -q "SELECT num_rows, arrayMap(g -> tupleElement(g, 'num_rows'), row_groups) FROM file('${FILE}', ParquetMetadata)"
# Only a file that has not been modified for a few seconds is cached.
touch -d "1 minute ago" "${FILE_PATH}"

SETTINGS="max_threads = 1, input_format_parquet_max_block_size = 1000, use_top_k_dynamic_filtering = 0"
# Only the whole chunks: `s` is also cached by the rows that pass `PREWHERE`, in entries of fewer rows than their range.
ENTRIES="SELECT column, count(), sum(rows) FROM system.columns_cache WHERE database = '' AND endsWith(part, '/${FILE}') AND rows = row_end - row_begin GROUP BY column ORDER BY column"
# The last column is the size of the largest block that the reader returns: the rows that the column index leaves pass the filter.
SELECT="SELECT count(), sum(id), sum(length(s)), max(blockSize()) FROM file('${FILE}', Parquet, 'id UInt64, s String')"

for move_to_prewhere in 0 1
do
    echo "--- a part of both row groups, optimize_move_to_prewhere = ${move_to_prewhere}: the blocks that the settings ask for, no whole chunk is written"
    $CLICKHOUSE_CLIENT -q "SYSTEM DROP COLUMNS CACHE"
    QUERY="${SELECT} WHERE id BETWEEN 30000 AND 229999 SETTINGS ${SETTINGS}, optimize_move_to_prewhere = ${move_to_prewhere}"
    $CLICKHOUSE_CLIENT -q "${QUERY}, use_columns_cache = 0"
    $CLICKHOUSE_CLIENT -q "${QUERY}, use_columns_cache = 1"
    $CLICKHOUSE_CLIENT -q "${ENTRIES}"
done

echo "--- a part of the first row group and the whole second one: the second is written, in its chunks"
$CLICKHOUSE_CLIENT -q "SYSTEM DROP COLUMNS CACHE"
QUERY="${SELECT} WHERE id >= 100000 SETTINGS ${SETTINGS}, optimize_move_to_prewhere = 0"
$CLICKHOUSE_CLIENT -q "${QUERY}, use_columns_cache = 0"
$CLICKHOUSE_CLIENT -q "${QUERY}, use_columns_cache = 1"
$CLICKHOUSE_CLIENT -q "${ENTRIES}"

echo "--- the whole file: both row groups are written"
$CLICKHOUSE_CLIENT -q "SYSTEM DROP COLUMNS CACHE"
QUERY="${SELECT} SETTINGS ${SETTINGS}"
$CLICKHOUSE_CLIENT -q "${QUERY}, use_columns_cache = 0"
$CLICKHOUSE_CLIENT -q "${QUERY}, use_columns_cache = 1"
$CLICKHOUSE_CLIENT -q "${ENTRIES}"

echo "--- a part of both row groups, served from the cache: the blocks that the settings ask for"
QUERY="${SELECT} WHERE id BETWEEN 30000 AND 229999 SETTINGS ${SETTINGS}, optimize_move_to_prewhere = 0"
$CLICKHOUSE_CLIENT -q "${QUERY}, use_columns_cache = 0"
$CLICKHOUSE_CLIENT -q "${QUERY}, use_columns_cache = 1"
$CLICKHOUSE_CLIENT -q "${ENTRIES}"

rm -f "${FILE_PATH}"
