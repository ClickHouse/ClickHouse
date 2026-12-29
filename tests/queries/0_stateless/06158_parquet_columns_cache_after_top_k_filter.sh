#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-random-settings
# no-fasttest: Parquet support is not built in fast-test images
# no-parallel: the columns cache is system-wide, and the test drops it and checks what it holds
# no-random-settings: the steps of the reader depend on the settings

# The filter by the running threshold of a TopN query (`use_top_k_dynamic_filtering`) is the first step of the
# `Parquet` reader: it passes every row until the threshold is set, and few rows after that. The columns cache holds
# a column of a row group only whole, in chunks of 65536 rows, and a chunk is written as soon as it is decoded. So of
# a column that is decoded after the filter, the first chunk of a row group was written and then removed again when
# the next chunk was filtered: on every run of the query, with a copy of the rows of the first chunk if a later step
# filtered them, because the entry of the cache shared the column. In a row group of several chunks such a column is
# not written by a TopN query. The sort column, which the filter reads whole, is.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE="${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet"
SMALL_FILE="${CLICKHOUSE_TEST_UNIQUE_NAME}_small.parquet"

# One row group of 150000 rows (three chunks of the cache), and one of 50000 rows (one chunk). `k` is in ascending
# order, so with `ORDER BY k DESC` every row of a chunk passes whatever threshold the chunks before it have set: the
# only case where a column decoded after the filter would be written whole, whenever the threshold is set.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION file('${FILE}', Parquet)
    SELECT number AS k, number % 7 AS v, range(number % 3) AS arr FROM numbers(150000)
    SETTINGS output_format_parquet_row_group_size = 1000000, engine_file_truncate_on_insert = 1;
    INSERT INTO FUNCTION file('${SMALL_FILE}', Parquet)
    SELECT number AS k, number % 7 AS v, range(number % 3) AS arr FROM numbers(50000)
    SETTINGS output_format_parquet_row_group_size = 1000000, engine_file_truncate_on_insert = 1"
$CLICKHOUSE_CLIENT -q "SELECT num_row_groups, num_rows FROM file('${FILE}', ParquetMetadata)"
$CLICKHOUSE_CLIENT -q "SELECT num_row_groups, num_rows FROM file('${SMALL_FILE}', ParquetMetadata)"
# Only a file that has not been modified for a few seconds is cached.
touch -d "1 minute ago" "${USER_FILES_PATH}/${FILE}" "${USER_FILES_PATH}/${SMALL_FILE}"

# Without lazy materialization: it reads the columns that are not sorted by only for the rows of the result, and a
# column read this way is not written either.
SETTINGS="max_threads = 1, use_columns_cache = 1, use_top_k_dynamic_filtering = 1, query_plan_optimize_lazy_materialization = 0"

cached()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT column, count(), sum(rows)
        FROM system.columns_cache
        WHERE database = '' AND endsWith(part, '/$1')
        GROUP BY column ORDER BY column"
}

echo "--- a column of the main step, the filter passes every row"
$CLICKHOUSE_CLIENT -q "SYSTEM DROP COLUMNS CACHE"
$CLICKHOUSE_CLIENT -q "SELECT k, v FROM file('${FILE}') ORDER BY k DESC LIMIT 3 SETTINGS ${SETTINGS}"
cached "${FILE}"

echo "--- a column of the main step, the filter passes the rows of the first chunk"
$CLICKHOUSE_CLIENT -q "SYSTEM DROP COLUMNS CACHE"
$CLICKHOUSE_CLIENT -q "SELECT k, v FROM file('${FILE}') ORDER BY k LIMIT 3 SETTINGS ${SETTINGS}"
cached "${FILE}"

echo "--- a column of a later step"
$CLICKHOUSE_CLIENT -q "SYSTEM DROP COLUMNS CACHE"
$CLICKHOUSE_CLIENT -q "SELECT k, arr FROM file('${FILE}') PREWHERE notEmpty(arr) ORDER BY k DESC LIMIT 3 SETTINGS ${SETTINGS}"
# The filter rests after a chunk of which it dropped no row. `k` is then read after `notEmpty(arr)`, so it is not whole and not written.
# Whether that happens before the last chunk is read depends on timing.
cached "${FILE}" | grep -v "^k"

echo "--- a query without the filter writes the columns, and the TopN query reads them"
$CLICKHOUSE_CLIENT -q "SYSTEM DROP COLUMNS CACHE"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(v), sum(length(arr)) FROM file('${FILE}') SETTINGS ${SETTINGS}"
cached "${FILE}"
$CLICKHOUSE_CLIENT -q "SELECT k, arr FROM file('${FILE}') PREWHERE notEmpty(arr) ORDER BY k DESC LIMIT 3 SETTINGS ${SETTINGS}"
$CLICKHOUSE_CLIENT -q "SELECT k, v FROM file('${FILE}') ORDER BY k LIMIT 3 SETTINGS ${SETTINGS}"

echo "--- a row group of one chunk"
$CLICKHOUSE_CLIENT -q "SYSTEM DROP COLUMNS CACHE"
$CLICKHOUSE_CLIENT -q "SELECT k, v FROM file('${SMALL_FILE}') ORDER BY k DESC LIMIT 3 SETTINGS ${SETTINGS}"
cached "${SMALL_FILE}"

rm -f "${USER_FILES_PATH}/${FILE}" "${USER_FILES_PATH}/${SMALL_FILE}"
