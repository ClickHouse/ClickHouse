#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-parallel-replicas
# no-fasttest: Parquet support is not built in fast-test images
# no-parallel: the columns cache is system-wide, and the test drops it and checks what it holds
# no-parallel-replicas: profile events are not available on the second replica

# The last step of `PREWHERE` reads a dictionary-encoded column of a `Parquet` file as its dictionary and the indexes
# into it, and runs once per distinct value. The columns cache does not change that: a chunk decoded this way is not
# written to the cache, where it would hold the value of every row, and the next run of the query decodes it the same
# way. A chunk whose dictionary does not pay (here, of distinct values) is decoded in full and written.
# A column that another query has written to the cache is left there by such a step if its dictionary is small: the step
# over the value of every row costs more than decoding the chunks as dictionary indexes again.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE="${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet"
FILE_PATH="${USER_FILES_PATH}/${FILE}"
SOURCE="file('${FILE}', Parquet, 'id UInt64, s String, m String, u String')"
SETTINGS="max_threads = 1, use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1,
    input_format_parquet_filter_push_down = 1, input_format_parquet_dictionary_filter_push_down = 1, use_query_condition_cache = 0"

function events()
{
    # Whether the query with the log comment $1 had hits in the cache, and whether it decoded rows as dictionary indexes.
    $CLICKHOUSE_CLIENT -q "
        SYSTEM FLUSH LOGS query_log;
        SELECT '$1', ProfileEvents['ColumnsCacheHits'] > 0, ProfileEvents['ParquetRowsDecodedAsDictionaryIndexes'] > 0
        FROM system.query_log
        WHERE log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1' AND type = 'QueryFinish' AND current_database = currentDatabase()
        ORDER BY event_time_microseconds"
}

function entries()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT column, count() > 0 FROM system.columns_cache
        WHERE database = '' AND endsWith(part, '/${FILE}') GROUP BY column ORDER BY column"
}

# Two row groups of 100000 rows. `s` has 16 distinct values, `m` has 20000, and every value of `u` is distinct.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION file('${FILE}', Parquet, 'id UInt64, s String, m String, u String')
    SELECT number, 'value ' || toString(number % 16), 'medium ' || toString(number % 20000), 'unique ' || toString(number) FROM numbers(200000)
    SETTINGS output_format_parquet_row_group_size = 100000, output_format_parquet_row_group_size_bytes = 536870912,
        output_format_parquet_max_dictionary_size = 1048576, max_block_size = 100000, max_threads = 1, engine_file_truncate_on_insert = 1"
# Only a file that has not been modified for a few seconds is cached.
touch -d "1 minute ago" "${FILE_PATH}"

$CLICKHOUSE_CLIENT -q "SYSTEM DROP COLUMNS CACHE"

echo "--- PREWHERE over a dictionary of a few values: decoded as dictionary indexes, not written to the cache"
for RUN in first second; do
    $CLICKHOUSE_CLIENT --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_${RUN}" -q "
        SELECT count() FROM ${SOURCE} PREWHERE s IN ('value 3', 'value 5') SETTINGS ${SETTINGS}"
    events "${RUN}"
done
entries

# A substring condition, so that neither the statistics nor the column index leave out a part of the rows:
# only a whole chunk is written to the cache.
echo "--- PREWHERE over distinct values: decoded in full, written to the cache and served from it"
for RUN in unique_first unique_second; do
    $CLICKHOUSE_CLIENT --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_${RUN}" -q "
        SELECT count() FROM ${SOURCE} PREWHERE u LIKE '%que 12345%' SETTINGS ${SETTINGS}"
    events "${RUN}"
done
entries

echo "--- without PREWHERE the columns with a dictionary are written to the cache and served from it"
for RUN in full_first full_second; do
    $CLICKHOUSE_CLIENT --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_${RUN}" -q "
        SELECT count(), sum(length(s)), sum(length(m)) FROM ${SOURCE} SETTINGS ${SETTINGS}"
    events "${RUN}"
done
entries

echo "--- PREWHERE over the dictionary of a few values leaves the cached column and decodes dictionary indexes"
$CLICKHOUSE_CLIENT --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_small" -q "
    SELECT count(), min(s), max(s) FROM ${SOURCE} PREWHERE s IN ('value 3', 'value 5') SETTINGS ${SETTINGS}"
events small

echo "--- the other columns of the query are still served from the cache"
$CLICKHOUSE_CLIENT --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_mixed" -q "
    SELECT count(), min(s), max(s), sum(length(u)) FROM ${SOURCE} PREWHERE s IN ('value 3', 'value 5') SETTINGS ${SETTINGS}"
events mixed

echo "--- PREWHERE over a dictionary of many values takes the cached column"
$CLICKHOUSE_CLIENT --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_large" -q "
    SELECT count(), min(m), max(m) FROM ${SOURCE} PREWHERE m IN ('medium 3', 'medium 5') SETTINGS ${SETTINGS}"
events large
entries

rm -f "${FILE_PATH}"
