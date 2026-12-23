#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-parallel-replicas, no-random-settings
# no-fasttest: Parquet support is not built in fast-test images
# no-parallel: the columns cache is system-wide, and the test drops it and checks that it is hit
# no-parallel-replicas: profile events are not available on the second replica
# no-random-settings: the number of blocks depends on the block size settings and on the cache settings

# A `Parquet` row group served from the columns cache in blocks smaller than a chunk of the cache: the rows of
# a block are copied out of the chunk. The copies are made by tasks of the parsing threads, one per column and
# block, like the decoding of the columns read from the file. They used to be made on delivery, by the one
# thread that reads from the format, and a block had a single task that did nothing.
#
# The tasks make the copies ahead of the delivery, as many as the memory of the reader allows. The memory of a
# copy is counted by the size of the rows in the cached chunk, because the metadata of the file can tell far
# too little, see the second part.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE="${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet"
FILE_PATH="${USER_FILES_PATH}/${FILE}"

# The rows are wide, so `input_format_parquet_prefer_block_bytes` asks for about three thousand of them,
# and the whole file of 50000 rows is a single chunk of the cache. The column `a` (16 MB) fits half of the part of
# the cache that is not reserved for protected entries (50 MB of the 100 MB `SLRU` cache of the test server): the
# readers do not write a larger entry, see `ColumnsCache::hasRoomForEntry`.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION file('${FILE}', Parquet)
    SELECT number AS id, arrayMap(x -> number * 100 + x, range(40)) AS a, toString(number) AS s FROM numbers(50000)
    SETTINGS output_format_parquet_row_group_size = 1000000, engine_file_truncate_on_insert = 1"
# Only a file that has not been modified for a few seconds is cached.
touch -d '1 minute ago' "${FILE_PATH}"

$CLICKHOUSE_CLIENT -q "SYSTEM DROP COLUMNS CACHE"

SETTINGS="use_columns_cache = 1, input_format_parquet_prefer_block_bytes = 1000000, max_threads = 1"
# `blockNumber` counts the blocks, because one thread processes them.
QUERY="SELECT uniqExact(blockNumber()), sum(cityHash64(id, a, s)) FROM file('${FILE}') SETTINGS ${SETTINGS}"

# The first read fills the cache with the whole chunk, the second one is served from it.
# The output is taken when the client has exited: the server writes the query to `system.query_log` after it
# has sent the result, so a `read` from a process substitution would return before the query is in the log.
first_result=$($CLICKHOUSE_CLIENT -q "${QUERY}")
second_result=$($CLICKHOUSE_CLIENT --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_second" -q "${QUERY}")
read -r _ first_hash <<< "${first_result}"
read -r blocks second_hash <<< "${second_result}"

echo "same result: $([ "${first_hash}" == "${second_hash}" ] && echo 1 || echo 0)"
echo "many blocks: $([ "${blocks}" -ge 10 ] && echo 1 || echo 0)"

# Every column is in the cache, and each of the three columns of every block has a task.
$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT ProfileEvents['ColumnsCacheHits'] > 0, ProfileEvents['ColumnsCacheMisses'], ProfileEvents['ParquetDecodingTasks'] >= 3 * ${blocks}
    FROM system.query_log
    WHERE log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_second' AND type = 'QueryFinish' AND current_database = currentDatabase()"

# 32768 dictionary-encoded strings of 512 bytes (16 MiB decoded, small enough to be cached, see above) in one
# row group, without `size_statistics`:
# written by PyArrow, and then `size_statistics` were removed from the footer, because the current versions of
# PyArrow always write them. The length of such strings is guessed as 20 bytes until the dictionary is read, and
# the dictionary of a column served from the cache is not read. The consumer is slow, so the copies wait for
# it, and the copies of the whole chunk do not fit the memory limit of the query: counted by the guess, all of
# them were made at once.
cp "${CUR_DIR}/data_parquet/dictionary_medium_strings_without_size_statistics.parquet" "${FILE_PATH}"
touch -d '1 minute ago' "${FILE_PATH}"
$CLICKHOUSE_CLIENT -q "SELECT rg.columns.have_size_statistics FROM file('${FILE}', ParquetMetadata) ARRAY JOIN row_groups AS rg"
$CLICKHOUSE_CLIENT -q "SYSTEM DROP COLUMNS CACHE"
$CLICKHOUSE_CLIENT -q "
    SELECT count(), sum(length(s)) FROM file('${FILE}', Parquet, 's String')
    SETTINGS use_columns_cache = 1, max_threads = 1, max_memory_usage = '1Gi'"
$CLICKHOUSE_CLIENT --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_slow" -q "
    SELECT count(), sum(length(s)), sum(ignore(sleep(0.02))) FROM file('${FILE}', Parquet, 's String')
    SETTINGS use_columns_cache = 1, max_threads = 1, input_format_parquet_max_block_size = 1000,
        input_format_parquet_memory_high_watermark = '4Mi', max_memory_usage = '10Mi'"
$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT ProfileEvents['ColumnsCacheHits'] > 0, ProfileEvents['ColumnsCacheMisses']
    FROM system.query_log
    WHERE log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_slow' AND type = 'QueryFinish' AND current_database = currentDatabase()"

rm -f "${FILE_PATH}"
