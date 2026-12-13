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

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE="${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet"
FILE_PATH="${USER_FILES_PATH}/${FILE}"

# The rows are wide, so `input_format_parquet_prefer_block_bytes` asks for about a thousand of them,
# and the whole file of 50000 rows is a single chunk of the cache.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION file('${FILE}', Parquet)
    SELECT number AS id, arrayMap(x -> number * 100 + x, range(100)) AS a, toString(number) AS s FROM numbers(50000)
    SETTINGS output_format_parquet_row_group_size = 1000000, engine_file_truncate_on_insert = 1"
# Only a file that has not been modified for a few seconds is cached.
touch -d '1 minute ago' "${FILE_PATH}"

$CLICKHOUSE_CLIENT -q "SYSTEM DROP COLUMNS CACHE"

SETTINGS="use_columns_cache = 1, input_format_parquet_prefer_block_bytes = 1000000, max_threads = 1"
# `blockNumber` counts the blocks, because one thread processes them.
QUERY="SELECT uniqExact(blockNumber()), sum(cityHash64(id, a, s)) FROM file('${FILE}') SETTINGS ${SETTINGS}"

# The first read fills the cache with the whole chunk, the second one is served from it.
read -r _ first_hash < <($CLICKHOUSE_CLIENT -q "${QUERY}")
read -r blocks second_hash < <($CLICKHOUSE_CLIENT --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_second" -q "${QUERY}")

echo "same result: $([ "${first_hash}" == "${second_hash}" ] && echo 1 || echo 0)"
echo "many blocks: $([ "${blocks}" -ge 10 ] && echo 1 || echo 0)"

# Every column is in the cache, and each of the three columns of every block has a task.
$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT ProfileEvents['ColumnsCacheHits'] > 0, ProfileEvents['ColumnsCacheMisses'], ProfileEvents['ParquetDecodingTasks'] >= 3 * ${blocks}
    FROM system.query_log
    WHERE log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_second' AND type = 'QueryFinish' AND current_database = currentDatabase()"

rm -f "${FILE_PATH}"
