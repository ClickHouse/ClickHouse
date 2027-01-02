#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs S3

# Every file used to start its own threads and to keep its formatting buffers until the end of the query.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR=$CLICKHOUSE_TEST_UNIQUE_NAME
mkdir -p "${CLICKHOUSE_USER_FILES:?}/$DIR"
trap 'rm -rf "${CLICKHOUSE_USER_FILES:?}/${DIR:?}"' EXIT

# With one thread nothing goes to a thread pool.
$CLICKHOUSE_LOCAL --max_threads 1 -q "
    INSERT INTO FUNCTION file('${CLICKHOUSE_USER_FILES}/$DIR/one_thread_{_partition_id}', 'CSV') PARTITION BY number % 10 SELECT number FROM numbers(1000);
    SELECT 'one thread', sum(value) FROM system.events WHERE event = 'LocalThreadPoolJobs'"

# 200 files with 5 blocks each. A file has a buffer of 1 MiB, and it had up to 6 formatting buffers of 1 MiB as well.
SETTINGS="output_format_parallel_formatting = 1, max_threads = 4, max_insert_threads = 1, max_partitions_per_insert_block = 0,
    max_block_size = 1000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0"

$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION file('$DIR/{_partition_id}.csv', 'CSV') PARTITION BY a % 200
    SELECT number AS a, toString(number) AS b FROM numbers(5000)
    SETTINGS $SETTINGS, max_memory_usage = '400Mi', log_comment = 'file';

    INSERT INTO FUNCTION s3(s3_conn, filename = '$DIR/{_partition_id}.jsonl', format = JSONEachRow) PARTITION BY a % 50
    SELECT number AS a, toString(number) AS b FROM numbers(5000)
    SETTINGS $SETTINGS, s3_truncate_on_insert = 1, log_comment = 's3';

    SELECT 'file', uniqExact(_file), count(), sum(a), countIf(toString(a) = b)
    FROM file('$DIR/*.csv', 'CSV', 'a UInt64, b String') SETTINGS log_comment = '';
    SELECT 's3', uniqExact(_file), count(), sum(a), countIf(toString(a) = b)
    FROM s3(s3_conn, filename = '$DIR/*.jsonl', format = JSONEachRow, structure = 'a UInt64, b String') SETTINGS log_comment = '';

    SYSTEM FLUSH LOGS query_log;
    -- At most 'max_threads' threads of the pipeline, 'max_threads' threads of the formats and the two threads that start the query.
    -- S3 also has the threads that upload the files.
    SELECT log_comment, 'few threads', peak_threads_usage <= if(log_comment = 'file', 10, 49)
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
        AND query_kind = 'Insert' AND log_comment IN ('file', 's3')
    ORDER BY log_comment;
"
