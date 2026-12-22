#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# ^ the Vortex format is not included in the fast test and MSan builds

# The output formats that encode in several threads take the threads from one runner of the query.
# The number of threads does not grow with the number of files and stays within `max_threads`.
# https://github.com/ClickHouse/ClickHouse/issues/140261
# The insert from the issue fails only with thousands of files, which is too slow for the sanitizer builds.
# The test checks its cause instead, the number of threads of a query.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

U="${CLICKHOUSE_TEST_UNIQUE_NAME}"
DIR="${CLICKHOUSE_USER_FILES}/${U}"
rm -rf "${DIR}"
mkdir -p "${DIR}"
trap 'rm -rf "${DIR}"' EXIT

# With one thread nothing goes to a thread pool.
for format in Parquet Vortex; do
    ${CLICKHOUSE_LOCAL} --max_threads 1 -q "
        SELECT number, toString(number) FROM numbers(100000) INTO OUTFILE '${DIR}/one_thread.${format}' FORMAT ${format};
        SELECT '${format}', sum(value) FROM system.events WHERE event = 'LocalThreadPoolJobs'"
done

# A query has at most `max_threads` threads of the pipeline, `max_threads` threads of the formats and the two threads that start it.
for format in Parquet Vortex; do
    ${CLICKHOUSE_CLIENT} --query_id "${U}_${format}_many" -q "
        INSERT INTO FUNCTION file('${U}/${format}/{_partition_id}', ${format}) PARTITION BY number % 30
            SELECT number, toString(number) AS s FROM numbers(100000)
            SETTINGS max_threads = 4, max_insert_threads = 1"
    ${CLICKHOUSE_CLIENT} --query_id "${U}_${format}_one" -q "
        INSERT INTO FUNCTION file('${U}/${format}.one', ${format})
            SELECT number, toString(number) AS s FROM numbers(300000)
            SETTINGS max_threads = 4, max_insert_threads = 1"
done

# The files of an insert into an Iceberg table share the threads as well.
${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE iceberg (p Int32, x Int64, s String, a Int64, b Int64, c Int64, d Int64, e Int64, f Int64, g Int64, h Int64)
        ENGINE = IcebergLocal('${DIR}/iceberg/', 'Parquet') PARTITION BY p
        SETTINGS output_format_parquet_row_group_size = 1000"
${CLICKHOUSE_CLIENT} --query_id "${U}_Iceberg_many" -q "
    INSERT INTO iceberg SELECT toInt32(number % 32), toInt64(number), toString(number),
            number + 1, number + 2, number + 3, number + 4, number + 5, number + 6, number + 7, number + 8 FROM numbers(300000)
        SETTINGS allow_insert_into_iceberg = 1, iceberg_write_table_statistics_ndv = 1, max_threads = 4, max_insert_threads = 1"

${CLICKHOUSE_CLIENT} -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT replaceOne(query_id, '${U}_', ''), peak_threads_usage <= 10
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND startsWith(query_id, '${U}_')
    ORDER BY query_id"
