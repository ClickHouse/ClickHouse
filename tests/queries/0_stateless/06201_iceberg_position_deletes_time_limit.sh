#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-parallel-replicas, no-random-settings
# Tag no-fasttest: needs S3 (MinIO) and Avro.
# Tag no-parallel: the read with a time limit must find the metadata files in their cache, which a parallel test can evict.
# Tag no-parallel-replicas: counts the requests of the initial query, which parallel replicas send from other queries.
# Tag no-random-settings: the number of requests of a read depends on the settings.

# Issue 141976: a read checks `max_execution_time` between two position delete files of a data file.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_PATH="06201_iceberg_position_deletes_time_limit/${CLICKHOUSE_TEST_UNIQUE_NAME}"

# One data file, then 40 position delete files.
DELETES=$(for remainder in {0..39}; do echo "ALTER TABLE t DELETE WHERE id % 100 = ${remainder};"; done)
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg 1 --query "
    CREATE TABLE t (id Int64, v Int64) ENGINE = IcebergS3(s3_conn, filename = '${TABLE_PATH}') SETTINGS iceberg_format_version = 2;
    INSERT INTO t SELECT number, number FROM numbers(10000) SETTINGS max_insert_threads = 1;
    ${DELETES}
    SELECT content, count() FROM system.iceberg_files WHERE database = currentDatabase() AND table = 't' GROUP BY content ORDER BY content;
"

READ="SELECT count() FROM icebergS3(s3_conn, filename = '${TABLE_PATH}') SETTINGS max_threads = 1, use_iceberg_metadata_files_cache = 1"
# A first read, so that the next two find the metadata files in the cache. The second one counts the requests of a whole read.
${CLICKHOUSE_CLIENT} --query "${READ}"
whole_read="${CLICKHOUSE_DATABASE}_whole_$(random_str 10)"
${CLICKHOUSE_CLIENT} --query_id "${whole_read}" --query "${READ}"
# At 5 requests per second the delete files take much longer to open than the time limit.
stopped_read="${CLICKHOUSE_DATABASE}_stopped_$(random_str 10)"
${CLICKHOUSE_CLIENT} --query_id "${stopped_read}" --query "${READ}, max_execution_time = 2, s3_max_get_rps = 5, s3_max_get_burst = 1" 2>&1 \
    | grep -o -m1 -F 'TIMEOUT_EXCEEDED'
${CLICKHOUSE_CLIENT} --query "
    SYSTEM FLUSH LOGS query_log;
    SELECT count() = 2
        AND countIf(query_id = '${whole_read}' AND type = 'QueryFinish' AND exception_code = 0) = 1
        AND countIf(query_id = '${stopped_read}' AND type = 'ExceptionWhileProcessing' AND exception_code = 159) = 1
        AND anyIf(requests, query_id = '${stopped_read}') > 0
        AND 2 * anyIf(requests, query_id = '${stopped_read}') < anyIf(requests, query_id = '${whole_read}')
    FROM
    (
        SELECT query_id, type, exception_code, ProfileEvents['S3HeadObject'] + ProfileEvents['S3GetObject'] AS requests
        FROM system.query_log
        WHERE current_database = currentDatabase() AND query_id IN ('${whole_read}', '${stopped_read}')
            AND type IN ('QueryFinish', 'ExceptionWhileProcessing')
    )"
