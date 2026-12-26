#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-parallel-replicas, no-random-settings
# Tag no-fasttest: needs S3 (MinIO) and Avro.
# Tag no-parallel: the read with a time limit must find the metadata files in their cache, which a parallel test can evict.
# Tag no-parallel-replicas: counts the requests of the initial query, which parallel replicas send from other queries.
# Tag no-random-settings: the number of requests of a read depends on the settings.

# Issues 141976 and 142610: a read checks `max_execution_time` between two delete files of a data file.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Reads the table at $1 three times. The first read fills the cache of the metadata files. The second one counts the
# requests of a whole read. The third one has the settings $2, which slow the requests down and limit the time.
# The last line it prints is 1 if the third read fails with `TIMEOUT_EXCEEDED` and its requests satisfy $3.
function check_time_limit()
{
    # The distributed cache (where it is enabled) and the page cache would serve the files filled by the first read
    # without `S3GetObject` requests.
    local query="SELECT count() FROM icebergS3(s3_conn, filename = '$1') SETTINGS max_threads = 1, use_iceberg_metadata_files_cache = 1, table_engine_read_through_distributed_cache = 0, use_page_cache_for_object_storage = 0"
    local whole_read stopped_read
    whole_read="${CLICKHOUSE_DATABASE}_whole_$(random_str 10)"
    stopped_read="${CLICKHOUSE_DATABASE}_stopped_$(random_str 10)"
    ${CLICKHOUSE_CLIENT} --query "${query}"
    ${CLICKHOUSE_CLIENT} --query_id "${whole_read}" --query "${query}"
    ${CLICKHOUSE_CLIENT} --query_id "${stopped_read}" --query "${query}, $2" 2>&1 | grep -o -m1 -F 'TIMEOUT_EXCEEDED'
    ${CLICKHOUSE_CLIENT} --query "
        SYSTEM FLUSH LOGS query_log;
        WITH anyIf(requests, query_id = '${whole_read}') AS whole, anyIf(requests, query_id = '${stopped_read}') AS stopped
        SELECT count() = 2
            AND countIf(query_id = '${whole_read}' AND type = 'QueryFinish' AND exception_code = 0) = 1
            AND countIf(query_id = '${stopped_read}' AND type = 'ExceptionWhileProcessing' AND exception_code = 159) = 1
            AND stopped > 0
            AND $3
        FROM
        (
            SELECT query_id, type, exception_code, ProfileEvents['S3HeadObject'] + ProfileEvents['S3GetObject'] AS requests
            FROM system.query_log
            WHERE current_database = currentDatabase() AND query_id IN ('${whole_read}', '${stopped_read}')
                AND type IN ('QueryFinish', 'ExceptionWhileProcessing')
        )"
}

TABLE_PATH="06201_iceberg_position_deletes_time_limit/${CLICKHOUSE_TEST_UNIQUE_NAME}"

# One data file, then 40 position delete files. At 5 requests per second they take much longer to open than the time limit.
DELETES=$(for remainder in {0..39}; do echo "ALTER TABLE t DELETE WHERE id % 100 = ${remainder};"; done)
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg 1 --query "
    CREATE TABLE t (id Int64, v Int64) ENGINE = IcebergS3(s3_conn, filename = '${TABLE_PATH}') SETTINGS iceberg_format_version = 2;
    INSERT INTO t SELECT number, number FROM numbers(10000) SETTINGS max_insert_threads = 1;
    ${DELETES}
    SELECT content, count() FROM system.iceberg_files WHERE database = currentDatabase() AND table = 't' GROUP BY content ORDER BY content;
"
check_time_limit "${TABLE_PATH}" "max_execution_time = 2, s3_max_get_rps = 5, s3_max_get_burst = 1" "2 * stopped < whole"

# The same for equality delete files, which ClickHouse does not write. This table of `data_minio` has one data file and
# three of them. At 1 request per second the time limit falls while the first one is read.
check_time_limit "deletes_db/eq_deletes_null_key_table" "max_execution_time = 5, s3_max_get_rps = 1, s3_max_get_burst = 1" "stopped < whole"
