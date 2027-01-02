#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-parallel-replicas, no-random-settings
# Tag no-fasttest: Iceberg needs the Avro and Parquet libraries and MinIO
# Tag no-parallel: empties the Parquet metadata cache of the server, then reads what its own reads left in it
# Tag no-parallel-replicas: counts the events of a query, and under parallel replicas the files are read by other replicas
# Tag no-random-settings: the delete files that a read skips depend on the settings of the Parquet reader and of its metadata cache

# A position delete file is not opened for a data file when the ranges of `file_path` that an earlier read kept with its
# footer in the Parquet metadata cache show that it has no row of that data file.
# The fixture has 3 data files of 10 rows and 3 position delete files, each with one row of one data file. Its manifests
# record no bounds of `file_path`, so every delete file is attached to every data file: 9 pairs, 6 of them without a row
# to delete. One delete file has an optional `file_path` and the two others a required one, so the column is read as
# `String` or as `Nullable(String)`, depending on the file and on `schema_inference_make_columns_nullable`.
# See `data_minio/iceberg_position_deletes_without_bounds/README.md`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The reads go through the distributed cache by default where it is enabled, but the test checks the reads of this server.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --table_engine_read_through_distributed_cache 0 --use_page_cache_for_object_storage 0"

Q="${CLICKHOUSE_TEST_UNIQUE_NAME}_"
READ="SELECT count(), sum(id) FROM icebergS3(s3_conn, filename = 'iceberg_position_deletes_without_bounds')"

# A delete file keeps its ranges the second time it is read, so the third read finds the ranges of every delete file.
# The cache is emptied before each way of applying the positions, so that each one keeps the ranges itself.
for bitmap in 0 1; do
    ${CLICKHOUSE_CLIENT} --query "SYSTEM DROP PARQUET METADATA CACHE"
    for nullable in 3 0 1; do
        for run in 1 2 3; do
            ${CLICKHOUSE_CLIENT} --use_roaring_bitmap_iceberg_positional_deletes "${bitmap}" --schema_inference_make_columns_nullable "${nullable}" \
                --query_id "${Q}bitmap${bitmap}_nullable${nullable}_${run}" --query "${READ}"
        done
    done
done
${CLICKHOUSE_CLIENT} --use_parquet_metadata_cache 0 --query_id "${Q}without_cache" --query "${READ}"

# These table reads use a content id for each position delete file.
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t ENGINE = IcebergS3(s3_conn, filename = 'iceberg_position_deletes_without_bounds');
    SYSTEM DROP PARQUET METADATA CACHE;
"
for run in 1 2 3; do
    ${CLICKHOUSE_CLIENT} --query_id "${Q}table_${run}" --query "SELECT count(), sum(id) FROM t"
done

${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"

# The position delete files that the read attaches to the data files, and those that it does not open.
${CLICKHOUSE_CLIENT} --query "
    SELECT
        substring(query_id, length('${Q}') + 1) AS read,
        ProfileEvents['IcebergMinMaxNonPrunedDeleteFiles'],
        ProfileEvents['ParquetFilesSkippedByCachedStatistics']
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish'
        AND startsWith(query_id, '${Q}') AND match(read, '^(bitmap[01]_nullable[031]_3|without_cache|table_3)$')
    ORDER BY event_time_microseconds
"

${CLICKHOUSE_CLIENT} --query "DROP TABLE t"
