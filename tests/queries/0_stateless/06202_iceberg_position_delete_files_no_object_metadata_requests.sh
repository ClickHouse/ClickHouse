#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel-replicas, no-random-detach
# Tag no-fasttest: Iceberg needs the Avro, Parquet and ORC libraries and MinIO
# Tag no-parallel-replicas: counts the requests of a query, and under parallel replicas they are made by other replicas
# Tag no-random-detach: counts the object storage requests of a query, and a reattached table reads its metadata again

# Reading an Iceberg table makes no object-metadata request (S3 HEAD) for the position delete files of a data file
# that is itself read without one: the manifests record their sizes. Each DELETE adds one position delete file to the
# only data file of `t`, so the requests of a read are compared between 2 and 6 delete files. The table function and
# a read of `_etag` keep the requests.
# `orcfmt` is written by Spark with ORC data and delete files, see `data_iceberg/ice_lens/README.md`. Its position
# delete file belongs to its first data file, so the requests of a read are compared with and without that data file.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The reads go through the distributed cache by default where it is enabled, but the test checks the reads of this server.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --table_engine_read_through_distributed_cache 0"

TABLE_PATH="${CLICKHOUSE_TEST_UNIQUE_NAME}/t"
LOCAL_DIR="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
Q="${CLICKHOUSE_TEST_UNIQUE_NAME}_"
trap 'rm -rf "${LOCAL_DIR:?}"' EXIT

# The Iceberg metadata files cache is chosen when the table is loaded: `t` and `orc` read their metadata files from the
# storage, so that every read makes the same requests for them, and `t_cached` reads the files of `t` with the cache.
${CLICKHOUSE_CLIENT} --use_iceberg_metadata_files_cache 0 --allow_insert_into_iceberg 1 --query "
    CREATE TABLE t (id Int64) ENGINE = IcebergS3(s3_conn, filename = '${TABLE_PATH}') SETTINGS iceberg_format_version = 2;
    INSERT INTO t SELECT number FROM numbers(100) SETTINGS max_insert_threads = 1;
"
${CLICKHOUSE_CLIENT} --use_iceberg_metadata_files_cache 1 --query "CREATE TABLE t_cached ENGINE = IcebergS3(s3_conn, filename = '${TABLE_PATH}')"

delete()
{
    for id in "$@"; do
        ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg 1 --allow_experimental_iceberg_compaction 0 --query "ALTER TABLE t DELETE WHERE id = ${id}"
    done
}

read_all()
{
    for bitmap in 0 1; do
        local settings="--use_iceberg_metadata_files_cache 0 --use_roaring_bitmap_iceberg_positional_deletes ${bitmap}"
        ${CLICKHOUSE_CLIENT} $settings --query_id "${Q}table${bitmap}_$1" --query "SELECT count(), sum(id) FROM t"
        ${CLICKHOUSE_CLIENT} $settings --query_id "${Q}function${bitmap}_$1" --query "SELECT count(), sum(id) FROM icebergS3(s3_conn, filename = '${TABLE_PATH}')"
    done
}

delete 0 1
read_all 2
delete 2 3 4 5
read_all 6

# With a filesystem cache the read through the table still makes no request for the position delete files.
CACHE_SETTINGS="--filesystem_cache_name cache_for_readbigat --read_from_filesystem_cache_if_exists_otherwise_bypass_cache 0 --enable_filesystem_cache 1"
${CLICKHOUSE_CLIENT} $CACHE_SETTINGS --query_id "${Q}r1" --query "SELECT count(), sum(id) FROM t_cached"
${CLICKHOUSE_CLIENT} $CACHE_SETTINGS --query_id "${Q}r2" --query "SELECT count(), sum(id) FROM t_cached"
${CLICKHOUSE_CLIENT} $CACHE_SETTINGS --query_id "${Q}r3" --query "SELECT count(), sum(id), countIf(_etag != '') FROM t_cached"

mkdir -p "${LOCAL_DIR}"
cp -r "${CUR_DIR}/data_iceberg/ice_lens/orcfmt" "${LOCAL_DIR}/"
${CLICKHOUSE_CLIENT} --use_iceberg_metadata_files_cache 0 --query "CREATE TABLE orc ENGINE = IcebergLocal('${LOCAL_DIR}/orcfmt')"
${CLICKHOUSE_CLIENT} --use_iceberg_metadata_files_cache 0 --query_id "${Q}orc_both" --query "SELECT count(), sum(id) FROM orc"
${CLICKHOUSE_CLIENT} --use_iceberg_metadata_files_cache 0 --query_id "${Q}orc_second" --query "SELECT count(), sum(id) FROM orc WHERE id >= 4"

${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"

# The requests of a read for 4 more position delete files, and the position delete files that the read attaches to the data file.
${CLICKHOUSE_CLIENT} --query "
    SELECT
        read,
        sumIf(head, delete_files = 6) - sumIf(head, delete_files = 2),
        sumIf(attached, delete_files = 6) - sumIf(attached, delete_files = 2)
    FROM
    (
        SELECT
            splitByChar('_', substring(query_id, length('${Q}') + 1)) AS parts,
            parts[1] AS read,
            toUInt32(parts[2]) AS delete_files,
            ProfileEvents['S3HeadObject'] AS head,
            ProfileEvents['IcebergMinMaxNonPrunedDeleteFiles'] AS attached
        FROM system.query_log
        WHERE current_database = currentDatabase() AND type = 'QueryFinish'
            AND startsWith(query_id, '${Q}') AND match(substring(query_id, length('${Q}') + 1), '^(table|function)[01]_[26]$')
    )
    GROUP BY read
    ORDER BY read
"

# The cache serves a part of the second read. The read of `_etag` makes the requests for the data file and its 6 position delete files.
${CLICKHOUSE_CLIENT} --query "
    SELECT
        count(),
        anyIf(ProfileEvents['CachedReadBufferReadFromCacheBytes'], query_id = '${Q}r2') > 0,
        anyIf(ProfileEvents['S3HeadObject'], query_id = '${Q}r3') - anyIf(ProfileEvents['S3HeadObject'], query_id = '${Q}r2')
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query_id IN ('${Q}r2', '${Q}r3')
"

# The requests for the first ORC data file and its position delete file.
${CLICKHOUSE_CLIENT} --query "
    SELECT count(), sumIf(fetched, query_id = '${Q}orc_both') - sumIf(fetched, query_id = '${Q}orc_second')
    FROM
    (
        SELECT query_id, ProfileEvents['ObjectStorageMetadataFetchedForRead'] AS fetched
        FROM system.query_log
        WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query_id IN ('${Q}orc_both', '${Q}orc_second')
    )
"

${CLICKHOUSE_CLIENT} --query "DROP TABLE t"
${CLICKHOUSE_CLIENT} --query "DROP TABLE t_cached"
${CLICKHOUSE_CLIENT} --query "DROP TABLE orc"
