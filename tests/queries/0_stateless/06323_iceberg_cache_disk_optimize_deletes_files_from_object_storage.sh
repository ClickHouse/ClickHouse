#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-distributed-cache
# no-fasttest: Iceberg needs Avro and Parquet, and the `s3_cache` disk needs MinIO
# no-replicated-database, no-distributed-cache: the table uses `SETTINGS disk = ...`, as in 04208_iceberg_disk_with_cache_no_bad_cast

# `OPTIMIZE TABLE` of an Iceberg table on a disk with a cache deletes the files it replaces from the object storage under the cache.
# https://github.com/ClickHouse/ClickHouse/issues/144925

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

CH="${CLICKHOUSE_CLIENT} --session_timezone=UTC --allow_insert_into_iceberg=1"
# A `Memory` database drops a table inside the query, so the query setting `iceberg_delete_data_on_drop` applies.
DATABASE="${CLICKHOUSE_DATABASE}_memory"
TABLE="${DATABASE}.t"
# The `s3_cache` disk is a cache over the `s3_disk` disk, which keeps its objects under `s3/` in the bucket.
TABLE_PATH="${CLICKHOUSE_TEST_UNIQUE_NAME}"

# The `.parquet`, `.avro` and `.json` files of the table in the bucket, read without the disk and its cache. A position delete file counts as a data file.
files_in_bucket()
{
    $CH -q "SELECT multiIf(_file LIKE 'snap-%', 'manifest lists', _file LIKE '%.avro', 'manifests', _file LIKE '%.json', 'metadata files', 'data files') AS kind, count()
            FROM s3(s3_conn, filename = 's3/${TABLE_PATH}/**', format = One)
            WHERE match(_file, '[.](parquet|avro|json)$') GROUP BY kind ORDER BY kind"
}

$CH -q "CREATE DATABASE ${DATABASE} ENGINE = Memory"
$CH -q "CREATE TABLE ${TABLE} (id Int64, p Int64) ENGINE = IcebergS3('${TABLE_PATH}/') PARTITION BY p
        SETTINGS disk = 's3_cache', allow_experimental_iceberg_compaction = 0"
$CH -q "INSERT INTO ${TABLE} VALUES (1, 1), (2, 1)"
$CH -q "ALTER TABLE ${TABLE} DELETE WHERE id = 1"
files_in_bucket
$CH -q "OPTIMIZE TABLE ${TABLE} SETTINGS allow_experimental_iceberg_compaction = 1"
files_in_bucket
$CH -q "SELECT * FROM ${TABLE}"

$CH --iceberg_delete_data_on_drop=1 -q "DROP TABLE ${TABLE}"
$CH -q "DROP DATABASE ${DATABASE}"
