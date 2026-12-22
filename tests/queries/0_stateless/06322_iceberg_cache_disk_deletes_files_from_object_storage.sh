#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-distributed-cache
# no-fasttest: Iceberg needs Avro and Parquet, and the `s3_cache` disk needs MinIO
# no-replicated-database, no-distributed-cache: the table uses `SETTINGS disk = ...`, as in 04208_iceberg_disk_with_cache_no_bad_cast

# An Iceberg table on a disk with a cache deletes its files from the object storage under the cache:
# `expire_snapshots`, `remove_orphan_files`, `OPTIMIZE TABLE` and `DROP TABLE` with `iceberg_delete_data_on_drop`.
# https://github.com/ClickHouse/ClickHouse/issues/144925

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

CH="${CLICKHOUSE_CLIENT} --session_timezone=UTC --allow_insert_into_iceberg=1 --allow_expire_snapshots=1 --allow_iceberg_remove_orphan_files=1 --iceberg_orphan_files_min_retention_seconds=0"
# A `Memory` database drops a table inside the query, so the query setting `iceberg_delete_data_on_drop` applies.
DATABASE="${CLICKHOUSE_DATABASE}_memory"
TABLE="${DATABASE}.t"
# The `s3_cache` disk is a cache over the `s3_disk` disk, which keeps its objects under `s3/` in the bucket.
TABLE_PATH="${CLICKHOUSE_TEST_UNIQUE_NAME}"

create()
{
    $CH -q "CREATE TABLE ${TABLE} (id Int64, p Int64) ENGINE = IcebergS3('${TABLE_PATH}/') PARTITION BY p
            SETTINGS disk = 's3_cache', allow_experimental_iceberg_compaction = 0"
}

# The `.parquet`, `.avro` and `.json` files of the table in the bucket, read without the disk and its cache. A position delete file counts as a data file.
files_in_bucket()
{
    $CH -q "SELECT multiIf(_file LIKE 'snap-%', 'manifest lists', _file LIKE '%.avro', 'manifests', _file LIKE '%.json', 'metadata files', 'data files') AS kind, count()
            FROM s3(s3_conn, filename = 's3/${TABLE_PATH}/**', format = One)
            WHERE match(_file, '[.](parquet|avro|json)$') GROUP BY kind ORDER BY kind"
}

objects_in_bucket()
{
    $CH -q "SELECT '$1', count() FROM s3(s3_conn, filename = 's3/${TABLE_PATH}/$2', format = One)"
}

$CH -q "CREATE DATABASE ${DATABASE} ENGINE = Memory"
create
$CH -q "INSERT INTO ${TABLE} VALUES (1, 1), (2, 2)"
$CH -q "ALTER TABLE ${TABLE} DROP PARTITION 2"

echo "expire_snapshots"
files_in_bucket
$CH -q "ALTER TABLE ${TABLE} EXECUTE expire_snapshots(retention_period = '1ms', retain_last = 1)" | grep -E "^(deleted_(data|manifest)|failed)"
files_in_bucket

echo "remove_orphan_files"
$CH -q "INSERT INTO FUNCTION s3(s3_conn, filename = 's3/${TABLE_PATH}/data/orphan.parquet', format = RawBLOB, structure = 'data String')
        SELECT 'orphan_data' SETTINGS s3_truncate_on_insert = 1"
objects_in_bucket "orphan files" "data/orphan*"
sleep 1.1
$CH -q "ALTER TABLE ${TABLE} EXECUTE remove_orphan_files(older_than = '$($CH -q "SELECT toString(now())")')" | grep -E "^(deleted_data|failed)"
objects_in_bucket "orphan files" "data/orphan*"

echo "drop"
$CH --iceberg_delete_data_on_drop=1 -q "DROP TABLE ${TABLE}"
objects_in_bucket "objects" "**"
create && echo "created again"
$CH --iceberg_delete_data_on_drop=1 -q "DROP TABLE ${TABLE}"

echo "optimize"
TABLE="${DATABASE}.t_optimize"
TABLE_PATH="${CLICKHOUSE_TEST_UNIQUE_NAME}_optimize"
create
$CH -q "INSERT INTO ${TABLE} VALUES (1, 1), (2, 1)"
$CH -q "ALTER TABLE ${TABLE} DELETE WHERE id = 1"
files_in_bucket
$CH -q "OPTIMIZE TABLE ${TABLE} SETTINGS allow_experimental_iceberg_compaction = 1"
files_in_bucket
$CH -q "SELECT * FROM ${TABLE}"

$CH --iceberg_delete_data_on_drop=1 -q "DROP TABLE ${TABLE}"
$CH -q "DROP DATABASE ${DATABASE}"
