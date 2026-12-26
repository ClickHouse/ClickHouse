#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs S3

# The estimate of a read of plain Parquet files from their footers (`use_parquet_metadata_statistics`) does not take the
# NULL count of the files that have it for the NULLs of all files. `05895_optional_without_null_counts.parquet` (from
# `data_minio`, written by `pyarrow` with `write_statistics=False`) has 20 NULLs of `d` in 20000 rows and no NULL counts;
# the file written by ClickHouse has 20000 rows without NULLs and the NULL counts. If the read of both took the NULL count
# of the second file for all rows, `d IS NULL` would be estimated as no rows at all.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_DATABASE}_05964"
STRUCTURE="id Int64, d Nullable(String)"

SETTINGS="SET use_statistics = 1, use_parquet_metadata_statistics = 1,
    query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'auto',
    enable_join_runtime_filters = 0, enable_parallel_replicas = 0;"

$CLICKHOUSE_CLIENT --query "
INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/without_null_counts.parquet', format = RawBLOB)
SELECT * FROM s3(s3_conn, filename = '05895_optional_without_null_counts.parquet', format = RawBLOB)
SETTINGS s3_truncate_on_insert = 1;

INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/with_null_counts.parquet', format = Parquet, structure = '${STRUCTURE}')
SELECT number, toString(number % 100) FROM numbers(20000)
SETTINGS s3_truncate_on_insert = 1;
"

$CLICKHOUSE_CLIENT --query "
$SETTINGS
SELECT 'The rows and NULLs of the files';
SELECT _file, count(), countIf(d IS NULL)
FROM s3(s3_conn, filename = '${DIR}/*.parquet', format = Parquet, structure = '${STRUCTURE}')
GROUP BY _file ORDER BY _file;

SELECT 'The NULL counts of d in the files';
SELECT _file, groupUniqArray(tupleElement(column, 'statistics').null_count)
FROM s3(s3_conn, filename = '${DIR}/*.parquet', format = ParquetMetadata)
ARRAY JOIN arrayJoin(row_groups).columns AS column
WHERE tupleElement(column, 'name') = 'd'
GROUP BY _file ORDER BY _file;

SELECT 'The rows of d IS NULL are not estimated as none';
SELECT arrayMin(arrayMap(x -> toFloat64(x), extractAll(arrayStringConcat(groupArray(explain), '\n'), 'rows estimated ([0-9.]+)'))) > 1
FROM (EXPLAIN SELECT count()
    FROM s3(s3_conn, filename = '${DIR}/*.parquet', format = Parquet, structure = '${STRUCTURE}') AS a
    JOIN s3(s3_conn, filename = '${DIR}/with_null_counts.parquet', format = Parquet, structure = '${STRUCTURE}') AS b ON a.id = b.id
    WHERE a.d IS NULL);
"
