#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)

# An `INSERT` into many partitions of an Iceberg table writes the buffered rows early, as more row groups of the same data file.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

INSERT_SETTINGS="--allow_insert_into_iceberg=1 --max_threads=1 --max_insert_threads=1 --max_block_size=10000 --max_insert_block_size=10000
    --min_insert_block_size_rows=0 --min_insert_block_size_bytes=0"

# $1: table suffix, $2: clauses, $3: value of the limit
run_case()
{
    local table="t_${CLICKHOUSE_DATABASE}_$1"
    ${CLICKHOUSE_CLIENT} --query "
        CREATE TABLE ${table} (x Int64, p Int32, s String) ENGINE = IcebergLocal('${USER_FILES_PATH}/${table}/', 'Parquet') $2"
    # shellcheck disable=SC2086
    ${CLICKHOUSE_CLIENT} ${INSERT_SETTINGS} --iceberg_insert_max_partition_buffer_bytes="$3" --query "
        INSERT INTO ${table} SELECT number, number % 10, repeat('a', 100) FROM numbers(100000)"
    echo "$1"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT count(), min(num_row_groups) > 1, max(num_row_groups) > 1
        FROM file('${USER_FILES_PATH}/${table}/data/**.parquet', ParquetMetadata)"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT count(), uniqExact(x), sum(x), countIf(p != x % 10), countIf(s != repeat('a', 100)) FROM ${table}"
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE ${table}"
    rm -rf "${USER_FILES_PATH:?}/${table}"
}

run_case limited "PARTITION BY p" 1000000
run_case limited_one_thread "PARTITION BY p SETTINGS output_format_parquet_parallel_encoding = 0" 1000000
run_case unlimited "PARTITION BY p" 0
run_case sorted "PARTITION BY p ORDER BY x" 1000000
