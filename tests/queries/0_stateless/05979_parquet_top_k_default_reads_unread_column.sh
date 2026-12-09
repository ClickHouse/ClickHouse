#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: reads Parquet files, uses S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR=$(mktemp -d "${CLICKHOUSE_TMP}/05979_parquet_top_k_XXXXXX")
trap 'rm -rf "${DIR}"' EXIT

# The file stores `g`, the queries read `g` but not `v` that its default reads.
DATA="SELECT number AS k, number AS v, number * 10 AS g FROM numbers(10)"
SETTINGS="use_top_k_dynamic_filtering = 1, query_plan_max_limit_for_top_k_optimization = 1000,
    enable_group_by_top_k_optimization = 1, enable_group_by_top_k_dynamic_filtering = 1"

schemas=(
    "k UInt64, v UInt64, g UInt64 DEFAULT v % 7"
    "k UInt64, v UInt64, g UInt64 DEFAULT v + rowNumberInBlock()"
    "k UInt64, v UInt64, g UInt64 DEFAULT v + arraySum(arrayMap(v -> v + 1, [1, 2]))"
)

QUERIES="SELECT k, g FROM t ORDER BY k LIMIT 3 SETTINGS ${SETTINGS};
    SELECT k, sum(g) FROM t GROUP BY k ORDER BY k LIMIT 2 SETTINGS ${SETTINGS};"

echo "-- file"
${CLICKHOUSE_LOCAL} --query "INSERT INTO FUNCTION file('${DIR}/t.parquet', Parquet) ${DATA}"
for schema in "${schemas[@]}"; do
    echo "${schema}"
    ${CLICKHOUSE_LOCAL} --query "CREATE TABLE t (${schema}) ENGINE = File(Parquet, '${DIR}/t.parquet'); ${QUERIES}"
done

echo "-- s3"
S3_PATH="${CLICKHOUSE_DATABASE}/05979_top_k_default_reads_unread_column.parquet"
${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION s3(s3_conn, filename = '${S3_PATH}', format = Parquet) ${DATA} SETTINGS s3_truncate_on_insert = 1"
for schema in "${schemas[@]}"; do
    echo "${schema}"
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t; CREATE TABLE t (${schema}) ENGINE = S3(s3_conn, filename = '${S3_PATH}', format = Parquet)"
    ${CLICKHOUSE_CLIENT} --query "${QUERIES}"
done

echo "-- url"
for schema in "${schemas[@]}"; do
    echo "${schema}"
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t; CREATE TABLE t (${schema}) ENGINE = URL('http://localhost:11111/test/${S3_PATH}', Parquet)"
    ${CLICKHOUSE_CLIENT} --query "${QUERIES}"
done
${CLICKHOUSE_CLIENT} --query "DROP TABLE t"

echo "-- lambda field in a default"
${CLICKHOUSE_LOCAL} --query "INSERT INTO FUNCTION file('${DIR}/lambda.parquet', Parquet)
    SELECT intDiv(number, 2000) * 10 + number % 10 AS k FROM numbers(20000)
    SETTINGS output_format_parquet_row_group_size = 1000, engine_file_truncate_on_insert = 1"
for lambda in "x -> x.a" "\`x.y\` -> \`x.y\`.a"; do
    ${CLICKHOUSE_LOCAL} --query "
        CREATE TABLE t (k UInt64, g UInt64 DEFAULT blockSize() + arraySum(arrayMap(${lambda}, CAST([tuple(1)], 'Array(Tuple(a UInt64))'))))
        ENGINE = File(Parquet, '${DIR}/lambda.parquet');
        SET max_threads = 1, max_parsing_threads = 1, max_block_size = 1000, use_query_condition_cache = 0, max_rows_to_group_by = 0,
            input_format_parquet_use_native_reader_v3 = 1, input_format_parquet_preserve_order = 1;
        SELECT k, sum(g) FROM t GROUP BY k ORDER BY k LIMIT 1 SETTINGS enable_group_by_top_k_optimization = 0, enable_group_by_top_k_dynamic_filtering = 0, use_top_k_dynamic_filtering = 0;
        SELECT k, sum(g) FROM t GROUP BY k ORDER BY k LIMIT 1 SETTINGS enable_group_by_top_k_optimization = 1, group_by_top_k_optimization_observation_rows = 0, enable_group_by_top_k_dynamic_filtering = 1, use_top_k_dynamic_filtering = 1"
done
