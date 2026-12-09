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

echo "-- defaults with other identifier kinds"
S3_K_PATH="${CLICKHOUSE_DATABASE}/05979_top_k_default_only_k.parquet"
${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION s3(s3_conn, filename = '${S3_K_PATH}', format = Parquet)
    SELECT intDiv(number, 2000) * 10 + number % 10 AS k FROM numbers(20000)
    SETTINGS s3_truncate_on_insert = 1, output_format_parquet_row_group_size = 1000"
${CLICKHOUSE_CLIENT} --query "
    DROP DICTIONARY IF EXISTS d_05979;
    DROP TABLE IF EXISTS j_05979;
    CREATE DICTIONARY d_05979 (id UInt64, a UInt64 DEFAULT 0) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0);
    CREATE TABLE j_05979 (id UInt64, a UInt64) ENGINE = Join(ANY, LEFT, id);
    INSERT INTO j_05979 VALUES (1, 1);
    CREATE FUNCTION dictIdentity_${CLICKHOUSE_DATABASE} AS v -> v"

# The file stores only `k`, so `g` is computed from its default, which depends on the block size.
TOPK_OFF="enable_group_by_top_k_optimization = 0, enable_group_by_top_k_dynamic_filtering = 0, use_top_k_dynamic_filtering = 0"
TOPK_ON="enable_group_by_top_k_optimization = 1, group_by_top_k_optimization_observation_rows = 0, enable_group_by_top_k_dynamic_filtering = 1, use_top_k_dynamic_filtering = 1"
GROUP_BY_SETTINGS="max_threads = 1, max_parsing_threads = 1, max_block_size = 1000, use_query_condition_cache = 0, max_rows_to_group_by = 0,
    input_format_parquet_use_native_reader_v3 = 1, input_format_parquet_preserve_order = 1"
defaults=(
    "blockSize() + (1 AS x) + x"
    "blockSize() + dictGet(d_05979, 'a', toUInt64(1))"
    "blockSize() + joinGet(j_05979, 'a', toUInt64(1))"
    "blockSize() + arraySum(arrayMap(x -> x, [1]))"
)
for default in "${defaults[@]}"; do
    echo "${default}"
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t; CREATE TABLE t (k UInt64, g UInt64 DEFAULT ${default}) ENGINE = S3(s3_conn, filename = '${S3_K_PATH}', format = Parquet)"
    for topk in "${TOPK_OFF}" "${TOPK_ON}"; do
        ${CLICKHOUSE_CLIENT} --query "SELECT k, sum(g) FROM t GROUP BY k ORDER BY k LIMIT 1 SETTINGS ${GROUP_BY_SETTINGS}, ${topk}"
    done
done

echo "-- alias defined in another default"
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t; CREATE TABLE t (k UInt64, a UInt64 DEFAULT 0 + (1 AS x), g UInt64 DEFAULT blockSize() + x)
    ENGINE = S3(s3_conn, filename = '${S3_K_PATH}', format = Parquet)"
for topk in "${TOPK_OFF}" "${TOPK_ON}"; do
    ${CLICKHOUSE_CLIENT} --query "SELECT k, sum(a), sum(g) FROM t GROUP BY k ORDER BY k LIMIT 1 SETTINGS ${GROUP_BY_SETTINGS}, ${topk}"
done

# The file stores `g`, but not the column that the default reads.
echo "-- unread input behind a function, a lambda or an alias"
schemas=(
    "k UInt64, v UInt64, g UInt64 DEFAULT dictIdentity_${CLICKHOUSE_DATABASE}(v)"
    "k UInt64, \`x.a\` UInt64, g UInt64 DEFAULT arraySum(arrayMap(x -> \`x.a\` + x, [1]))"
    "k UInt64, v UInt64, g UInt64 DEFAULT (v AS x) + x"
)
for schema in "${schemas[@]}"; do
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t; CREATE TABLE t (${schema}) ENGINE = S3(s3_conn, filename = '${S3_PATH}', format = Parquet)"
    ${CLICKHOUSE_CLIENT} --query "${QUERIES}"
done

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE t;
    DROP DICTIONARY d_05979;
    DROP TABLE j_05979;
    DROP FUNCTION dictIdentity_${CLICKHOUSE_DATABASE}"
