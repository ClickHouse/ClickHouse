#!/usr/bin/env bash
# Tags: no-fasttest, atomic-database
# Two incremental refreshable MVs write to one Iceberg table: each resumes from its own cursor, not from the other's.
# https://github.com/ClickHouse/ClickHouse/issues/120365

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

SRC1="src1_${CLICKHOUSE_DATABASE}_${RANDOM}"
SRC2="src2_${CLICKHOUSE_DATABASE}_${RANDOM}"
TGT="tgt_${CLICKHOUSE_DATABASE}_${RANDOM}"
MV1="mv1_${CLICKHOUSE_DATABASE}_${RANDOM}"
MV2="mv2_${CLICKHOUSE_DATABASE}_${RANDOM}"
TGT_PATH="${USER_FILES_PATH}/${TGT}/"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "
        DROP TABLE IF EXISTS ${MV1}; DROP TABLE IF EXISTS ${MV2};
        DROP TABLE IF EXISTS ${TGT}; DROP TABLE IF EXISTS ${SRC1}; DROP TABLE IF EXISTS ${SRC2}" >/dev/null 2>&1
    rm -rf "${TGT_PATH}"
}
trap cleanup EXIT

for src in "${SRC1}" "${SRC2}"
do
    ${CLICKHOUSE_CLIENT} --query "
        CREATE TABLE ${src} (k Int64)
        ENGINE = MergeTree ORDER BY k
        SETTINGS
            enable_block_number_column = 1,
            enable_block_offset_column = 1,
            add_minmax_index_for_block_number_column = 1,
            add_minmax_index_for_block_offset_column = 1,
            part_minmax_index_columns = 'with_block_number_offset'
    "
done

${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${TGT} (k Int64) ENGINE = IcebergLocal('${TGT_PATH}', 'Parquet')"

${CLICKHOUSE_CLIENT} --query "
    CREATE MATERIALIZED VIEW ${MV1} REFRESH EVERY 10 YEAR APPEND INCREMENTAL
        TO ${TGT} EMPTY AS SELECT k FROM ${SRC1}"
${CLICKHOUSE_CLIENT} --query "
    CREATE MATERIALIZED VIEW ${MV2} REFRESH EVERY 10 YEAR APPEND INCREMENTAL
        TO ${TGT} EMPTY AS SELECT k + 1000 AS k FROM ${SRC2}"

function refresh()
{
    ${CLICKHOUSE_CLIENT} --query "SYSTEM REFRESH VIEW $1"
    ${CLICKHOUSE_CLIENT} --query "SYSTEM WAIT VIEW $1"
    ${CLICKHOUSE_CLIENT} --query "SELECT count(), uniqExact(k), countIf(k >= 1000) FROM ${TGT}"
}

echo "=== first view ==="
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${SRC1} SELECT number FROM numbers(3)"
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${SRC1} SELECT number FROM numbers(3, 2)"
refresh "${MV1}"

echo "=== second view starts from its own beginning ==="
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${SRC2} SELECT number FROM numbers(10)"
refresh "${MV2}"

echo "=== first view resumes after the second one committed ==="
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${SRC1} SELECT number FROM numbers(5, 4)"
refresh "${MV1}"

echo "=== second view resumes after the first one committed ==="
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${SRC2} SELECT number FROM numbers(10, 1)"
refresh "${MV2}"

echo "=== nothing new ==="
refresh "${MV1}"
refresh "${MV2}"
