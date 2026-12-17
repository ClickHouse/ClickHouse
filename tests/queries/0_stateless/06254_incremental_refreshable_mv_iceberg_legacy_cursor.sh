#!/usr/bin/env bash
# Tags: no-fasttest
# A second incremental refreshable MV cannot be created to an Iceberg table whose only refresh cursor is not bound to a view.
# https://github.com/ClickHouse/ClickHouse/pull/139615#discussion_r4865204610

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}"
# A view without a UUID writes only the cursor that is not bound to a view, as previous versions did.
MEM_DB="${CLICKHOUSE_DATABASE}_memory"
TGT="tgt_${CLICKHOUSE_DATABASE}_${RANDOM}"
TGT_PATH="${USER_FILES_PATH}/${TGT}/"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "
        DROP DATABASE IF EXISTS ${MEM_DB}; DROP TABLE IF EXISTS mv2;
        DROP TABLE IF EXISTS ${TGT}; DROP TABLE IF EXISTS src1; DROP TABLE IF EXISTS src2" >/dev/null 2>&1
    rm -rf "${TGT_PATH}"
}
trap cleanup EXIT

for src in src1 src2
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
${CLICKHOUSE_CLIENT} --query "CREATE DATABASE ${MEM_DB} ENGINE = Memory"

${CLICKHOUSE_CLIENT} --query "
    CREATE MATERIALIZED VIEW ${MEM_DB}.mv1 REFRESH EVERY 10 YEAR APPEND INCREMENTAL
        TO ${DB}.${TGT} EMPTY AS SELECT k FROM ${DB}.src1"

echo "=== first view ==="
${CLICKHOUSE_CLIENT} --query "INSERT INTO src1 SELECT number FROM numbers(5)"
${CLICKHOUSE_CLIENT} --query "SYSTEM REFRESH VIEW ${MEM_DB}.mv1"
${CLICKHOUSE_CLIENT} --query "SYSTEM WAIT VIEW ${MEM_DB}.mv1"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${TGT}"

echo "=== second view is rejected ==="
${CLICKHOUSE_CLIENT} --query "
    CREATE MATERIALIZED VIEW mv2 REFRESH EVERY 10 YEAR APPEND INCREMENTAL
        TO ${TGT} EMPTY AS SELECT k + 1000 AS k FROM src2" 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'
${CLICKHOUSE_CLIENT} --query "EXISTS TABLE mv2"
