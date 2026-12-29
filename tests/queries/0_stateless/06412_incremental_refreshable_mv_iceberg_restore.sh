#!/usr/bin/env bash
# Tags: no-fasttest, atomic-database
# A restored incremental refreshable MV has a new UUID, so it is refused when its Iceberg target has only the cursors of other views.
# https://github.com/ClickHouse/ClickHouse/pull/139615#discussion_r5024544102

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TGT_PATH="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}/"
BACKUP="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS mv; DROP TABLE IF EXISTS tgt; DROP TABLE IF EXISTS src" >/dev/null 2>&1
    rm -rf "${TGT_PATH}"
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE src (k Int64)
    ENGINE = MergeTree ORDER BY k
    SETTINGS
        enable_block_number_column = 1,
        enable_block_offset_column = 1,
        add_minmax_index_for_block_number_column = 1,
        add_minmax_index_for_block_offset_column = 1,
        part_minmax_index_columns = 'with_block_number_offset';
    CREATE TABLE tgt (k Int64) ENGINE = IcebergLocal('${TGT_PATH}', 'Parquet');
    CREATE MATERIALIZED VIEW mv REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY AS SELECT k FROM src;
    INSERT INTO src SELECT number FROM numbers(5);
    SYSTEM REFRESH VIEW mv;
    SYSTEM WAIT VIEW mv;
    SELECT count(), uniqExact(k) FROM tgt;
"

${CLICKHOUSE_CLIENT} --query "BACKUP TABLE mv TO ${BACKUP} FORMAT Null"
${CLICKHOUSE_CLIENT} --query "DROP TABLE mv SYNC"

echo "=== restore is refused ==="
${CLICKHOUSE_CLIENT} --query "RESTORE TABLE mv FROM ${BACKUP} FORMAT Null" 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'
${CLICKHOUSE_CLIENT} --query "EXISTS TABLE mv; SELECT count(), uniqExact(k) FROM tgt"
