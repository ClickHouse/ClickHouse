#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-fasttest
# Tag no-parallel: FileLog -> MV streaming latency depends on `BackgroundSchedulePool`
# scheduling. Same precedent as `02024_storage_filelog_mv.sh`.

set -eu

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

DB="rdb_${CLICKHOUSE_TEST_UNIQUE_NAME}"
ZK_PATH="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
STREAM_DIR="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
STREAM_TBL="stream_${CLICKHOUSE_TEST_UNIQUE_NAME}"
OUT_TBL="out_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    $CLICKHOUSE_CLIENT --query "DROP DATABASE IF EXISTS ${DB} SYNC" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS ${STREAM_TBL} SYNC" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS ${OUT_TBL} SYNC" >/dev/null 2>&1 || true
    $CLICKHOUSE_KEEPER_CLIENT -q "rmr '${ZK_PATH}'" >/dev/null 2>&1 || true
    rm -rf "${STREAM_DIR}"
}
trap cleanup EXIT

mkdir -p "${STREAM_DIR}"
: > "${STREAM_DIR}/data.tsv"

$CLICKHOUSE_CLIENT --multiquery --query "
CREATE TABLE ${STREAM_TBL} (n Int32)
    ENGINE = FileLog('${STREAM_DIR}/', 'TSV')
    SETTINGS poll_directory_watch_events_backoff_max = 1000;
CREATE TABLE ${OUT_TBL} (n Int32) ENGINE = MergeTree ORDER BY n;
CREATE DATABASE ${DB} ENGINE = Replicated('${ZK_PATH}', 's1', 'r1')
    SETTINGS max_broken_tables_ratio = 1;
CREATE MATERIALIZED VIEW ${DB}.old_mv TO ${CLICKHOUSE_DATABASE}.${OUT_TBL}
    AS SELECT * FROM ${CLICKHOUSE_DATABASE}.${STREAM_TBL};
CREATE MATERIALIZED VIEW ${DB}.keep_mv TO ${CLICKHOUSE_DATABASE}.${OUT_TBL}
    AS SELECT * FROM ${CLICKHOUSE_DATABASE}.${STREAM_TBL};
" >/dev/null

$CLICKHOUSE_KEEPER_CLIENT -q "rm '${ZK_PATH}/metadata/old_mv'"
$CLICKHOUSE_KEEPER_CLIENT -q "rmr '${ZK_PATH}/replicas/s1|r1'"

$CLICKHOUSE_CLIENT --multiquery --query "
SYSTEM RESTORE DATABASE REPLICA ${DB};
SYSTEM SYNC DATABASE REPLICA ${DB};
"

printf '99\n' >> "${STREAM_DIR}/data.tsv"

for _ in $(seq 1 120); do
    cnt=$($CLICKHOUSE_CLIENT --query "SELECT count() FROM ${OUT_TBL}")
    if [ "${cnt}" = "1" ]; then
        break
    fi
    sleep 0.25
done

$CLICKHOUSE_CLIENT --multiquery --query "
SELECT
    has(dependencies_table, 'old_mv'),
    has(dependencies_table, 'keep_mv')
FROM system.tables
WHERE database = currentDatabase() AND name = '${STREAM_TBL}';
SELECT * FROM ${OUT_TBL};
"
