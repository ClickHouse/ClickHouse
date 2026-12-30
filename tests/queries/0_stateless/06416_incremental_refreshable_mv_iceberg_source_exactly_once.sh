#!/usr/bin/env bash
# Tags: no-fasttest, atomic-database, no-parallel
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
# - no-parallel: the failpoint is a state of the whole server
#
# An incremental refreshable materialized view with an Iceberg source transfers each row once: a refresh that
# has inserted its rows and failed before it saved the cursor is repeated, and the deduplication of the target
# drops the rows that are already there.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_PATH="${CLICKHOUSE_USER_FILES_UNIQUE}"
trap 'rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}" 2>/dev/null' EXIT

CLIENT="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1"

refresh()
{
    ${CLIENT} --query "SYSTEM REFRESH VIEW $1"
    ${CLIENT} --query "SYSTEM WAIT VIEW $1" 2>&1 | grep -o -m1 'REFRESH_FAILED'
}

${CLIENT} --query "CREATE TABLE ice (id Int64, s String) ENGINE = IcebergLocal('${TABLE_PATH}/ice/', 'Parquet')"
${CLIENT} --query "
    CREATE TABLE mt (id Int64, s String) ENGINE = MergeTree ORDER BY id PARTITION BY id % 3
    SETTINGS non_replicated_deduplication_window = 10000"

# No retries of a failed refresh: every refresh below is started by the test.
${CLIENT} --query "
    CREATE MATERIALIZED VIEW ice_to_mt
    REFRESH EVERY 10 YEAR SETTINGS refresh_retries = 0 APPEND INCREMENTAL TO mt EMPTY
    AS SELECT id, upper(s) AS s FROM ice WHERE id % 2 = 0"

echo '--- first round'
${CLIENT} --query "INSERT INTO ice SELECT number, 'a' FROM numbers(10)"
refresh ice_to_mt
${CLIENT} --query "SELECT count(), uniqExact(id) FROM mt"

echo '--- a refresh fails after it has inserted its rows'
# The rows of a file are deduplicated in pieces of 65536 rows.
${CLIENT} --query "INSERT INTO ice SELECT number, 'b' FROM numbers(10, 200000)"
${CLIENT} --query "INSERT INTO ice VALUES (1000000, 'c')"
${CLIENT} --query "SYSTEM ENABLE FAILPOINT refresh_mv_incremental_fail_after_append"
refresh ice_to_mt
${CLIENT} --query "SYSTEM DISABLE FAILPOINT refresh_mv_incremental_fail_after_append"
${CLIENT} --query "SELECT count(), uniqExact(id) FROM mt"

echo '--- the refresh is repeated, with rows appended in between'
${CLIENT} --query "INSERT INTO ice VALUES (1000002, 'd'), (1000003, 'd')"
refresh ice_to_mt
${CLIENT} --query "SELECT count(), uniqExact(id), countIf(id >= 1000000) FROM mt"

echo '--- next round'
${CLIENT} --query "INSERT INTO ice VALUES (1000004, 'e')"
refresh ice_to_mt
${CLIENT} --query "SELECT count(), uniqExact(id), countIf(id >= 1000000) FROM mt"

echo '--- a query that does not keep the rows of the source'
${CLIENT} --query "
    CREATE MATERIALIZED VIEW ice_to_mt_grouped
    REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO mt EMPTY
    AS SELECT max(id) AS id, s FROM ice GROUP BY s" 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'

echo '--- a target that does not deduplicate'
${CLIENT} --query "CREATE TABLE mt_no_deduplication (id Int64, s String) ENGINE = MergeTree ORDER BY id"
${CLIENT} --query "
    CREATE MATERIALIZED VIEW ice_to_mt_no_deduplication
    REFRESH EVERY 10 YEAR SETTINGS refresh_retries = 0 APPEND INCREMENTAL TO mt_no_deduplication EMPTY
    AS SELECT id, s FROM ice"
refresh ice_to_mt_no_deduplication
${CLIENT} --query "
    SELECT exception LIKE '%non_replicated_deduplication_window = 0%' FROM system.view_refreshes
    WHERE database = currentDatabase() AND view = 'ice_to_mt_no_deduplication'"
${CLIENT} --query "SELECT count() FROM mt_no_deduplication"

${CLIENT} --query "DROP TABLE ice_to_mt"
${CLIENT} --query "DROP TABLE ice_to_mt_no_deduplication"
${CLIENT} --query "DROP TABLE mt"
${CLIENT} --query "DROP TABLE mt_no_deduplication"
${CLIENT} --query "DROP TABLE ice"
