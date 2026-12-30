#!/usr/bin/env bash
# Tags: no-fasttest, atomic-database
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
#
# An incremental refreshable materialized view with an Iceberg source: each refresh appends to the `MergeTree` target
# the rows that were appended to the Iceberg table since the previous refresh.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_PATH="${CLICKHOUSE_USER_FILES_UNIQUE}"
trap 'rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}" 2>/dev/null' EXIT

CLIENT="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1"

refresh()
{
    ${CLIENT} --query "SYSTEM REFRESH VIEW $1"
    ${CLIENT} --query "SYSTEM WAIT VIEW $1"
}

${CLIENT} --query "CREATE TABLE ice (id Int64, s String) ENGINE = IcebergLocal('${TABLE_PATH}/ice/', 'Parquet')"
${CLIENT} --query "CREATE TABLE mt (id Int64, s String) ENGINE = MergeTree ORDER BY id SETTINGS non_replicated_deduplication_window = 1000"
${CLIENT} --query "CREATE TABLE mt_filtered (id Int64, s String) ENGINE = MergeTree ORDER BY id SETTINGS non_replicated_deduplication_window = 1000"

${CLIENT} --query "
    CREATE MATERIALIZED VIEW ice_to_mt
    REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO mt EMPTY
    AS SELECT id, s FROM ice"

${CLIENT} --query "
    CREATE MATERIALIZED VIEW ice_to_mt_filtered
    REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO mt_filtered EMPTY
    AS SELECT id * 10 AS id, upper(s) AS s FROM ice WHERE ice.id % 2 = 0"

echo '--- empty source'
refresh ice_to_mt
${CLIENT} --query "SELECT count() FROM mt"

echo '--- first rows'
${CLIENT} --query "INSERT INTO ice VALUES (1, 'a'), (2, 'b')"
${CLIENT} --query "INSERT INTO ice VALUES (3, 'c')"
refresh ice_to_mt
${CLIENT} --query "SELECT id, s FROM mt ORDER BY id"

echo '--- no new rows'
refresh ice_to_mt
${CLIENT} --query "SELECT count(), uniqExact(id) FROM mt"

echo '--- appended rows'
${CLIENT} --query "INSERT INTO ice VALUES (4, 'd')"
${CLIENT} --query "INSERT INTO ice SELECT number, 'n' FROM numbers(5, 1000)"
refresh ice_to_mt
${CLIENT} --query "SELECT count(), uniqExact(id), min(id), max(id) FROM mt"

echo '--- a view with expressions and a filter'
refresh ice_to_mt_filtered
${CLIENT} --query "SELECT count(), uniqExact(id), min(id), max(id), arraySort(groupUniqArray(s)) FROM mt_filtered WHERE id <= 40"
${CLIENT} --query "SELECT count(), uniqExact(id) FROM mt_filtered"
${CLIENT} --query "INSERT INTO ice VALUES (2000, 'x'), (2001, 'y')"
refresh ice_to_mt_filtered
${CLIENT} --query "SELECT count(), uniqExact(id), max(id) FROM mt_filtered"

echo '--- deleted rows stay in the target, rows appended after the delete are transferred'
${CLIENT} --mutations_sync=2 --query "ALTER TABLE ice DELETE WHERE id = 3"
${CLIENT} --query "INSERT INTO ice VALUES (3000, 'z')"
refresh ice_to_mt
${CLIENT} --query "SELECT count(), uniqExact(id), countIf(id = 3), countIf(id >= 2000) FROM mt"

echo '--- a view created over a source with data: the first refresh reads the table as it is'
${CLIENT} --query "CREATE TABLE mt_late (id Int64, s String) ENGINE = MergeTree ORDER BY id SETTINGS non_replicated_deduplication_window = 1000"
${CLIENT} --query "
    CREATE MATERIALIZED VIEW ice_to_mt_late
    REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO mt_late EMPTY
    AS SELECT id, s FROM ice"
refresh ice_to_mt_late
${CLIENT} --query "SELECT count(), uniqExact(id), countIf(id = 3) FROM mt_late"
${CLIENT} --query "INSERT INTO ice VALUES (4000, 'w')"
refresh ice_to_mt_late
${CLIENT} --query "SELECT count(), uniqExact(id), countIf(id = 4000) FROM mt_late"

${CLIENT} --query "DROP TABLE ice_to_mt"
${CLIENT} --query "DROP TABLE ice_to_mt_filtered"
${CLIENT} --query "DROP TABLE ice_to_mt_late"
${CLIENT} --query "DROP TABLE mt"
${CLIENT} --query "DROP TABLE mt_filtered"
${CLIENT} --query "DROP TABLE mt_late"
${CLIENT} --query "DROP TABLE ice"
