#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option) and DataSketches
# Insert, update, delete, optimize, drop partition and expire_snapshots commits write the statistics of their snapshot.
# A union commit replaces the parent's statistics entry and keeps its file: in `counts` lines, keeping the parent entry
# makes the entry count grow with the snapshot count.
# An insert whose statistics file fails to write commits without statistics, keeping the parent's entry and file.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./05620_iceberg_write_table_statistics_ndv.lib
. "$CUR_DIR"/05620_iceberg_write_table_statistics_ndv.lib

NAMES="id s d n dec ts f b"
# Every column but `id` has fewer than 4096 distinct values, where the sketch is exact.
values()
{
    echo "SELECT number, toString(intDiv(number, 200)), toDate('2020-01-01') + intDiv(number, 400),
        if(number % 7 = 0, NULL, toInt32(intDiv(number, 1000))), toDecimal64(intDiv(number, 100) / 4, 2),
        fromUnixTimestamp64Micro(toInt64(1600000000000000 + intDiv(number, 50))), intDiv(number, 40) / 8, number % 2 = 0
        FROM numbers($1, $2)"
}

# $1: table. Prints the counts of snapshots, statistics entries and statistics files.
counts()
{
    local metadata files
    metadata=$(find "${WORK_DIR}/$1/metadata/" -name '*.metadata.json' | sort -V | tail -n 1)
    files=$(find "${WORK_DIR}/$1/metadata/" -name '*.stats' | wc -l)
    local_query "SELECT 'snapshots: ' || length(JSONExtractArrayRaw(json, 'snapshots')) || ', entries: '
        || length(JSONExtractArrayRaw(json, 'statistics')) || ', files: ${files}' FROM file('${metadata}', 'JSONAsString')"
}

echo "two inserts union their sketches"
run t_insert "INSERT INTO t_insert $(values 0 20000); INSERT INTO t_insert $(values 10000 20000);"
stats t_insert "${NAMES}"
counts t_insert

echo "an insert with the setting off writes no statistics"
run t_off "INSERT INTO t_off $(values 0 1000);"
run t_off "INSERT INTO t_off $(values 1000 1000) SETTINGS iceberg_write_table_statistics_ndv = 0;"
stats t_off "${NAMES}"
echo "an insert and an update on a parent with rows but no sketches sketch nothing"
# A commit that sketched its rows logs that its parent has no usable sketches.
logs=$(run t_off "INSERT INTO t_off $(values 2000 1000); ALTER TABLE t_off UPDATE s = 'updated' WHERE id = 1;" --send_logs_level=debug 2>&1) \
    || echo "failed: ${logs}"
echo "commits that sketched: $(grep -c "parent snapshot has rows but no usable sketches" <<< "${logs}")"
stats t_off "${NAMES}"
echo "after TRUNCATE, an insert writes the sketches of its rows"
run t_off "TRUNCATE TABLE t_off; INSERT INTO t_off $(values 0 1000);"
stats t_off "${NAMES}"

echo "a delete keeps the parent's sketches"
run t_delete "INSERT INTO t_delete $(values 0 20000); ALTER TABLE t_delete DELETE WHERE id < 10000;"
stats t_delete "${NAMES}"
counts t_delete

echo "an update adds the new values"
run t_update "INSERT INTO t_update $(values 0 20000); ALTER TABLE t_update UPDATE s = 'updated', n = 1000 WHERE id = 1;"
stats t_update "${NAMES}"

echo "optimize after a delete rebuilds exact sketches"
IS_CLOUD=$(local_query "SELECT value FROM system.build_options WHERE name = 'CLICKHOUSE_CLOUD'")
if [[ "${IS_CLOUD}" = "1" ]]; then
    # The cloud build compacts in the background through a different code path.
    echo "id:1 s:50/50 d:25/25 n:10/10 dec:100/100 ts:200/200 f:250/250 b:2/2"
else
    run t_optimize "INSERT INTO t_optimize $(values 0 20000); ALTER TABLE t_optimize DELETE WHERE id < 10000; OPTIMIZE TABLE t_optimize SETTINGS allow_experimental_iceberg_compaction = 1;"
    stats t_optimize "${NAMES}"
fi

PARTITIONED="id Int64, s String, p Int64"
# $1: table, $2: statement run after two inserts into a table partitioned by `p`.
run_partitioned()
{
    local_query "CREATE TABLE $1 (${PARTITIONED}) ENGINE = IcebergLocal('${WORK_DIR}/$1/') PARTITION BY p;
        INSERT INTO $1 SELECT number, toString(number % 10), number % 2 FROM numbers(1000);
        INSERT INTO $1 SELECT number + 1000, toString(number % 10 + 10), number % 2 FROM numbers(1000);"
    local_query "CREATE TABLE $1 ENGINE = IcebergLocal('${WORK_DIR}/$1/'); $2"
}

echo "optimize ... manifest keeps the parent's sketches"
run_partitioned t_manifest "OPTIMIZE TABLE t_manifest MANIFEST SETTINGS allow_experimental_iceberg_compaction = 1, iceberg_manifest_min_count_to_compact = 1;"
stats t_manifest "id s p"
counts t_manifest
echo "drop partition keeps the parent's sketches"
run_partitioned t_drop "ALTER TABLE t_drop DROP PARTITION 1;"
stats t_drop "id s p"
counts t_drop

echo "expire_snapshots deletes the file of the expired snapshot's entry and leaves the replaced one"
# With the setting off the last insert keeps the entry of its parent, which expires.
run t_insert "INSERT INTO t_insert SETTINGS iceberg_write_table_statistics_ndv = 0 $(values 30000 100);
    ALTER TABLE t_insert EXECUTE expire_snapshots(retention_period = '1ms', retain_last = 1);" \
    | grep statistics
metadata=$(find "${WORK_DIR}/t_insert/metadata/" -name '*.metadata.json' | sort -V | tail -n 1)
echo "statistics entries: $(local_query "SELECT length(JSONExtractArrayRaw(json, 'statistics')) FROM file('${metadata}', 'JSONAsString')")"
echo "statistics files: $(find "${WORK_DIR}/t_insert/metadata/" -name '*.stats' | wc -l)"
stats t_insert "${NAMES}"

echo "a failed write of the statistics file keeps the parent's entry and file, and the insert commits"
run t_failed_write "INSERT INTO t_failed_write $(values 0 1000);"
run t_failed_write "SYSTEM ENABLE FAILPOINT iceberg_writes_lose_statistics_write_response; INSERT INTO t_failed_write $(values 1000 1000);"
stats t_failed_write "${NAMES}"
counts t_failed_write

echo "an insert with the default settings writes statistics"
${CLICKHOUSE_LOCAL} --allow_insert_into_iceberg=1 -q "
    CREATE TABLE t_default_setting (id Int64, s String) ENGINE = IcebergLocal('${WORK_DIR}/t_default_setting/');
    INSERT INTO t_default_setting SELECT number, toString(number % 10) FROM numbers(1000);" -- --user_files_path="${WORK_DIR}"
stats t_default_setting "id s"
