#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)

# The data manifests of a table partitioned by the `year`, `month`, `day` or `hour` transform of a `timestamp`,
# `timestamptz` or `date` column are rewritten: merged by an INSERT, consolidated by OPTIMIZE TABLE ... MANIFEST,
# and rewritten without the dropped files by ALTER TABLE ... DROP PARTITION.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PREFIX="t_${CLICKHOUSE_DATABASE}_${RANDOM}"

trap 'rm -rf "${USER_FILES_PATH}/${PREFIX}_"*' EXIT

CLIENT="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --use_iceberg_metadata_files_cache=0"

# A query of the manifests of the current snapshot, and the added and existing data files they list.
manifests()
{
    local manifest_list
    manifest_list=$(python3 - "${USER_FILES_PATH}/$1/metadata" <<'PY'
import glob, json, os, re, sys
directory = sys.argv[1]
latest = max(glob.glob(os.path.join(directory, "*.metadata.json")), key=lambda p: int(re.search(r"v(\d+)[^/]*\.metadata\.json$", p).group(1)))
meta = json.load(open(latest))
snapshot = next(s for s in meta["snapshots"] if s["snapshot-id"] == meta["current-snapshot-id"])
path = snapshot["manifest-list"]
if path.startswith("file://"):
    path = path[len("file://"):]
print(path)
PY
)
    echo "SELECT count(), sum(added_files_count), sum(existing_files_count) FROM file('${manifest_list}', 'Avro');"
}

# ClickHouse writes a `DateTime64` column as the Iceberg type `timestamp`. Declares the column `ts` as `timestamptz`
# in every metadata file, as another engine would write it.
declare_timestamptz()
{
    python3 - "${USER_FILES_PATH}/$1/metadata" <<'PY'
import glob, json, os, sys
for path in glob.glob(os.path.join(sys.argv[1], "*.metadata.json")):
    meta = json.load(open(path))
    for schema in meta["schemas"]:
        for field in schema["fields"]:
            if field["name"] == "ts":
                assert field["type"] == "timestamp", field["type"]
                field["type"] = "timestamptz"
    json.dump(meta, open(path, "w"))
PY
}

# $1 - the Iceberg type of the partition source column, $2 - the transform, $3 - the ClickHouse type, $4 - the function.
run_case()
{
    local iceberg_type="$1" transform="$2" column_type="$3" function="$4"
    local table="${PREFIX}_${transform}_${iceberg_type}"
    local value="toDateTime64('2020-01-01 00:00:00', 6, 'UTC') + INTERVAL number * 400 DAY + INTERVAL number HOUR"

    echo "${transform}(${iceberg_type})"
    # Four inserts into four partitions: four manifests. The fifth insert merges the four manifests into one; for a
    # `timestamptz` column it follows the rewrite of the metadata.
    # The partition of the second row is calculated from the inserted value, which has an explicit time zone: the
    # table shows a `timestamp` column without one, so the same function of the column depends on `session_timezone`.
    local fifth_insert="
        SET iceberg_manifest_min_count_to_compact = 2;
        INSERT INTO ${table} SELECT number, ${value} FROM numbers(5, 1);"
    local partition
    partition=$(${CLIENT} --query "
        CREATE TABLE ${table} (id Int64, ts ${column_type})
        ENGINE = IcebergLocal('${USER_FILES_PATH}/${table}/', 'Parquet') PARTITION BY ${function}(ts);
        SET iceberg_manifest_min_count_to_compact = 1000;
        INSERT INTO ${table} SELECT number, ${value} FROM numbers(1, 1);
        INSERT INTO ${table} SELECT number, ${value} FROM numbers(2, 1);
        INSERT INTO ${table} SELECT number, ${value} FROM numbers(3, 1);
        INSERT INTO ${table} SELECT number, ${value} FROM numbers(4, 1);
        $(if [ "${iceberg_type}" = "timestamptz" ]; then echo "DROP TABLE ${table};"; else echo "${fifth_insert}"; fi)
        SELECT ${function}(${value}) FROM numbers(2, 1)")

    if [ "${iceberg_type}" = "timestamptz" ]
    then
        declare_timestamptz "${table}"
        ${CLIENT} --query "
            CREATE TABLE ${table} ENGINE = IcebergLocal('${USER_FILES_PATH}/${table}/', 'Parquet');
            ${fifth_insert}"
    fi

    ${CLIENT} --query "
        $(manifests "${table}")
        OPTIMIZE TABLE ${table} MANIFEST
        SETTINGS allow_experimental_iceberg_compaction = 1, iceberg_manifest_min_count_to_compact = 1,
            iceberg_insert_single_manifest_for_all_partitions = 1"

    # The only manifest lists the files of all partitions, so it is rewritten without the file of the dropped one.
    ${CLIENT} --query "
        $(manifests "${table}")
        ALTER TABLE ${table} DROP PARTITION ${partition}"

    ${CLIENT} --query "
        $(manifests "${table}")
        SELECT count(), groupArray(id) FROM (SELECT id FROM ${table} ORDER BY id);
        DROP TABLE ${table}"
}

run_case timestamptz year "DateTime64(6, 'UTC')" toYearNumSinceEpoch
run_case timestamptz month "DateTime64(6, 'UTC')" toMonthNumSinceEpoch
run_case timestamptz day "DateTime64(6, 'UTC')" toRelativeDayNum
run_case timestamptz hour "DateTime64(6, 'UTC')" toRelativeHourNum
run_case timestamp day "DateTime64(6, 'UTC')" toRelativeDayNum
run_case timestamp hour "DateTime64(6, 'UTC')" toRelativeHourNum
run_case date year Date32 toYearNumSinceEpoch
run_case date month Date32 toMonthNumSinceEpoch
run_case date day Date32 toRelativeDayNum
