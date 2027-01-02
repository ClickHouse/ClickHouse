#!/usr/bin/env bash
# Tags: no-fasttest, long
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option) and DataSketches
# - long: about 100 clickhouse-local runs, which add up past the 180s flaky-check cap under ASan
# MATERIALIZE STATISTICS makes the sketches of the current snapshot exact, reading only the files added after an exact base.
# `materialize` prints the files it read; `stats` prints `column:ndv/distinct@N` against `uniqExact`, where `@N` is
# the `clickhouse-exact-schema-id` of the sketch and `@-` a sketch that is not exact (a commit's).
# A shell test: the counters come from the per-process `system.events` of clickhouse-local.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORK_DIR}"
mkdir -p "${WORK_DIR}"
trap 'rm -rf "${WORK_DIR}"' EXIT

# $1: statements on the table $2, then settings. One file per INSERT; commits write no statistics unless NDV=1.
local_query()
{
    ${CLICKHOUSE_LOCAL} --allow_insert_into_iceberg=1 \
        --max_insert_threads=1 --iceberg_write_table_statistics_ndv="${NDV:-0}" "${@:3}" -q "CREATE TABLE $2 ENGINE = IcebergLocal('${WORK_DIR}/$2/'${FORMAT:+, '${FORMAT}'}) ${TABLE_SETTINGS:-}; $1" -- --user_files_path="${WORK_DIR}"
}

# $1: table, $2: columns, $3: clauses after the engine.
create()
{
    ${CLICKHOUSE_LOCAL} --allow_insert_into_iceberg=1 -q "CREATE TABLE $1 ($2) ENGINE = IcebergLocal('${WORK_DIR}/$1/'${FORMAT:+, '${FORMAT}'}) ${3:-}"
}

# $1: table, $2: first id, $3: rows. Fewer than 4096 distinct values per column, where the sketch is lossless.
insert()
{
    local_query "INSERT INTO $1 SELECT number + $2, toString(intDiv(number + $2, 3)), toInt32((number + $2) % 50) FROM numbers($3)" "$1"
}

# $1: table, $2: columns.
materialize()
{
    local_query "ALTER TABLE $1 MATERIALIZE STATISTICS $2;
        SELECT 'read files', sumIf(value, event = 'IcebergMetadataReturnedObjectInfos') FROM system.events" "$1"
}

# $1: table, $2: its column names.
stats()
{
    local metadata distinct_values
    metadata=$(find "${WORK_DIR}/$1/metadata/" -name '*.metadata.json' | sort -V | tail -n 1)
    distinct_values=$(for column in $2; do echo "'${column}', uniqExact(${column})"; done | paste -sd, -)
    local_query "
        WITH
            (SELECT map(${distinct_values}) FROM $1) AS distinct_values,
            (SELECT json FROM file('${metadata}', 'JSONAsString')) AS m,
            arrayFilter(e -> JSONExtractInt(e, 'snapshot-id') = JSONExtractInt(m, 'current-snapshot-id'), JSONExtractArrayRaw(m, 'statistics')) AS entries,
            JSONExtractArrayRaw(arrayFirst(s -> JSONExtractInt(s, 'schema-id') = JSONExtractInt(m, 'current-schema-id'), JSONExtractArrayRaw(m, 'schemas')), 'fields') AS fields,
            arrayMap(blob -> (
                JSONExtractString(arrayFirst(f -> JSONExtractInt(f, 'id') = JSONExtractInt(blob, 'fields', 1), fields), 'name'),
                JSONExtractString(blob, 'properties', 'ndv'),
                JSONExtractString(blob, 'properties', 'clickhouse-exact-schema-id')), JSONExtractArrayRaw(entries[1], 'blob-metadata')) AS ndvs
        SELECT if(empty(entries), 'no statistics', arrayStringConcat(arraySort(arrayMap(x -> x.1 || ':' || x.2 || '/' || toString(distinct_values[x.1])
            || '@' || if(x.3 = '', '-', x.3), ndvs)), ' '))" "$1"
}

COLUMNS="id Int64, s String, n Int32"

echo "full on a table filled with the setting off"
create t "${COLUMNS}"
insert t 0 300; insert t 300 300; insert t 600 300
stats t "id s n"
materialize t ALL
stats t "id s n"

echo "incremental after appends reads only the new files"
insert t 900 300; insert t 1200 300
materialize t ALL
stats t "id s n"

echo "OPTIMIZE MANIFEST keeps it incremental"
insert t 1500 300
# In the cloud build the query setting also enables background compaction, which merges the data files; the table setting stops that.
TABLE_SETTINGS="SETTINGS allow_experimental_iceberg_compaction = 0" local_query "OPTIMIZE TABLE t MANIFEST SETTINGS iceberg_manifest_min_count_to_compact = 1" t --allow_experimental_iceberg_compaction=1
materialize t ALL
stats t "id s n"

echo "already exact: no-op"
metadata_files=$(find "${WORK_DIR}/t/metadata/" -name '*.metadata.json' | wc -l)
materialize t ALL > /dev/null
[ "$(find "${WORK_DIR}/t/metadata/" -name '*.metadata.json' | wc -l)" = "${metadata_files}" ] && echo "no new metadata file"

echo "full after DELETE"
local_query "ALTER TABLE t DELETE WHERE n < 10 SETTINGS mutations_sync = 2" t
materialize t ALL
stats t "id s n"

echo "full after DROP PARTITION"
create t_part "${COLUMNS}" "PARTITION BY n"
local_query "INSERT INTO t_part SELECT number, toString(number), toInt32(number % 3) FROM numbers(300)" t_part
materialize t_part ALL > /dev/null
local_query "ALTER TABLE t_part DROP PARTITION 1" t_part
materialize t_part ALL
stats t_part "id s n"

echo "after MODIFY COLUMN, an INSERT extends the sketches a full run wrote for the new type"
create t_promote "${COLUMNS}"
insert t_promote 0 300
materialize t_promote ALL > /dev/null
local_query "ALTER TABLE t_promote MODIFY COLUMN n Int64" t_promote
materialize t_promote ALL > /dev/null
NDV=1 insert t_promote 300 300
stats t_promote "id s n"

echo "MODIFY COLUMN with a later commit: full"
create t_promote2 "${COLUMNS}"
insert t_promote2 0 300
materialize t_promote2 ALL > /dev/null
local_query "ALTER TABLE t_promote2 MODIFY COLUMN n Int64" t_promote2
insert t_promote2 300 300
materialize t_promote2 ALL
stats t_promote2 "id s n"

echo "format version 1: always full"
create t_v1 "${COLUMNS}" "SETTINGS iceberg_format_version = 1"
insert t_v1 0 300
materialize t_v1 ALL > /dev/null
insert t_v1 300 300
materialize t_v1 ALL
stats t_v1 "id s n"

echo "a column subset keeps the other columns' sketches"
create t_subset "${COLUMNS}"
NDV=1 insert t_subset 0 300
NDV=1 local_query "ALTER TABLE t_subset DELETE WHERE n < 10 SETTINGS mutations_sync = 2" t_subset
stats t_subset "id s n"
materialize t_subset "s"
stats t_subset "id s n"
echo "and a second subset run on the same snapshot keeps the first one's"
materialize t_subset "n, id"
stats t_subset "id s n"

echo "a base must be exact for every chosen column: incremental for s (a repeated column is one), full for ALL"
create t_base "${COLUMNS}"
insert t_base 0 300
materialize t_base "s" > /dev/null
insert t_base 300 300
materialize t_base "s, s"
insert t_base 600 300
materialize t_base ALL
stats t_base "id s n"

echo "commits leave the sketches not exact"
create t_marker "${COLUMNS}"
insert t_marker 0 300
materialize t_marker ALL > /dev/null
NDV=1 insert t_marker 300 300
stats t_marker "id s n"
echo "and the next run reads only the files added since the last one"
materialize t_marker ALL
stats t_marker "id s n"
echo "and drops the base's entry: statistics entries"
python3 -c "import json, sys; print(len(json.load(open(sys.argv[1]))['statistics']))" "$(find "${WORK_DIR}/t_marker/metadata/" -name '*.metadata.json' | sort -V | tail -n 1)"

echo "an ORC table"
FORMAT=ORC
create t_orc "${COLUMNS}"
insert t_orc 0 300
materialize t_orc ALL
stats t_orc "id s n"
unset FORMAT

echo "a stale version hint: the run materializes the latest snapshot"
export TABLE_SETTINGS="SETTINGS iceberg_use_version_hint = 1"
create t_hint "${COLUMNS}" "${TABLE_SETTINGS}"
insert t_hint 0 300
cp "${WORK_DIR}/t_hint/metadata/version-hint.text" "${WORK_DIR}/version-hint.text"
insert t_hint 300 300
cp "${WORK_DIR}/version-hint.text" "${WORK_DIR}/t_hint/metadata/version-hint.text"
materialize t_hint ALL
stats t_hint "id s n"
unset TABLE_SETTINGS

echo "a sketch that is not exact does not replace the default sketch of a column added after its snapshot"
create t_foreign "id Int64, c Nullable(Int32)"
NDV=1 local_query "INSERT INTO t_foreign SELECT number, 5 FROM numbers(10)" t_foreign
# As if another engine sketched `c` for a snapshot whose schema lacks it: the sketch hashes `5` as an int.
python3 -c "
import json, sys
path = sys.argv[1]
m = json.load(open(path))
m['schemas'].append({'type': 'struct', 'schema-id': 99, 'fields': [f for f in m['schemas'][0]['fields'] if f['name'] == 'id']})
next(s for s in m['snapshots'] if s['snapshot-id'] == m['current-snapshot-id'])['schema-id'] = 99
json.dump(m, open(path, 'w'))
" "$(find "${WORK_DIR}/t_foreign/metadata/" -name '*.metadata.json' | sort -V | tail -n 1)"
local_query "ALTER TABLE t_foreign MODIFY COLUMN c Nullable(Int64)" t_foreign
NDV=1 local_query "INSERT INTO t_foreign SELECT 10, 5" t_foreign
stats t_foreign "id c"

echo "a snapshot that is its own parent: full"
create t_cycle "${COLUMNS}"
insert t_cycle 0 300
python3 -c "import json, sys; m = json.load(open(sys.argv[1])); m['snapshots'][-1]['parent-snapshot-id'] = m['snapshots'][-1]['snapshot-id']; json.dump(m, open(sys.argv[1], 'w'))" "$(find "${WORK_DIR}/t_cycle/metadata/" -name '*.metadata.json' | sort -V | tail -n 1)"
materialize t_cycle ALL

echo "rejects an unknown column"
local_query "ALTER TABLE t MATERIALIZE STATISTICS missing" t 2>&1 | grep -o -m1 "NO_SUCH_COLUMN_IN_TABLE"
echo "rejects an unsupported type"
create t_types "id Int64, a Array(Int32)"
local_query "ALTER TABLE t_types MATERIALIZE STATISTICS a" t_types 2>&1 | grep -o -m1 "ILLEGAL_STATISTICS"
echo "rejects a time-travel setting"
local_query "ALTER TABLE t MATERIALIZE STATISTICS ALL SETTINGS iceberg_timestamp_ms = 9999999999999" t 2>&1 | grep -o -m1 "BAD_ARGUMENTS"
echo "rejects v1 metadata without schemas"
create t_legacy "${COLUMNS}" "SETTINGS iceberg_format_version = 1"
insert t_legacy 0 300
python3 -c "
import json, sys
path = sys.argv[1]
m = json.load(open(path))
schema_id = m.pop('current-schema-id')
m['schema'] = next(s for s in m.pop('schemas') if s['schema-id'] == schema_id)
json.dump(m, open(path, 'w'))
" "$(find "${WORK_DIR}/t_legacy/metadata/" -name '*.metadata.json' | sort -V | tail -n 1)"
local_query "ALTER TABLE t_legacy MATERIALIZE STATISTICS ALL" t_legacy 2>&1 | grep -o -m1 "NOT_IMPLEMENTED"

echo "ALL without supported columns or without rows: no-op"
create t_unsupported "a Array(Int32), t Tuple(x Int32)"
local_query "INSERT INTO t_unsupported SELECT [number], tuple(number) FROM numbers(10)" t_unsupported
materialize t_unsupported ALL
stats t_unsupported "a"
create t_empty "${COLUMNS}"
materialize t_empty ALL
stats t_empty "id"
