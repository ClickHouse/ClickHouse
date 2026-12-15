#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option) and DataSketches
# A union commit replaces the parent's statistics entry and keeps its file: each case prints the snapshot, entry and file counts.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORK_DIR}"
mkdir -p "${WORK_DIR}"
trap 'rm -rf "${WORK_DIR}"' EXIT

local_query()
{
    ${CLICKHOUSE_LOCAL} --allow_insert_into_iceberg=1 --iceberg_write_table_statistics_ndv=1 --mutations_sync=2 \
        "${@:2}" -q "$1" -- --user_files_path="${WORK_DIR}"
}

latest_metadata()
{
    find "${WORK_DIR}/$1/metadata/" -name '*.metadata.json' | sort -V | tail -n 1
}

# $1: table, $2: statements run on it.
run()
{
    local_query "CREATE TABLE $1 ENGINE = IcebergLocal('${WORK_DIR}/$1/'); $2"
}

# $1: table.
stats()
{
    local_query "
        CREATE TABLE $1 ENGINE = IcebergLocal('${WORK_DIR}/$1/');
        WITH
            (SELECT map('id', uniqExact(id), 's', uniqExact(s), 'p', uniqExact(p)) FROM $1) AS exact,
            (SELECT json FROM file('$(latest_metadata "$1")', 'JSONAsString')) AS m,
            length(JSONExtractArrayRaw(m, 'snapshots')) AS snapshots,
            JSONExtractArrayRaw(m, 'statistics') AS all_entries,
            arrayFilter(e -> JSONExtractInt(e, 'snapshot-id') = JSONExtractInt(m, 'current-snapshot-id'), all_entries) AS entries,
            arrayMap(blob -> (['id', 's', 'p'][JSONExtractInt(blob, 'fields', 1)], toUInt64(JSONExtractString(blob, 'properties', 'ndv'))),
                JSONExtractArrayRaw(entries[1], 'blob-metadata')) AS ndvs
        SELECT 'snapshots: ' || toString(snapshots) || ', entries: ' || toString(length(all_entries))
            || ', files: $(find "${WORK_DIR}/$1/metadata/" -name '*.stats' | wc -l)'
            || ', current: ' || if(empty(entries), 'none', arrayStringConcat(arrayMap(x -> x.1 || ':' || toString(x.2) || '/' || toString(exact[x.1]), ndvs), ' '))"
}

# $1: table, $2: first value.
insert()
{
    echo "INSERT INTO $1 SELECT number + $2, toString((number + $2) % 50), (number + $2) % 2 FROM numbers(100);"
}

echo "each insert replaces the entry of its parent"
local_query "CREATE TABLE t_insert (id Int64, s String, p Int64) ENGINE = IcebergLocal('${WORK_DIR}/t_insert/'); $(insert t_insert 0)"
stats t_insert
run t_insert "$(insert t_insert 100)"
stats t_insert

echo "a delete, optimize ... manifest and drop partition replace it too"
local_query "CREATE TABLE t_commits (id Int64, s String, p Int64) ENGINE = IcebergLocal('${WORK_DIR}/t_commits/') PARTITION BY p;
    $(insert t_commits 0) $(insert t_commits 100)"
echo "delete"
run t_commits "ALTER TABLE t_commits DELETE WHERE id < 10;"
stats t_commits
echo "optimize ... manifest"
run t_commits "OPTIMIZE TABLE t_commits MANIFEST SETTINGS allow_experimental_iceberg_compaction = 1, iceberg_manifest_min_count_to_compact = 1;"
stats t_commits
echo "drop partition"
run t_commits "ALTER TABLE t_commits DROP PARTITION 1;"
stats t_commits
