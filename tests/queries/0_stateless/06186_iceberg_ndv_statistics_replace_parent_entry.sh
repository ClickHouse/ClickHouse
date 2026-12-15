#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option) and DataSketches
# A union commit replaces the parent's entry if its file is ClickHouse's with sketches only, and deletes the file unless referenced.
# Each case prints the counts of snapshots, statistics entries and files: a commit raises the first, a kept parent entry or file the others.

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

echo "each insert replaces the entry and the file of its parent"
local_query "CREATE TABLE t_insert (id Int64, s String, p Int64) ENGINE = IcebergLocal('${WORK_DIR}/t_insert/'); $(insert t_insert 0)"
stats t_insert
run t_insert "$(insert t_insert 100)"
stats t_insert

echo "a delete, optimize ... manifest and drop partition replace them too"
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

# $1: table, $2: Python code run on the footer `footer` of its statistics file.
edit_statistics_footer()
{
    python3 - "$(find "${WORK_DIR}/$1/metadata/" -name '*.stats')" "$2" <<'EOF'
import json, struct, sys
path = sys.argv[1]
data = open(path, 'rb').read()
start = len(data) - 12 - struct.unpack('<i', data[-12:-8])[0]
footer = json.loads(data[start:-12])
exec(sys.argv[2])
payload = json.dumps(footer).encode()
open(path, 'wb').write(data[:start] + payload + struct.pack('<i', len(payload)) + data[-8:])
EOF
}

# $1: table, then the command that edits its statistics file or metadata between two inserts.
keeps_parent_file()
{
    local_query "CREATE TABLE $1 (id Int64, s String, p Int64) ENGINE = IcebergLocal('${WORK_DIR}/$1/'); $(insert "$1" 0)"
    "${@:2}"
    run "$1" "$(insert "$1" 100)"
    stats "$1"
}

echo "the entry and the file of another engine are kept"
keeps_parent_file t_other_engine edit_statistics_footer t_other_engine "footer['properties']['created-by'] = 'Trino 470'"

echo "the entry and a file that also holds a deletion vector are kept"
keeps_parent_file t_deletion_vector edit_statistics_footer t_deletion_vector "footer['blobs'].append({'type': 'deletion-vector-v1',
    'fields': [2147483645], 'snapshot-id': -1, 'sequence-number': 0, 'offset': 4, 'length': 1,
    'properties': {'referenced-data-file': 'data.parquet', 'cardinality': '1'}})"

# $1: table. Adds an entry of another snapshot for the file of the current one, spelled otherwise, as another engine registers it.
reference_statistics_file()
{
    python3 - "$(latest_metadata "$1")" <<'EOF'
import json, sys
path = sys.argv[1]
metadata = json.load(open(path))
entry = metadata['statistics'][0]
metadata['statistics'].append({'snapshot-id': 1, 'statistics-path': entry['statistics-path'].replace('/metadata/', '/metadata/./'),
    'file-size-in-bytes': entry['file-size-in-bytes'], 'file-footer-size-in-bytes': entry['file-footer-size-in-bytes'], 'blob-metadata': []})
json.dump(metadata, open(path, 'w'))
EOF
}

echo "a file that another entry references in another spelling is kept"
keeps_parent_file t_referenced reference_statistics_file t_referenced
