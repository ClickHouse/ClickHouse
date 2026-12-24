#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs `IcebergLocal` (the USE_AVRO build option) and DataSketches.
# A commit unions the theta sketches of the parent snapshot into the statistics of its own snapshot
# (`iceberg_write_table_statistics_ndv`, docs/reference/settings/session-settings/iceberg.mdx). A parent
# snapshot of zero rows has no sketch to union. The Puffin spec gives an `apache-datasketches-theta-v1`
# blob exactly one field id and the compression codecs `lz4`, `zstd` or none, so a parent blob of another
# type, of two field ids or of a codec that cannot be read is not the sketch of one column: that column
# gets no sketch at all, rather than one that misses the rows of the parent.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORK_DIR}"
mkdir -p "${WORK_DIR}"
trap 'rm -rf "${WORK_DIR}"' EXIT

local_query()
{
    ${CLICKHOUSE_LOCAL} --allow_insert_into_iceberg=1 --iceberg_write_table_statistics_ndv=1 \
        --max_insert_threads=1 -q "$1" -- --user_files_path="${WORK_DIR}"
}

# $1: table, $2: its column names. Prints `column:ndv/exact` from the statistics of the current snapshot
# against `uniqExact`, and `column:none` for a column that the snapshot has no sketch of.
stats()
{
    local metadata exact names
    metadata=$(find "${WORK_DIR}/$1/metadata/" -name '*.metadata.json' | sort -V | tail -n 1)
    exact=$(for column in $2; do echo "'${column}', uniqExact(${column})"; done | paste -sd, -)
    names=$(for column in $2; do echo "'${column}'"; done | paste -sd, -)
    local_query "
        CREATE TABLE $1 ENGINE = IcebergLocal('${WORK_DIR}/$1/');
        WITH
            (SELECT map(${exact}) FROM $1) AS exact,
            (SELECT json FROM file('${metadata}', 'JSONAsString')) AS m,
            arrayFilter(e -> JSONExtractInt(e, 'snapshot-id') = JSONExtractInt(m, 'current-snapshot-id'), JSONExtractArrayRaw(m, 'statistics')) AS entries,
            JSONExtractArrayRaw(arrayFirst(s -> JSONExtractInt(s, 'schema-id') = JSONExtractInt(m, 'current-schema-id'), JSONExtractArrayRaw(m, 'schemas')), 'fields') AS fields,
            CAST(arrayMap(blob -> (
                JSONExtractString(arrayFirst(f -> JSONExtractInt(f, 'id') = JSONExtractInt(blob, 'fields', 1), fields), 'name'),
                JSONExtractString(blob, 'properties', 'ndv')), JSONExtractArrayRaw(entries[1], 'blob-metadata')), 'Map(String, String)') AS ndv
        SELECT arrayStringConcat(arrayMap(name -> name || ':' ||
            if(mapContains(ndv, name), ndv[name] || '/' || toString(exact[name]), 'none'), [${names}]), ' ')"
}

echo "an insert whose parent snapshot has no rows gets the sketch of its own rows only"
local_query "CREATE TABLE t_truncate (id Int64) ENGINE = IcebergLocal('${WORK_DIR}/t_truncate/');
    INSERT INTO t_truncate SELECT number FROM numbers(1000);
    TRUNCATE TABLE t_truncate;
    INSERT INTO t_truncate SELECT number + 1000 FROM numbers(500);"
stats t_truncate "id"

echo "a parent blob that is not a single-field theta sketch in a readable codec is not unioned"
local_query "CREATE TABLE t_blobs (id Int64, s String, u Int32, v Int64) ENGINE = IcebergLocal('${WORK_DIR}/t_blobs/');
    INSERT INTO t_blobs SELECT number, toString(number % 17), toInt32(number % 20), toInt64(number % 30) FROM numbers(1000);"
# Degrade the parent blob of every column but `id` in one of the three ways another writer's file can.
python3 - "$(find "${WORK_DIR}/t_blobs/metadata/" -name '*.stats')" <<'PYEOF'
import json, struct, sys
path = sys.argv[1]
data = open(path, 'rb').read()
start = len(data) - 12 - struct.unpack('<i', data[-12:-8])[0]
footer = json.loads(data[start:-12])
for blob in footer['blobs']:
    if blob['fields'] == [2]:
        blob['type'] = 'some-other-blob-v1'
    elif blob['fields'] == [3]:
        blob['fields'] = [3, 3]
    elif blob['fields'] == [4]:
        blob['compression-codec'] = 'snappy'
payload = json.dumps(footer).encode()
open(path, 'wb').write(data[:start] + payload + struct.pack('<i', len(payload)) + data[-8:])
PYEOF
local_query "CREATE TABLE t_blobs ENGINE = IcebergLocal('${WORK_DIR}/t_blobs/');
    INSERT INTO t_blobs SELECT number + 1000, toString(number % 17), toInt32(number % 20), toInt64(number % 30) FROM numbers(500);"
stats t_blobs "id s u v"
