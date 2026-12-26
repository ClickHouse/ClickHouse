#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg is not in fast test

# Iceberg tables whose `schema-id` fields are absent: they are optional for the legacy format version 1 `schema`, the schema
# in the Avro header of a format version 1 manifest, and every snapshot; `sort-orders` is optional in format version 1.
# `data_iceberg/impala/iceberg_partitioned` is Apache Impala's `testdata/data/iceberg_test/iceberg_partitioned` at e35eb8f3582,
# written by Spark 2.4 with Iceberg 0.9, which has all of these traits (Apache License 2.0).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
CLUSTER_DIR="${CLICKHOUSE_USER_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$TMP_DIR" "$CLUSTER_DIR"
mkdir -p "$TMP_DIR"
trap 'rm -rf "$TMP_DIR" "$CLUSTER_DIR"' EXIT

T="$CUR_DIR/data_iceberg/impala/iceberg_partitioned"
CORPUS="$CUR_DIR/data_lake_corpus/iceberg/py_v2_schema_evolution"

local_query()
{
    $CLICKHOUSE_LOCAL --session_timezone UTC --query "$1" < /dev/null
}

# Runs the query, then tells whether it skipped data files by the partition values or the statistics of their manifest entries.
local_query_and_skipped_files()
{
    local profile_events="$TMP_DIR/profile_events"
    $CLICKHOUSE_LOCAL --session_timezone UTC --print-profile-events --query "$1" < /dev/null 2> "$profile_events" \
        || cat "$profile_events" >&2
    if grep -q -E 'Iceberg(Partition|MinMaxIndex)PrunedFiles' "$profile_events"; then
        echo 'skips data files'
    else
        echo 'reads every data file'
    fi
}

# The legacy table as is, including partition pruning and time travel to its snapshot without `schema-id`.
echo '--- legacy'
local_query "DESCRIBE icebergLocal('$T')"
local_query "SELECT * FROM icebergLocal('$T') ORDER BY id"
local_query "SELECT count(), countIf(id > 10), countIf(action != 'click') FROM icebergLocal('$T')"
local_query_and_skipped_files "SELECT action, count() FROM icebergLocal('$T') WHERE event_time >= '2020-01-01 10:00:00' GROUP BY action ORDER BY action"
local_query "SELECT count() FROM icebergLocal('$T') SETTINGS iceberg_snapshot_id = 8270633197658268308"
local_query "SELECT count() FROM icebergLocal('$T') SETTINGS iceberg_timestamp_ms = 1598853488440"
local_query "
    CREATE TABLE t_legacy ENGINE = IcebergLocal('$T');
    SELECT groupUniqArray(schema_id) FROM system.iceberg_files WHERE database = currentDatabase() AND table = 't_legacy';
"

# The legacy `schema` with a non-empty sort order, as written by Iceberg 0.11.
echo '--- legacy, sorted'
cp -r "$T" "$TMP_DIR/sorted"
python3 -c "
import json, sys
path = sys.argv[1]
metadata = json.load(open(path))
metadata['sort-orders'] = [{'order-id': 1, 'fields': [{'transform': 'identity', 'source-id': 1, 'direction': 'asc', 'null-order': 'nulls-first'}]}]
metadata['default-sort-order-id'] = 1
json.dump(metadata, open(path, 'w'))
" "$TMP_DIR/sorted/metadata/v2.metadata.json"
local_query "SELECT count(), min(id), max(id) FROM icebergLocal('$TMP_DIR/sorted')"
# A read loads the Iceberg sort order into the table metadata that `system.tables` shows.
local_query "
    CREATE TABLE t_sorted ENGINE = IcebergLocal('$TMP_DIR/sorted');
    CREATE TABLE t_unsorted ENGINE = IcebergLocal('$T');
    SELECT count() FROM t_sorted FORMAT Null;
    SELECT count() FROM t_unsorted FORMAT Null;
    SELECT name, sorting_key FROM system.tables WHERE database = currentDatabase() AND name IN ('t_sorted', 't_unsorted') ORDER BY name;
"

# The legacy `schema` renamed `user`, or dropped it and added another `user`, while the manifest keeps the old schema without
# `schema-id`, which the files are read with, and which `system.iceberg_files` shows as schema 0. The cluster function workers
# do not read the manifests, and lazy materialization, which reads them, is disabled.
# `data_iceberg/legacy_v1_orc` is three data files of `iceberg_partitioned` rewritten as ORC, which is read by name.
echo '--- legacy, evolved'
for table in "$T" "$CUR_DIR/data_iceberg/legacy_v1_orc"; do
    for mode in renamed readded; do
        rm -rf "$TMP_DIR/evolved"
        cp -r "$table" "$TMP_DIR/evolved"
        python3 -c "
import glob, json, sys
path = max(glob.glob(sys.argv[1] + '/metadata/*.metadata.json'))
metadata = json.load(open(path))
fields = metadata['schema']['fields']
if sys.argv[2] == 'renamed':
    fields[1]['name'] = 'user_name'
else:
    metadata['schema']['fields'] = [field for field in fields if field['name'] != 'user'] + [{'id': 5, 'name': 'user', 'required': False, 'type': 'string'}]
    metadata['last-column-id'] = 5
json.dump(metadata, open(path, 'w'))
" "$TMP_DIR/evolved" "$mode"
        local_query "SELECT * FROM icebergLocal('$TMP_DIR/evolved') ORDER BY id LIMIT 3"
        local_query "
            CREATE TABLE t_evolved ENGINE = IcebergLocal('$TMP_DIR/evolved');
            SELECT groupUniqArray(schema_id) FROM system.iceberg_files WHERE database = currentDatabase() AND table = 't_evolved';
        "
        mkdir -p "$CLUSTER_DIR"
        cp -r "$TMP_DIR/evolved" "$CLUSTER_DIR/$(basename "$table")_$mode"
        $CLICKHOUSE_CLIENT --query "
            SELECT * FROM icebergLocalCluster('test_cluster_two_shards_localhost', '$CLUSTER_DIR/$(basename "$table")_$mode') ORDER BY id LIMIT 3
            SETTINGS query_plan_optimize_lazy_materialization = 0"
    done
done

# The manifest has no `schema`, `schema-id` and `partition-spec` in its Avro header, as in the Hive + Iceberg 0.11 tables of Impala.
# The legacy `schema` is the only schema in the metadata, but a writer that keeps only it replaces it when the schema changes,
# and the columns of a data file can be matched by name. So the files are read with the legacy `schema` only if the metadata
# tells that the names of its fields have not changed since the files were written, in one of two ways:
# - the metadata records no change after its first snapshot other than snapshots (a commit of a snapshot has the time of
#   the snapshot) and no dropped field: the schema is the one that the files of its snapshots were written with;
# - `schema.name-mapping.default` names every field, including the nested ones, as the schema does: a rename adds the new name
#   to the mapping or leaves it with the old one, so the names are the ones of the files of any snapshot.
# Otherwise the manifest is refused instead of reading a renamed column as NULL or as another column.
# A Parquet file without field ids is matched through the name mapping, so with a mapping that names fields differently from
# the schema only the data files of other formats are refused.
# The metadata cannot tell a rename that was committed together with a snapshot, so the legacy `schema` is used only for Parquet
# and ORC files, which are matched by field ids when they have them. The nested fields of an Avro file are matched by names even
# when it has field ids.
# The partition values and the statistics of a manifest are kept by field ids, so the data files that are read with the legacy
# `schema` are skipped by them only if a name mapping tells that the fields have the names of the schema in the files.

# Prints the result of the query, or the name of the error with the reason why the legacy `schema` is not used.
local_query_or_refusal()
{
    local_query "$1" 2>&1 | sed -E \
        -e 's/^Code: [0-9]+\..* (data files without field ids have to be read through the name mapping, which is not supported).*\(([A-Z_]+)\).*$/\2: \1/' \
        -e 's/^Code: [0-9]+\..* (so the schema of (its data files|that data file) is unknown).*\(([A-Z_]+)\).*$/\3: \1/' \
        -e 's/^Code: [0-9]+\..* (only Parquet and ORC files are matched with it by field ids).*\(([A-Z_]+)\).*$/\2: \1/'
}

# The Parquet files of `iceberg_partitioned` have field ids. The snapshot that added the manifest is in the metadata without
# `schema-id`, or is not there at all, or the first entry of the manifest is EXISTING from a snapshot that is not there.
# The last two are read only with a name mapping, as the Impala table that has such a manifest has one.
# `snapshot_missing_with_mapping_of_other_name` has a mapping that names `id` as `row_id`: the files are Parquet, so they are read.
# `avro_data_files` tells in the entries of the manifest that the data files are Avro: refused with and without a mapping.
for mode in snapshot_present snapshot_missing existing_entry snapshot_missing_with_mapping existing_entry_with_mapping \
    snapshot_missing_with_mapping_of_other_name avro_data_files avro_data_files_with_mapping; do
    echo "--- legacy, manifest without schema, $mode"
    rm -rf "$TMP_DIR/no_schema"
    cp -r "$T" "$TMP_DIR/no_schema"
    python3 -c "
import glob, json, sys, zlib

def read_long(data, pos):
    shift = result = 0
    while True:
        byte = data[pos]
        pos += 1
        result |= (byte & 0x7f) << shift
        shift += 7
        if not byte & 0x80:
            return (result >> 1) ^ -(result & 1), pos

def write_long(value):
    value = (value << 1) ^ (value >> 63)
    out = b''
    while value > 0x7f:
        out += bytes([(value & 0x7f) | 0x80])
        value >>= 7
    return out + bytes([value])

mode = sys.argv[2]
for path in glob.glob(sys.argv[1] + '/metadata/*-m0.avro'):
    data = open(path, 'rb').read()
    data = data.replace(b'\x0cschema', b'\x0cschemX', 1).replace(b'\x1cpartition-spec', b'\x1cpartition-speX', 1)
    if mode.startswith('existing_entry') or mode.startswith('avro_data_files'):
        # Skip the header map and the sync marker, then rewrite the first block: the status and snapshot_id of its first entry,
        # or the file_format of its entries.
        pos = 4
        while True:
            count, pos = read_long(data, pos)
            if count == 0:
                break
            for _ in range(abs(count) * 2):
                length, pos = read_long(data, pos)
                pos += length
        pos += 16
        count, size_pos = read_long(data, pos)
        size, block_pos = read_long(data, size_pos)
        block = zlib.decompress(data[block_pos:block_pos + size], -15)
        if mode.startswith('existing_entry'):
            _, entry_pos = read_long(block, 0)
            branch, entry_pos = read_long(block, entry_pos)
            _, entry_pos = read_long(block, entry_pos)
            block = write_long(0) + write_long(branch) + write_long(1234) + block[entry_pos:]
        else:
            assert write_long(7) + b'PARQUET' in block
            block = block.replace(write_long(7) + b'PARQUET', write_long(4) + b'AVRO')
        compressor = zlib.compressobj(-1, zlib.DEFLATED, -15)
        block = compressor.compress(block) + compressor.flush()
        data = data[:size_pos] + write_long(len(block)) + block + data[block_pos + size:]
    open(path, 'wb').write(data)
path = sys.argv[1] + '/metadata/v2.metadata.json'
metadata = json.load(open(path))
if mode.startswith('snapshot_missing'):
    metadata['current-snapshot-id'] = 1
    metadata['snapshots'][0]['snapshot-id'] = 1
    metadata['snapshot-log'][0]['snapshot-id'] = 1
if 'with_mapping' in mode:
    mapping = [{'field-id': field['id'], 'names': [field['name']]} for field in metadata['schema']['fields']]
    if mode.endswith('of_other_name'):
        mapping[0]['names'] = ['row_id']
    metadata['properties']['schema.name-mapping.default'] = json.dumps(mapping)
json.dump(metadata, open(path, 'w'))
" "$TMP_DIR/no_schema" "$mode"
    local_query_or_refusal "SELECT count(), countIf(id > 10), countIf(action != 'click') FROM icebergLocal('$TMP_DIR/no_schema')"
    if [[ "$mode" == snapshot_present || "$mode" == snapshot_missing_with_mapping* || "$mode" == existing_entry_with_mapping ]]; then
        local_query_and_skipped_files "SELECT action, count() FROM icebergLocal('$TMP_DIR/no_schema') WHERE event_time >= '2020-01-01 10:00:00' GROUP BY action ORDER BY action"
        local_query "
            CREATE TABLE t_no_schema ENGINE = IcebergLocal('$TMP_DIR/no_schema');
            SELECT groupUniqArray(schema_id) FROM system.iceberg_files WHERE database = currentDatabase() AND table = 't_no_schema';
        "
    fi
done

# The ORC files of `data_iceberg/legacy_v1_orc` have no field ids, so they are matched by name. A rename of `id` is a commit
# of its own: the next metadata version, later than the snapshot, with the previous version in `metadata-log`.
# `dropped_field` has a `last-column-id` above the field ids of the schema, and `nested` adds a struct with a list and a map.
for mode in no_mapping mapping_of_schema dropped_field_no_mapping renamed_no_mapping renamed_mapping_of_old_name \
    renamed_mapping_of_both_names nested_mapping_of_schema nested_mapping_of_other_name; do
    echo "--- legacy, manifest without schema, files without field ids, $mode"
    rm -rf "$TMP_DIR/no_ids"
    cp -r "$CUR_DIR/data_iceberg/legacy_v1_orc" "$TMP_DIR/no_ids"
    python3 -c "
import glob, json, sys

for path in glob.glob(sys.argv[1] + '/metadata/*-m0.avro'):
    data = open(path, 'rb').read()
    open(path, 'wb').write(data.replace(b'\x0cschema', b'\x0cschemX', 1).replace(b'\x1cpartition-spec', b'\x1cpartition-speX', 1))

mode = sys.argv[2]
path = sys.argv[1] + '/metadata/v1.metadata.json'
metadata = json.load(open(path))
fields = metadata['schema']['fields']
mapping = [{'field-id': field['id'], 'names': [field['name']]} for field in fields]
if mode.startswith('renamed'):
    fields[0]['name'] = 'row_id'
    metadata['metadata-log'] = [{'timestamp-ms': metadata['last-updated-ms'], 'metadata-file': metadata['location'] + '/metadata/v1.metadata.json'}]
    metadata['last-updated-ms'] += 1000
    path = sys.argv[1] + '/metadata/v2.metadata.json'
    open(sys.argv[1] + '/metadata/version-hint.text', 'w').write('2')
    if mode == 'renamed_mapping_of_both_names':
        mapping[0]['names'].append('row_id')
if mode.startswith('dropped_field'):
    metadata['last-column-id'] = 5
if mode.startswith('nested'):
    fields.append({'id': 5, 'name': 'extra', 'required': False, 'type': {'type': 'struct', 'fields': [
        {'id': 6, 'name': 'tags', 'required': False, 'type': {'type': 'list', 'element-id': 8, 'element': 'string', 'element-required': False}},
        {'id': 7, 'name': 'counters', 'required': False, 'type': {'type': 'map', 'key-id': 9, 'key': 'string', 'value-id': 10, 'value': 'long', 'value-required': False}}]}})
    metadata['last-column-id'] = 10
    mapping.append({'field-id': 5, 'names': ['extra'], 'fields': [
        {'field-id': 6, 'names': ['tags'], 'fields': [{'field-id': 8, 'names': ['element']}]},
        {'field-id': 7, 'names': ['counters' if mode == 'nested_mapping_of_schema' else 'counts'], 'fields': [
            {'field-id': 9, 'names': ['key']}, {'field-id': 10, 'names': ['value']}]}]})
if 'no_mapping' not in mode:
    metadata['properties']['schema.name-mapping.default'] = json.dumps(mapping)
json.dump(metadata, open(path, 'w'))
" "$TMP_DIR/no_ids" "$mode"
    local_query_or_refusal "SELECT * FROM icebergLocal('$TMP_DIR/no_ids') ORDER BY event_time, user LIMIT 3"
done

# A rename of `id` committed together with a snapshot, as a transaction of an Iceberg writer does: the next metadata version
# has the time of its new snapshot, so the metadata records nothing but snapshots, and the files of the earlier snapshot are
# read with the renamed `schema`. They are matched with it the way the Iceberg reference reader matches every data file, as it
# does not use the schema of a manifest: by field ids when the file has them, as the Parquet files of `iceberg_partitioned`
# do, and by the names of the table's schema otherwise. So the renamed column of the ORC files of `legacy_v1_orc` is NULL,
# which is also what the Iceberg specification tells for a field id that a data file does not have when the table has no
# name mapping. The statistics and the partition values of the manifest are kept by field ids, so they still describe the
# old column: the files are not skipped by them, and a filter on the renamed column gives the same with and without pruning.
for table in "$T" "$CUR_DIR/data_iceberg/legacy_v1_orc"; do
    echo "--- legacy, manifest without schema, renamed with a snapshot, $(basename "$table")"
    rm -rf "$TMP_DIR/renamed_with_snapshot"
    cp -r "$table" "$TMP_DIR/renamed_with_snapshot"
    python3 -c "
import copy, glob, json, os, sys

for path in glob.glob(sys.argv[1] + '/metadata/*-m0.avro'):
    data = open(path, 'rb').read()
    open(path, 'wb').write(data.replace(b'\x0cschema', b'\x0cschemX', 1).replace(b'\x1cpartition-spec', b'\x1cpartition-speX', 1))

path = max(glob.glob(sys.argv[1] + '/metadata/*.metadata.json'))
version = int(os.path.basename(path)[1:].split('.')[0])
metadata = json.load(open(path))
metadata['schema']['fields'][0]['name'] = 'row_id'
snapshot = copy.deepcopy(metadata['snapshots'][-1])
snapshot['parent-snapshot-id'] = snapshot['snapshot-id']
snapshot['snapshot-id'] += 1
snapshot['timestamp-ms'] += 1000
metadata['snapshots'].append(snapshot)
metadata['snapshot-log'].append({'timestamp-ms': snapshot['timestamp-ms'], 'snapshot-id': snapshot['snapshot-id']})
metadata['current-snapshot-id'] = snapshot['snapshot-id']
metadata.setdefault('metadata-log', []).append(
    {'timestamp-ms': metadata['last-updated-ms'], 'metadata-file': metadata['location'] + '/metadata/' + os.path.basename(path)})
metadata['last-updated-ms'] = snapshot['timestamp-ms']
json.dump(metadata, open(sys.argv[1] + '/metadata/v%d.metadata.json' % (version + 1), 'w'))
open(sys.argv[1] + '/metadata/version-hint.text', 'w').write(str(version + 1))
" "$TMP_DIR/renamed_with_snapshot"
    local_query_or_refusal "SELECT row_id, user, action FROM icebergLocal('$TMP_DIR/renamed_with_snapshot') ORDER BY row_id, user LIMIT 3"
    queries=''
    for pruning in 1 0; do
        for filter in "row_id IS NULL" "row_id IS NULL AND length(action) = 5" "row_id >= 2"; do
            queries+="
                SELECT '$filter, pruning $pruning:', count() FROM icebergLocal('$TMP_DIR/renamed_with_snapshot')
                WHERE $filter SETTINGS use_iceberg_partition_pruning = $pruning;"
        done
    done
    local_query_or_refusal "$queries"
done

# Format version 2 snapshots whose `schema-id` is absent or null: the data files keep the schema of their manifest, and time travel
# to the first snapshot returns the current schema.
for mode in absent null; do
    echo "--- snapshots, $mode"
    cp -r "$CORPUS" "$TMP_DIR/$mode"
    python3 -c "
import glob, json, sys
path = max(glob.glob(sys.argv[1] + '/metadata/*.metadata.json'))
metadata = json.load(open(path))
for snapshot in metadata['snapshots']:
    if sys.argv[2] == 'absent':
        del snapshot['schema-id']
    else:
        snapshot['schema-id'] = None
json.dump(metadata, open(path, 'w'))
" "$TMP_DIR/$mode" "$mode"
    local_query "SELECT if((SELECT count(), sum(cityHash64(*)) FROM icebergLocal('$TMP_DIR/$mode')) = (SELECT count(), sum(cityHash64(*)) FROM icebergLocal('$CORPUS')), 'ok', 'MISMATCH')"
    local_query "SELECT * FROM icebergLocal('$TMP_DIR/$mode') ORDER BY ALL"
    local_query "DESCRIBE icebergLocal('$TMP_DIR/$mode') SETTINGS iceberg_snapshot_id = 704564496950448094"
    local_query "SELECT * FROM icebergLocal('$TMP_DIR/$mode') ORDER BY ALL SETTINGS iceberg_snapshot_id = 704564496950448094"
    local_query "
        CREATE TABLE t_mode ENGINE = IcebergLocal('$TMP_DIR/$mode');
        CREATE TABLE t_orig ENGINE = IcebergLocal('$CORPUS');
        SELECT groupArray(schema_id) FROM (SELECT schema_id FROM system.iceberg_files WHERE database = currentDatabase() AND table = 't_mode' ORDER BY ALL);
        SELECT if((SELECT groupArray(schema_id) FROM (SELECT schema_id FROM system.iceberg_files WHERE database = currentDatabase() AND table = 't_mode' ORDER BY ALL))
            = (SELECT groupArray(schema_id) FROM (SELECT schema_id FROM system.iceberg_files WHERE database = currentDatabase() AND table = 't_orig' ORDER BY ALL)), 'ok', 'MISMATCH');
    "
done

# `system.iceberg_metadata_log_entries` over snapshots with a null `schema-id`.
echo '--- metadata log entries, null'
local_query "
    CREATE TABLE t_null ENGINE = IcebergLocal('$TMP_DIR/null');
    SELECT count() > 0, countIf(latest_snapshot_id IS NOT NULL AND latest_schema_id IS NOT NULL)
    FROM system.iceberg_metadata_log_entries WHERE table = 't_null';
"
