#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg is not in fast test

# `OPTIMIZE TABLE ... MANIFEST` of a table that was upgraded to format version 2 and still has a format version 1 manifest
# whose schema has no `schema-id` and differs from every schema of metadata.json (a column was renamed afterwards).
# Such a schema has no id that could be written to a rewritten manifest, so the manifest is kept as is,
# and only the other manifests are consolidated. The data files of the kept manifest are still read with its schema.
# `data_iceberg/impala/iceberg_partitioned` is described in `05569_iceberg_optional_schema_id.sh`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$TMP_DIR"
mkdir -p "$TMP_DIR"
trap 'rm -rf "$TMP_DIR"' EXIT

T="$TMP_DIR/upgraded"
cp -r "$CUR_DIR/data_iceberg/impala/iceberg_partitioned" "$T"

# The metadata as a newer writer leaves it after an upgrade and a rename of `user`.
python3 -c "
import glob, json, sys
path = max(glob.glob(sys.argv[1] + '/metadata/*.metadata.json'))
metadata = json.load(open(path))
schema = metadata.pop('schema')
schema['schema-id'] = 0
schema['fields'][1]['name'] = 'user_name'
del metadata['partition-spec']
metadata.update({'format-version': 2, 'schemas': [schema], 'current-schema-id': 0, 'last-partition-id': 1001,
    'sort-orders': [{'order-id': 0, 'fields': []}], 'default-sort-order-id': 0, 'last-sequence-number': 0})
metadata['snapshots'][0]['summary'].update({'total-files-size': '23401', 'total-delete-files': '0',
    'total-position-deletes': '0', 'total-equality-deletes': '0'})
json.dump(metadata, open(path, 'w'))
" "$T"

# A format version 2 manifest list with the old manifest, as the newer writer rewrites it on its first commit.
MANIFEST_LIST=$(ls "$T"/metadata/snap-*.avro)
$CLICKHOUSE_LOCAL --query "
    SELECT * FROM values('manifest_path String, manifest_length Int64, partition_spec_id Int32, content Int32,
        sequence_number Int64, min_sequence_number Int64, added_snapshot_id Int64,
        added_files_count Int32, existing_files_count Int32, deleted_files_count Int32,
        added_rows_count Int64, existing_rows_count Int64, deleted_rows_count Int64',
        ('/test-warehouse/iceberg_test/iceberg_partitioned/metadata/af797bab-2f2c-44df-a77b-d91c7198fe53-m0.avro',
            5579, 0, 0, 0, 0, 8270633197658268308, 20, 0, 0, 20, 0, 0))
    FORMAT Avro" > "$MANIFEST_LIST"

# A copy in which `action`, the source column of a partition field, was dropped afterwards, and the table is unpartitioned.
D="$TMP_DIR/dropped"
cp -r "$T" "$D"
python3 -c "
import glob, json, sys
path = max(glob.glob(sys.argv[1] + '/metadata/*.metadata.json'))
metadata = json.load(open(path))
metadata['schemas'][0]['fields'] = [field for field in metadata['schemas'][0]['fields'] if field['name'] != 'action']
metadata['partition-specs'].append({'spec-id': 1, 'fields': []})
metadata['default-spec-id'] = 1
json.dump(metadata, open(path, 'w'))
" "$D"

# The count of manifests in the manifest list of the current snapshot.
count_manifests()
{
    python3 -c "
import glob, json, os, sys
metadata = json.load(open(max(glob.glob(sys.argv[1] + '/metadata/*.metadata.json'), key=lambda path: int(os.path.basename(path)[1:].split('.')[0]))))
snapshot = [s for s in metadata['snapshots'] if s['snapshot-id'] == metadata['current-snapshot-id']][0]
print(sys.argv[1] + '/metadata/' + os.path.basename(snapshot['manifest-list']))
" "$T" | xargs -I{} $CLICKHOUSE_LOCAL --query "SELECT count() FROM file('{}', Avro)"
}

# Two inserts add two manifests with the schema 0 of metadata.json, which can be consolidated.
# `allow_experimental_iceberg_compaction` is enabled only for the `OPTIMIZE` query: enabled for the session that creates the table,
# it would also allow a build with background compaction of Iceberg tables to rewrite the data files and the manifests by itself.
$CLICKHOUSE_LOCAL --session_timezone UTC --allow_insert_into_iceberg 1 --query "
    CREATE TABLE t ENGINE = IcebergLocal('$T');
    INSERT INTO t VALUES (101, 'Zoe', 'click', '2020-01-01 09:00:00');
    INSERT INTO t VALUES (102, 'Zoe', 'click', '2020-01-01 09:00:00');
    SELECT 'before', count(), sum(id), arraySort(groupUniqArray(user_name)) FROM t;
    OPTIMIZE TABLE t MANIFEST SETTINGS allow_experimental_iceberg_compaction = 1, iceberg_manifest_min_count_to_compact = 2, iceberg_insert_single_manifest_for_all_partitions = 1;
    SELECT 'after', count(), sum(id), arraySort(groupUniqArray(user_name)) FROM t;
" < /dev/null
echo "manifests: $(count_manifests)"
$CLICKHOUSE_LOCAL --session_timezone UTC --query "SELECT 'reopened', count(), sum(id), arraySort(groupUniqArray(user_name)) FROM icebergLocal('$T')" < /dev/null

# A DELETE of a row of the kept manifest writes its delete manifest with the `schema-id` of the current schema.
$CLICKHOUSE_LOCAL --session_timezone UTC --allow_insert_into_iceberg 1 --query "
    CREATE TABLE t ENGINE = IcebergLocal('$T');
    ALTER TABLE t DELETE WHERE id = 1 SETTINGS mutations_sync = 1;
    SELECT 'deleted', count(), sum(id) FROM t;
" < /dev/null
python3 -c "
import glob, sys
def read_long(f):
    shift = result = 0
    while True:
        byte = f.read(1)[0]
        result |= (byte & 0x7F) << shift
        shift += 7
        if byte < 0x80:
            return (result >> 1) ^ -(result & 1)
for path in glob.glob(sys.argv[1] + '/metadata/*.avro'):
    with open(path, 'rb') as f:
        assert f.read(4) == b'Obj\x01'
        header = {}
        while (count := read_long(f)) != 0:
            if count < 0:
                count = -count
                read_long(f)
            for _ in range(count):
                key = f.read(read_long(f)).decode()
                header[key] = f.read(read_long(f)).decode()
    if header.get('content') == 'deletes':
        print('delete manifest schema-id', header['schema-id'])
" "$T"

# A delete manifest of `$D` gets its current schema, which has no `action`, and a reader would not apply it to the data files
# of the kept manifest, so their DELETE and UPDATE are refused. A refused DELETE leaves no file behind, and other rows can be deleted.
for command in "DELETE WHERE id = 1" "UPDATE user_name = 'X' WHERE id = 2"; do
    $CLICKHOUSE_LOCAL --session_timezone UTC --allow_insert_into_iceberg 1 --query "
        CREATE TABLE t ENGINE = IcebergLocal('$D');
        ALTER TABLE t $command SETTINGS mutations_sync = 1;
    " < /dev/null 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'
done
$CLICKHOUSE_LOCAL --session_timezone UTC --allow_insert_into_iceberg 1 --query "
    CREATE TABLE t ENGINE = IcebergLocal('$D');
    INSERT INTO t VALUES (101, 'Zoe', '2020-01-01 09:00:00');
    ALTER TABLE t DELETE WHERE id IN (1, 101) SETTINGS mutations_sync = 1;
" < /dev/null 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'
echo "parquet files: $(find "$D/data" -name '*.parquet' | wc -l)"
$CLICKHOUSE_LOCAL --session_timezone UTC --allow_insert_into_iceberg 1 --query "
    CREATE TABLE t ENGINE = IcebergLocal('$D');
    ALTER TABLE t DELETE WHERE id = 101 SETTINGS mutations_sync = 1;
    SELECT 'dropped source', count(), sum(id) FROM t;
" < /dev/null
