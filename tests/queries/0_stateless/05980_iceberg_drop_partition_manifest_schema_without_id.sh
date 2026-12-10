#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg is not in fast test

# `ALTER TABLE ... DROP PARTITION` rewrites a manifest that also lists files of other partitions without the dropped files.
# A format version 1 manifest whose schema has no `schema-id` and differs from every schema of metadata.json cannot be
# rewritten (see `05899_iceberg_manifest_compaction_manifest_schema_without_id.sh`). Then the partition cannot be dropped:
# without the manifest the new snapshot would lose the files of the other partitions too, and with it the dropped files
# would stay. The query fails, and the table is left as it was.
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

METADATA_FILES_BEFORE=$(find "$T/metadata" -type f | wc -l)

# The only manifest lists the files of three partitions of `(hour(event_time), action)`; 438296 is 2020-01-01 08:00.
$CLICKHOUSE_LOCAL --session_timezone UTC --allow_insert_into_iceberg 1 --query "
    CREATE TABLE t ENGINE = IcebergLocal('$T');
    SELECT toRelativeHourNum(event_time), action, count(), sum(id) FROM t GROUP BY ALL ORDER BY ALL;
    ALTER TABLE t DROP PARTITION (438296, 'view'); -- { serverError NOT_IMPLEMENTED }
    SELECT 'after', count(), sum(id) FROM t;
" < /dev/null

$CLICKHOUSE_LOCAL --session_timezone UTC --query "SELECT 'reopened', count(), sum(id) FROM icebergLocal('$T')" < /dev/null
echo "new metadata files: $(($(find "$T/metadata" -type f | wc -l) - METADATA_FILES_BEFORE))"
