#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="${CLICKHOUSE_USER_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$TMP_DIR"
mkdir -p "$TMP_DIR"
trap 'rm -rf "$TMP_DIR"' EXIT

local_query()
{
    $CLICKHOUSE_LOCAL --session_timezone UTC --optimize_trivial_count_query 1 --query "$1" < /dev/null
}

# `id` of `legacy_v1_orc` is renamed to `row_id` together with a snapshot. The ORC files have no field ids and the table has
# no name mapping, so `row_id` is read as NULL, while the statistics of the manifest, kept by field id, still describe `id`.
# They must not answer `min`, `max` and `count` over `row_id`.
echo '--- renamed column of files matched by unconfirmed names'
cp -r "$CUR_DIR/data_iceberg/legacy_v1_orc" "$TMP_DIR/renamed"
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
" "$TMP_DIR/renamed"
for optimize in 1 0; do
    local_query "SELECT min(row_id), max(row_id), count(row_id), count() FROM icebergLocal('$TMP_DIR/renamed') SETTINGS optimize_trivial_min_max_query = $optimize"
done

# The optimization trusts the writer to store tight bounds. Here the upper bound in the manifest is one above the actual
# maximum, 305419896 (0x12345678), which the Iceberg specification allows: `max` returns the bound when it is answered from
# the manifest, and the actual maximum when the data is read.
echo '--- loose upper bound'
$CLICKHOUSE_LOCAL --allow_insert_into_iceberg 1 --query "
    CREATE DATABASE d ENGINE = Memory;
    CREATE TABLE d.t (i Int32) ENGINE = IcebergLocal('$TMP_DIR/loose/', 'Parquet') SETTINGS allow_experimental_iceberg_compaction = 0;
    INSERT INTO d.t VALUES (305419896), (-1);
" < /dev/null
python3 -c "
import glob, sys

manifests = [path for path in glob.glob(sys.argv[1] + '/metadata/*.avro') if '/snap-' not in path]
assert len(manifests) == 1, manifests
data = open(manifests[0], 'rb').read()
assert data.count(b'\x78\x56\x34\x12') == 1
open(manifests[0], 'wb').write(data.replace(b'\x78\x56\x34\x12', b'\x79\x56\x34\x12'))
" "$TMP_DIR/loose"
for optimize in 1 0; do
    local_query "SELECT min(i), max(i) FROM icebergLocal('$TMP_DIR/loose/') SETTINGS optimize_trivial_min_max_query = $optimize"
done
# Temporary line to make the flaky check run this test.
