#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option) and DataSketches
# Commits on a parent whose statistics are malformed, stale, corrupted, larger than a union or unlisted.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./05620_iceberg_write_table_statistics_ndv.lib
. "$CUR_DIR"/05620_iceberg_write_table_statistics_ndv.lib

echo "a malformed statistics entry lets an insert and an update commit without statistics"
local_query "CREATE TABLE t_malformed (id Int64, s String) ENGINE = IcebergLocal('${WORK_DIR}/t_malformed/');
    INSERT INTO t_malformed SELECT number, toString(number % 10) FROM numbers(1000);"
python3 - "$(find "${WORK_DIR}/t_malformed/metadata/" -name '*.metadata.json' | sort -V | tail -n 1)" <<'PYEOF'
import json, sys
path = sys.argv[1]
metadata = json.load(open(path))
metadata['statistics'].insert(0, None)
json.dump(metadata, open(path, 'w'))
PYEOF
local_query "CREATE TABLE t_malformed ENGINE = IcebergLocal('${WORK_DIR}/t_malformed/');
    INSERT INTO t_malformed SELECT number + 1000, toString(number % 10) FROM numbers(1000);
    ALTER TABLE t_malformed UPDATE s = 'updated' WHERE id = 1;
    SELECT count(), countIf(s = 'updated') FROM t_malformed;"
stats t_malformed "id s"

echo "a parent blob kept from an earlier snapshot is not unioned"
local_query "CREATE TABLE t_stale (id Int64, s String) ENGINE = IcebergLocal('${WORK_DIR}/t_stale/');
    INSERT INTO t_stale SELECT number, toString(number % 10) FROM numbers(1000);"
# Give the blob of `s` (field 2) another snapshot id, as a file that keeps it from an earlier snapshot does.
python3 - "$(find "${WORK_DIR}/t_stale/metadata/" -name '*.stats')" <<'EOF'
import json, struct, sys
path = sys.argv[1]
data = open(path, 'rb').read()
start = len(data) - 12 - struct.unpack('<i', data[-12:-8])[0]
footer = json.loads(data[start:-12])
for blob in footer['blobs']:
    if blob['fields'] == [2]:
        blob['snapshot-id'] -= 1
payload = json.dumps(footer).encode()
open(path, 'wb').write(data[:start] + payload + struct.pack('<i', len(payload)) + data[-8:])
EOF
local_query "CREATE TABLE t_stale ENGINE = IcebergLocal('${WORK_DIR}/t_stale/');
    INSERT INTO t_stale SELECT number + 1000, toString(number % 10 + 10) FROM numbers(1000);"
stats t_stale "id s"

# $1: table, $2: `zero_theta`, `truncated` or `large`. Rewrites the sketch of `id` (field 1) in the statistics file of $1.
corrupt_id_sketch()
{
    python3 - "$(find "${WORK_DIR}/$1/metadata/" -name '*.stats')" "$2" <<'EOF'
import json, struct, sys
path, mode = sys.argv[1], sys.argv[2]
data = open(path, 'rb').read()
start = len(data) - 12 - struct.unpack('<i', data[-12:-8])[0]
footer = json.loads(data[start:-12])
out = b'PFA1'
for blob in footer['blobs']:
    sketch = data[blob['offset']:blob['offset'] + blob['length']]
    if blob['fields'] == [1]:
        if mode == 'zero_theta':
            # Three preamble longs instead of two: the third one, after the count, is theta.
            sketch = bytes([sketch[0] & 0xC0 | 3]) + sketch[1:16] + bytes(8) + sketch[16:]
        elif mode == 'truncated':
            sketch = sketch[:-1]
        else:
            # An exact sketch of 5000 hashes, more than the 4096 a union keeps.
            hashes = sorted(range(1 << 50, (1 << 50) + 5000 * 997, 997))
            sketch = sketch[:8] + struct.pack('<I', len(hashes)) + sketch[12:16] + b''.join(struct.pack('<Q', h) for h in hashes)
    blob['offset'], blob['length'] = len(out), len(sketch)
    out += sketch
payload = json.dumps(footer).encode()
open(path, 'wb').write(out + b'PFA1' + payload + struct.pack('<i', len(payload)) + data[-8:])
EOF
}

for corruption in zero_theta truncated; do
    echo "a delete on a ${corruption//_/ } parent sketch commits without statistics"
    local_query "CREATE TABLE t_${corruption} (id Int64, s String) ENGINE = IcebergLocal('${WORK_DIR}/t_${corruption}/');
        INSERT INTO t_${corruption} SELECT number, toString(number % 10) FROM numbers(1000);"
    corrupt_id_sketch "t_${corruption}" "${corruption}"
    local_query "CREATE TABLE t_${corruption} ENGINE = IcebergLocal('${WORK_DIR}/t_${corruption}/');
        ALTER TABLE t_${corruption} DELETE WHERE id < 10; SELECT count() FROM t_${corruption};"
    stats "t_${corruption}" "id s"
done

echo "a delete keeps a parent sketch larger than a union"
local_query "CREATE TABLE t_large (id Int64, s String) ENGINE = IcebergLocal('${WORK_DIR}/t_large/');
    INSERT INTO t_large SELECT number, toString(number % 10) FROM numbers(1000);"
corrupt_id_sketch t_large large
local_query "CREATE TABLE t_large ENGINE = IcebergLocal('${WORK_DIR}/t_large/'); ALTER TABLE t_large DELETE WHERE id < 10;"
stats t_large "id s"

echo "a parent blob that the statistics entry does not list is not unioned"
local_query "CREATE TABLE t_unlisted (id Int64, s String) ENGINE = IcebergLocal('${WORK_DIR}/t_unlisted/');
    INSERT INTO t_unlisted SELECT number, toString(number % 10) FROM numbers(1000);"
python3 - "$(find "${WORK_DIR}/t_unlisted/metadata/" -name '*.metadata.json' | sort -V | tail -n 1)" <<'PYEOF'
import json, sys
path = sys.argv[1]
metadata = json.load(open(path))
for entry in metadata['statistics']:
    entry['blob-metadata'] = [blob for blob in entry['blob-metadata'] if blob['fields'] != [2]]
json.dump(metadata, open(path, 'w'))
PYEOF
local_query "CREATE TABLE t_unlisted ENGINE = IcebergLocal('${WORK_DIR}/t_unlisted/');
    INSERT INTO t_unlisted SELECT number + 1000, toString(number % 10 + 10) FROM numbers(1000);"
stats t_unlisted "id s"
