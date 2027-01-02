#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A Dynamic column from a Native block that stores Int64 both as a regular variant and in the shared variant.
# Functions over it must reject it instead of mixing the offsets of the two storages.

DATA_DIR=$CLICKHOUSE_TMP/dynamic_adaptor_$CLICKHOUSE_DATABASE
rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR"

# The UInt64 markers go into the shared variant of Dynamic(max_types=1), then their encoded type is changed to Int64.
function make_block()
{
    $CLICKHOUSE_LOCAL -q "
        SELECT CAST(v, 'Dynamic(max_types=1)') AS d
        FROM (SELECT arrayJoin([$1]::Array(Variant(Int64, UInt64))) AS v)
        FORMAT Native" > "$DATA_DIR/$2.bin"

    python3 - "$DATA_DIR/$2.bin" "${@:3}" <<'EOF'
import struct
import sys

path = sys.argv[1]
with open(path, 'rb') as f:
    data = f.read()

UINT64_TYPE, INT64_TYPE = b'\x04', b'\x0a'
for marker in sys.argv[2:]:
    value = struct.pack('<Q', int(marker))
    assert data.count(UINT64_TYPE + value) == 1
    data = data.replace(UINT64_TYPE + value, INT64_TYPE + value)

with open(path, 'wb') as f:
    f.write(data)
EOF
}

make_block "1000000000001::UInt64, 1::Int64, 2::Int64, 3::Int64, NULL, 1000000000002::UInt64" shared_first 1000000000001 1000000000002
make_block "1::Int64, 1000000000001::UInt64, 2::Int64, NULL, 3::Int64" regular_first 1000000000001

for name in shared_first regular_first
do
    echo "$name"
    $CLICKHOUSE_LOCAL --input-format Native --structure 'd Dynamic(max_types=1)' \
        -q "SELECT d, dynamicType(d), isDynamicElementInSharedData(d) FROM table" < "$DATA_DIR/$name.bin"
    output=$($CLICKHOUSE_LOCAL --input-format Native --structure 'd Dynamic(max_types=1)' \
        -q "SELECT d * 2 FROM table" < "$DATA_DIR/$name.bin" 2>&1)
    echo "$output" | grep -oE "Dynamic column stores type .+ cannot execute function [A-Za-z]+" | head -1
    echo "$output" | grep -oE "\(INCORRECT_DATA\)" | head -1

    # Merging an older part with a new type promotes the shared `Int64` values.
    # They must stay with their original rows when the merged part is read back.
    $CLICKHOUSE_LOCAL -q "
        CREATE TABLE t (id UInt64, d Dynamic(max_types=2)) ENGINE = MergeTree ORDER BY id;
        INSERT INTO t SELECT rowNumberInBlock(), d FROM file('$DATA_DIR/$name.bin', Native, 'd Dynamic(max_types=1)');
        INSERT INTO t VALUES (10, 'str');
        OPTIMIZE TABLE t FINAL;
        SELECT id, d FROM t ORDER BY id;"
done

rm -rf "$DATA_DIR"
