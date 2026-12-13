#!/usr/bin/env bash

# What the lists of a column of a kdb+ table are made of is told by the first list that is not empty, wherever it is:
# after any number of rows with empty lists, and after any number of empty lists inside of a row.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- Rows with empty lists before the first list with values';
    INSERT INTO FUNCTION kdb('$DIR/rows')
        SELECT
            number AS id,
            if(number < 3000, [], [number]) AS numbers,
            if(number < 3000, [], [[number, number + 1], []]) AS lists,
            if(number < 3000, [], [toString(number)]) AS strings
        FROM numbers(3001);
    DESCRIBE kdb('$DIR/rows') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT count(), countIf(empty(numbers)), countIf(empty(lists)), countIf(empty(strings)) FROM kdb('$DIR/rows');
    SELECT * FROM kdb('$DIR/rows') WHERE id >= 2999 ORDER BY id;
    -- The rows are appended to the lists of the kind that is found.
    INSERT INTO FUNCTION kdb('$DIR/rows') SELECT 3001, [1], [[2]], ['3'];
    SELECT * FROM kdb('$DIR/rows') WHERE id >= 3000 ORDER BY id;

    SELECT '--- Empty lists inside of a row before the first list with values';
    INSERT INTO FUNCTION kdb('$DIR/items')
        SELECT
            arrayConcat(arrayWithConstant(300, []::Array(Array(Int64))), [[[7, 8]]]) AS lists,
            arrayConcat(arrayWithConstant(300, []::Array(String)), [['a', 'b']]) AS strings;
    DESCRIBE kdb('$DIR/items') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT length(lists), lists[301], length(strings), strings[301] FROM kdb('$DIR/items');
"

# The files of kdb+ have what ClickHouse does not write: columns that are one serialized list, where an empty list has no type
# or has a type of its own. Here the rows are 1500 empty lists and one list with values.
python3 - "$DIR" <<'EOF'
import os
import struct
import sys

root = sys.argv[1]
ROWS = 1500

def write(path, data):
    path = os.path.join(root, path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'wb') as f:
        f.write(data)

# The objects as kdb+ serializes them: the type, the attribute, the number of items, the items.
def vector(type, fmt, items):
    return bytes([type, 0]) + struct.pack('<i', len(items)) + b''.join(struct.pack('<' + fmt, x) for x in items)

def symbols(names):
    return b'\x0b\x00' + struct.pack('<i', len(names)) + b''.join(n.encode() + b'\0' for n in names)

def general(items):
    return b'\x00\x00' + struct.pack('<i', len(items)) + b''.join(items)

def serialized(obj):
    return b'\xff\x01' + obj

longs = vector(7, 'q', [1, 2])
floats = vector(9, 'd', [0.5, 1.5])

write('serialized/.d', serialized(symbols(['untyped', 'typed', 'nested'])))
# Empty lists without a type, then a list of longs.
write('serialized/untyped', serialized(general([general([])] * ROWS + [longs])))
# Empty lists of longs, then a list of floats: it is a column of lists of floats.
write('serialized/typed', serialized(general([vector(7, 'q', [])] * ROWS + [floats])))
# A row with empty lists before its list of longs, after the rows that are empty.
write('serialized/nested', serialized(general([general([])] * ROWS + [general([general([])] * 300 + [longs])])))

# The same columns as a table in one file.
write('flat', serialized(b'\x62\x00\x63' + symbols(['untyped', 'typed']) + general([
    general([general([])] * ROWS + [longs]),
    general([vector(7, 'q', [])] * ROWS + [floats])])))
EOF

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- Serialized columns';
    DESCRIBE kdb('$DIR/serialized') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT count(), countIf(empty(untyped)), countIf(empty(typed)), countIf(empty(nested)) FROM kdb('$DIR/serialized');
    SELECT untyped, typed, length(nested), nested[301] FROM kdb('$DIR/serialized') WHERE notEmpty(untyped);

    SELECT '--- A table in one file';
    DESCRIBE kdb('$DIR/flat') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT count(), countIf(empty(untyped)), countIf(empty(typed)) FROM kdb('$DIR/flat');
    SELECT untyped, typed FROM kdb('$DIR/flat') WHERE notEmpty(untyped);
"

rm -rf "$DIR"
