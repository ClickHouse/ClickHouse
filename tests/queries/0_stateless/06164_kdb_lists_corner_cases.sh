#!/usr/bin/env bash

# The columns of lists of kdb+ tables where the files do not tell everything or tell something wrong:
# lists that are all empty, arrays that kdb+ has no place for, symbols inside of the lists, and objects that refer to the same objects.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A table without rows does not tell what its lists are made of';
    INSERT INTO FUNCTION kdb('$DIR/scalar') SELECT 1::Int64 AS id, [1]::Array(Int64) AS x WHERE 0;
    DESCRIBE kdb('$DIR/scalar') SETTINGS describe_compact_output = 1 FORMAT TSV;
    -- A value that is not a list does not tell that: it goes to a column of strings.
    INSERT INTO FUNCTION kdb('$DIR/scalar') SELECT 1::Int64 AS id, 5::Int64 AS x;
    DESCRIBE kdb('$DIR/scalar') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT * FROM kdb('$DIR/scalar');

    -- An array does.
    INSERT INTO FUNCTION kdb('$DIR/array') SELECT 1::Int64 AS id, [1]::Array(Int64) AS x WHERE 0;
    INSERT INTO FUNCTION kdb('$DIR/array') SELECT 1::Int64 AS id, [5, 6]::Array(Int64) AS x;
    DESCRIBE kdb('$DIR/array') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT * FROM kdb('$DIR/array');

    SELECT '--- A partition where all lists are empty does not tell that for the next partitions';
    CREATE TABLE parts (date Date32, x Array(Array(Int64)), s Array(String)) ENGINE = KDB('$DIR/db', 't') PARTITION BY date;
    INSERT INTO parts SELECT '2024-01-01', [], [];
    INSERT INTO parts SELECT '2024-01-02', [[1, 2], []], ['a', 'b'];
    SELECT * FROM parts ORDER BY date;
    DESCRIBE kdb('$DIR/db', 't') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT * FROM kdb('$DIR/db', 't') ORDER BY date;
    DROP TABLE parts;

    SELECT '--- An array of chars is a string in kdb+, so it is not written';
    INSERT INTO FUNCTION kdb('$DIR/chars') SELECT ['a', 'b']::Array(FixedString(1)) AS x; -- { serverError NOT_IMPLEMENTED }
    INSERT INTO FUNCTION kdb('$DIR/chars') SELECT [['a', 'b']]::Array(Array(FixedString(1))) AS x; -- { serverError NOT_IMPLEMENTED }

    SELECT '--- The deepest arrays';
    INSERT INTO FUNCTION kdb('$DIR/deep')
        SELECT [[[[[[[[[[[[[[[[[1, 2]]]]]]]]]]]]]]]]] AS x, [[[[[[[[[[[[[[[['s', 't']]]]]]]]]]]]]]]] AS s;
    SELECT * FROM kdb('$DIR/deep');
    SELECT countSubstrings(toTypeName(x), 'Array('), countSubstrings(toTypeName(s), 'Array(') FROM kdb('$DIR/deep');
    INSERT INTO FUNCTION kdb('$DIR/deeper') SELECT [[[[[[[[[[[[[[[[[[1, 2]]]]]]]]]]]]]]]]]] AS x; -- { serverError NOT_IMPLEMENTED }
    INSERT INTO FUNCTION kdb('$DIR/deeper') SELECT [[[[[[[[[[[[[[[[['s', 't']]]]]]]]]]]]]]]]] AS s; -- { serverError NOT_IMPLEMENTED }

    SELECT '--- An empty symbol of a list is a null if the column is declared so, and an empty string is not';
    INSERT INTO FUNCTION kdb('$DIR/symbols') SELECT ['a', '', 'b']::Array(LowCardinality(String)) AS symbols, ['a', '', 'b']::Array(String) AS strings;
    CREATE TABLE symbols (symbols Array(Nullable(String)), strings Array(Nullable(String))) ENGINE = KDB('$DIR/symbols');
    SELECT * FROM symbols;
    INSERT INTO symbols SELECT ['c', NULL], ['c', NULL];
    SELECT * FROM symbols ORDER BY symbols;
    SELECT * FROM kdb('$DIR/symbols') ORDER BY symbols;
    DROP TABLE symbols;
"

echo "--- Only the tables that were written are there"
ls -A "$DIR" | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $/\n/'

# A column whose only row is a list of a hundred references to the same list, which is a list of a hundred references
# to the same next list, and so on: sixteen levels in a file of a few kilobytes.
python3 - "$DIR/shared" <<'EOF'
import os
import struct
import sys

root = sys.argv[1]
LEVELS = 16
FANOUT = 100

def write(name, data):
    os.makedirs(root, exist_ok=True)
    with open(os.path.join(root, name), 'wb') as f:
        f.write(data)

# The first page of a file of the format of kdb+ 3.6: what the file is, in its last 16 bytes.
def page(flag, type, rows):
    res = bytearray(4096)
    res[0] = 0xfd
    res[1] = 0x20
    res[4080] = 0xfd
    res[4081] = flag
    res[4082] = type
    struct.pack_into('<q', res, 4088, rows)
    return bytes(res)

size = 16 + 8 * FANOUT
objects = b''
for level in range(LEVELS):
    # A reference is the offset of an object after the first page. The highest byte is 1 if the object is not a list.
    reference = (level + 1) * size
    if level + 1 == LEVELS:
        reference |= 1 << 56
    header = bytearray(16)
    header[0] = 0xfb
    header[2] = 77
    struct.pack_into('<q', header, 8, FANOUT)
    objects += bytes(header) + struct.pack('<Q', reference) * FANOUT
# An empty vector of longs.
objects += bytes([0x86, 0])

write('.d', b'\xff\x01\x0b\x00' + struct.pack('<i', 1) + b'x\0')
write('x', page(1, 77, 1) + struct.pack('<Q', 0))
write('x#', page(0, 4, 0) + objects)
EOF

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- Objects that refer to the same objects';
    DESCRIBE kdb('$DIR/shared'); -- { serverError INCORRECT_DATA }
    CREATE TABLE shared (x Array(Array(Int64))) ENGINE = KDB('$DIR/shared');
    SELECT * FROM shared; -- { serverError INCORRECT_DATA }
    DROP TABLE shared;
"

rm -rf "$DIR"
