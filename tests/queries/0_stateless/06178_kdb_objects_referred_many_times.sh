#!/usr/bin/env bash

# The rows of a column of lists in the format of kdb+ 3.6 refer to the objects of the file with `#` appended to the name,
# and so do the items of a list. Nothing in the format prevents from referring to an object many times.
# Such a column is read as what its rows refer to, the lists are looked through once to find what the column is made of,
# and the setting `max_repeated_objects_size` limits how much larger than the file the rows can be.
# The files are made byte by byte.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

python3 - "$DIR" <<'EOF'
import os
import struct
import sys

root = sys.argv[1]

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

# The objects of the rows. A reference is the offset of an object after the first page,
# and its highest byte is 1 if the object is not a list of references.
class Objects:
    def __init__(self):
        self.data = b''

    def longs(self, *values):
        offset = len(self.data)
        self.data += bytes([0x86, len(values)]) + struct.pack('<%dq' % len(values), *values)
        return offset | (1 << 56)

    def chars(self, value):
        offset = len(self.data)
        self.data += bytes([0x89, len(value)]) + value
        return offset | (1 << 56)

    def next_list(self):
        return len(self.data)

    def list(self, references):
        offset = len(self.data)
        header = bytearray(16)
        header[0] = 0xfb
        header[2] = 77
        struct.pack_into('<q', header, 8, len(references))
        self.data += bytes(header) + struct.pack('<%dQ' % len(references), *references)
        return offset

def table(name, rows, objects):
    path = os.path.join(root, name)
    os.makedirs(path)
    def write(file, data):
        with open(os.path.join(path, file), 'wb') as f:
            f.write(data)
    write('.d', b'\xff\x01\x0b\x00' + struct.pack('<i', 1) + b'x\0')
    write('x', page(1, 77, len(rows)) + struct.pack('<%dQ' % len(rows), *rows))
    write('x#', page(0, 4, 0) + objects.data)

# All rows are one empty vector.
objects = Objects()
empty = objects.longs()
table('empty', [empty] * 3000, objects)

# All rows but the last one are one vector.
objects = Objects()
vector = objects.longs(1, 2, 3)
table('vector', [vector] * 3000 + [objects.longs(4, 5)], objects)

objects = Objects()
string = objects.chars(b'abc')
table('string', [string] * 2000 + [objects.chars(b'x'), string], objects)

# A list whose items are one empty vector and, at the end, a vector. Both rows are this list.
objects = Objects()
empty = objects.longs()
items = objects.list([empty] * 3000 + [objects.longs(7, 8)])
table('items', [items, items], objects)

# All rows are one list of two vectors.
objects = Objects()
pair = objects.list([objects.longs(1, 2), objects.longs(3)])
table('lists', [pair] * 500, objects)

# A list of a hundred references to one list of a hundred references to one vector.
objects = Objects()
line = objects.list([objects.longs(1)] * 100)
table('square', [objects.list([line] * 100)], objects)

# A column whose only row is a list of a hundred references to the same list, which is a list of a hundred references
# to the same next list, and so on: sixteen levels in a file of a few kilobytes, and ten to the power of 32 vectors in the row.
objects = Objects()
item = objects.longs()
for level in range(16):
    item = objects.list([item] * 100)
table('power', [item], objects)

# The same, and the last item of the list of the row leads to a vector with a value.
objects = Objects()
item = objects.longs()
for level in range(15):
    item = objects.list([item] * 100)
value = objects.longs(7)
for level in range(15):
    value = objects.list([value])
table('power_with_value', [objects.list([item] * 100 + [value])], objects)

# A list that refers to itself.
objects = Objects()
itself = objects.next_list()
table('itself', [objects.list([itself, itself])], objects)
EOF

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- Rows that are one empty vector';
    DESCRIBE kdb('$DIR/empty');
    SELECT count(), countIf(empty(x)) FROM kdb('$DIR/empty');

    SELECT '--- Rows that are one vector';
    DESCRIBE kdb('$DIR/vector');
    SELECT x, count() FROM kdb('$DIR/vector') GROUP BY x ORDER BY x;
    -- The rows are 72 kilobytes, and the file is 4: it depends on how many rows are read at once.
    SELECT count() FROM kdb('$DIR/vector', SETTINGS max_repeated_objects_size = 20000) WHERE NOT ignore(x) SETTINGS max_block_size = 65536; -- { serverError TOO_LARGE_ARRAY_SIZE }
    SELECT count() FROM kdb('$DIR/vector', SETTINGS max_repeated_objects_size = 20000) WHERE NOT ignore(x) SETTINGS max_block_size = 500;
    INSERT INTO FUNCTION kdb('$DIR/vector') SELECT [10, 20] AS x;
    SELECT x, count() FROM kdb('$DIR/vector') GROUP BY x ORDER BY x;

    SELECT '--- Rows that are one string';
    DESCRIBE kdb('$DIR/string');
    SELECT x, count() FROM kdb('$DIR/string') GROUP BY x ORDER BY x;

    SELECT '--- Items of a list that are one empty vector';
    DESCRIBE kdb('$DIR/items');
    SELECT count(), groupUniqArray(length(x)), groupUniqArray(arrayCount(item -> empty(item), x)), groupUniqArray(x[-1]) FROM kdb('$DIR/items');

    SELECT '--- Rows that are one list';
    DESCRIBE kdb('$DIR/lists');
    SELECT x, count() FROM kdb('$DIR/lists') GROUP BY x ORDER BY x;

    SELECT '--- Items of a list that are one list';
    DESCRIBE kdb('$DIR/square');
    SELECT length(x), arrayDistinct(arrayMap(item -> length(item), x)), length(arrayFlatten(x)), arrayDistinct(arrayFlatten(x)) FROM kdb('$DIR/square');
    -- The row is 160 kilobytes, and the file is 6.
    CREATE TABLE square ENGINE = KDB('$DIR/square') SETTINGS max_repeated_objects_size = 100000;
    SELECT length(x) FROM square; -- { serverError TOO_LARGE_ARRAY_SIZE }
    DROP TABLE square;
    CREATE TABLE square ENGINE = KDB('$DIR/square') SETTINGS max_repeated_objects_size = 200000;
    SELECT length(x) FROM square;
    DROP TABLE square;

    SELECT '--- A row that is larger than the memory';
    -- What the lists are made of is found without looking through a list twice.
    DESCRIBE kdb('$DIR/power');
    DESCRIBE kdb('$DIR/power_with_value');
    SELECT sum(length(x)) FROM kdb('$DIR/power', SETTINGS max_repeated_objects_size = 1048576); -- { serverError TOO_LARGE_ARRAY_SIZE }
    SELECT sum(length(x)) FROM kdb('$DIR/power_with_value', SETTINGS max_repeated_objects_size = 1048576); -- { serverError TOO_LARGE_ARRAY_SIZE }
    -- Without the limit, the row is as large as the lists tell, and its memory is counted.
    SELECT sum(length(x)) FROM kdb('$DIR/power', SETTINGS max_repeated_objects_size = 0) SETTINGS max_memory_usage = '50M'; -- { serverError MEMORY_LIMIT_EXCEEDED }

    SELECT '--- A list that refers to itself';
    DESCRIBE kdb('$DIR/itself'); -- { serverError NOT_IMPLEMENTED }
"

rm -rf "$DIR"
