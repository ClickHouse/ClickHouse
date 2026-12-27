#!/usr/bin/env bash

# The sizes that a file tells about itself are checked with what the file has before they are used:
# - the size of a block of a compressed file is the memory that a query takes to read it;
# - the number of the rows of a column with the attribute `p#` or `g#` tells where the index after the rows begins:
#   a larger one makes the index be read as rows.
# The files of the columns with the attributes are made here byte by byte.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

# What the queries tell about the files, without the names of the files: one line for every query that fails.
function errors()
{
    $CLICKHOUSE_CLIENT --enable_kdb 1 --ignore-error -q "$1" 2>&1 | grep '^Code: ' | grep -o "$2"
}

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/z', SETTINGS compression_method = 'q') SELECT number AS id FROM numbers(1000);
"

python3 - "$DIR" <<'EOF'
import os
import shutil
import struct
import sys

root = sys.argv[1]

# The end of a compressed file: a description of 32 bytes with the size of a block in its last 8 bytes,
# the sizes of the compressed blocks of 8 bytes each, the number of the blocks.
# The file has one block, so it is one block of every size that is not less than its content.
for block_size in [1 << 30, 1 << 21, 1 << 11, 100000, 1 << 20, 1 << 14]:
    table = os.path.join(root, 'z_%d' % block_size)
    shutil.copytree(os.path.join(root, 'z'), table)
    path = os.path.join(table, 'id')
    with open(path, 'r+b') as f:
        size = os.path.getsize(path)
        f.seek(size - 8)
        blocks = struct.unpack('<q', f.read(8))[0]
        assert blocks == 1, blocks
        f.seek(size - 8 - 8 * blocks - 8)
        f.write(struct.pack('<q', block_size))

def write(path, data):
    path = os.path.join(root, path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'wb') as f:
        f.write(data)

def pack(fmt, items):
    return struct.pack('<%d%s' % (len(items), fmt), *items)

def symbols(names):
    return b'\xff\x01\x0b\x00' + struct.pack('<i', len(names)) + b''.join(n.encode() + b'\0' for n in names)

# A file of a column: the type, the attribute and the number of rows in 16 bytes, then the values.
# `count` is the number of rows that the header tells, if it is not the number of the values.
def column(type, fmt, items, attribute=0, count=None):
    return b'\xfe\x20' + bytes([type, attribute]) + b'\0\0\0\0' + struct.pack('<q', len(items) if count is None else count) + pack(fmt, items)

# A list inside of a file, as the indices of the attributes have them: a header of 8 bytes, the number of the items, the items.
def vector(type, fmt, items, attribute=0):
    return bytes([0, 0, type, attribute, 0, 0, 0, 0]) + struct.pack('<q', len(items)) + pack(fmt, items)

# What kdb+ writes after the values of a column with the attribute p#: the values of the groups as a list with the attribute u#,
# the hash table of that list, and a list of longs: the first row of every group and the number of the rows.
def parted_index(values, starts):
    return vector(7, 'q', values, attribute=2) + b'\x5a' * 96 + vector(7, 'q', starts)

# What kdb+ writes after the values of a column with the attribute g#: the same, and then the rows of every group,
# as many as the column has.
def grouped_index(values, starts, rows):
    return vector(7, 'q', values, attribute=2) + b'\xff' * 64 + vector(7, 'q', starts) + vector(7, 'q', rows)

keys = [5] * 50 + [3] * 50

# The header tells as many rows as the index does, more of them, and less of them. The other column has as many rows as the header tells.
for name, attribute, index in [('parted', 3, parted_index([5, 3], [0, 50, 100])), ('grouped', 4, grouped_index([5, 3], [0, 50, 100], range(100)))]:
    for suffix, count in [('', 100), ('_more', 104), ('_less', 96)]:
        table = 'db/%s%s/' % (name, suffix)
        write(table + '.d', symbols(['k', 'id']))
        write(table + 'k', column(7, 'q', keys, attribute, count) + index)
        write(table + 'id', column(7, 'q', range(count)))

# The file ends right after the rows that the header tells about: there is no place for an index.
for name, attribute in [('parted', 3), ('grouped', 4)]:
    table = 'db/%s_only/' % name
    write(table + '.d', symbols(['k', 'id']))
    write(table + 'k', column(7, 'q', keys, attribute))
    write(table + 'id', column(7, 'q', range(100)))
EOF

echo "--- The size of a block of a compressed file"
# A block of 1 GiB: the file still has one block of it. It is not read, and neither are the other sizes that kdb+ does not write.
errors "
    SELECT count(), sum(id) FROM kdb('$DIR/z_$((1 << 30))');
    SELECT count(), sum(id) FROM kdb('$DIR/z_$((1 << 21))');
    SELECT count(), sum(id) FROM kdb('$DIR/z_$((1 << 11))');
    SELECT count(), sum(id) FROM kdb('$DIR/z_100000');
" 'an incorrect size of a block: [0-9]*'
# The file as it was written, the largest size of a block that kdb+ writes, and a small one.
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT count(), sum(id) FROM kdb('$DIR/z');
    SELECT count(), sum(id) FROM kdb('$DIR/z_$((1 << 20))');
    SELECT count(), sum(id) FROM kdb('$DIR/z_$((1 << 14))');
"

for attribute in parted grouped
do
    echo "--- The number of the rows of a column with an index: $attribute"
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "
        SELECT count(), sum(k), sum(id) FROM kdb('$DIR/db', '$attribute');
        SELECT count(), sum(id) FROM kdb('$DIR/db', '$attribute') WHERE k = 3;
        SELECT count(), sum(k), sum(id) FROM kdb('$DIR/db', '$attribute') SETTINGS use_kdb_sort_order = 0;
    "
    # More rows in the header, less of them, no index: with and without the use of the attribute,
    # and for a column that the query does not ask for.
    errors "
        SELECT count(), sum(k) FROM kdb('$DIR/db', '${attribute}_more');
        SELECT count(), sum(k) FROM kdb('$DIR/db', '${attribute}_more') SETTINGS use_kdb_sort_order = 0;
        SELECT sum(id) FROM kdb('$DIR/db', '${attribute}_more');
        SELECT count(), sum(k) FROM kdb('$DIR/db', '${attribute}_less');
        SELECT count(), sum(k) FROM kdb('$DIR/db', '${attribute}_less') SETTINGS use_kdb_sort_order = 0;
        SELECT sum(id) FROM kdb('$DIR/db', '${attribute}_less');
        SELECT count(), sum(k) FROM kdb('$DIR/db', '${attribute}_only');
        SELECT count(), sum(k) FROM kdb('$DIR/db', '${attribute}_only') SETTINGS use_kdb_sort_order = 0;
        SELECT sum(id) FROM kdb('$DIR/db', '${attribute}_only');
    " 'tells about [0-9]* rows in its header, and it does not end as the index of the attribute .[pg]#.'
done

rm -rf "$DIR"
