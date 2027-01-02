#!/usr/bin/env bash

# The rows of a column of lists in the format of kdb+ 3.6 refer to the objects of the file with `#` appended to the name,
# and a list of lists refers to its items the same way. What the column is made of is found by looking through the lists
# until an item tells it. The number of the items of a list is what the file tells, a list can refer to itself,
# and every level of the lists keeps what it has read, so the items are read by portions, not all at once:
# - a list whose items are empty vectors for more than a portion tells what it is made of by a later item;
# - a list of 2 GiB of holes, where every item is the list itself, is found to be nested too deep
#   under a limit of memory of 1 GB, which the items of one level would not fit in.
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

# The header of a list of references. A reference is the offset of an object after the first page,
# and its highest byte is 1 if the object is not a list of references.
def list_header(count):
    header = bytearray(16)
    header[0] = 0xfb
    header[2] = 77
    struct.pack_into('<q', header, 8, count)
    return bytes(header)

def longs(*values):
    return bytes([0x86, len(values)]) + struct.pack('<%dq' % len(values), *values)

def table(name, rows):
    path = os.path.join(root, name)
    os.makedirs(path)
    with open(os.path.join(path, '.d'), 'wb') as f:
        f.write(b'\xff\x01\x0b\x00' + struct.pack('<i', 1) + b'x\0')
    with open(os.path.join(path, 'x'), 'wb') as f:
        f.write(page(1, 77, len(rows)) + struct.pack('<%dQ' % len(rows), *rows))
    return os.path.join(path, 'x#')

# Two rows are one list: 10000 references to an empty vector, and then a vector of two numbers.
# The objects: the empty vector, the vector, the list.
empty = longs()
vector = longs(7, 8)
references = [1 << 56] * 10000 + [len(empty) | (1 << 56)]
with open(table('items', [len(empty) + len(vector)] * 2), 'wb') as f:
    f.write(page(0, 4, 0) + empty + vector + list_header(len(references)) + struct.pack('<%dQ' % len(references), *references))

# One row is a list whose items are 2 GiB of holes: every one of them is the reference 0, which is the list itself.
count = (2 << 30) // 8
with open(table('itself', [0]), 'wb') as f:
    f.write(page(0, 4, 0) + list_header(count))
    f.truncate(4096 + 16 + 8 * count)
EOF

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A list whose first 10000 items are empty vectors';
    DESCRIBE kdb('$DIR/items') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT length(x), arraySum(arrayMap(v -> length(v), x)), x[10000], x[10001] FROM kdb('$DIR/items');

    SELECT '--- A list of 2 GiB of holes, every item of which is the list itself';
    DESCRIBE kdb('$DIR/itself') SETTINGS max_memory_usage = 1000000000; -- { serverError NOT_IMPLEMENTED }
    SELECT count() FROM kdb('$DIR/itself') WHERE NOT ignore(x) SETTINGS max_memory_usage = 1000000000; -- { serverError NOT_IMPLEMENTED }
"

rm -rf "$DIR"
