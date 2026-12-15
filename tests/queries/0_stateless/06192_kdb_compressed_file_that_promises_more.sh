#!/usr/bin/env bash

# A compressed file of kdb+ tells the size of its content itself, at its end. The files that are read as a whole
# (the names of the columns, the list of symbols, a table in one file, a column that is a serialized list) take the memory
# of the blocks that have been decompressed, not of that size: a file of a megabyte that promises 128 GiB is found
# at its first wrong block. The queries have a limit of memory of 1 GB, so the memory of the promise would be an error of another kind.
# The files are made here byte by byte, with the blocks stored as they are, which is a codec of the format as well.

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

def write(path, data):
    path = os.path.join(root, path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'wb') as f:
        f.write(data)

def pack(fmt, items):
    return struct.pack('<%d%s' % (len(items), fmt), *items)

# The objects as kdb+ serializes them: the type, the attribute, the number of items, the items.
def vector(type, fmt, items):
    return bytes([type, 0]) + struct.pack('<i', len(items)) + pack(fmt, items)

def chars(s):
    return bytes([10, 0]) + struct.pack('<i', len(s)) + s.encode()

def symbols(names):
    return b'\x0b\x00' + struct.pack('<i', len(names)) + b''.join(n.encode() + b'\0' for n in names)

def general(items):
    return b'\x00\x00' + struct.pack('<i', len(items)) + b''.join(items)

def table(names, columns):
    return b'\x62\x00\x63' + symbols(names) + general(columns)

def serialized(obj):
    return b'\xff\x01' + obj

# A file of a column: the type, the attribute and the number of rows in 16 bytes, then the values.
def column(type, fmt, items):
    return b'\xfe\x20' + bytes([type, 0]) + b'\0\0\0\0' + struct.pack('<q', len(items)) + pack(fmt, items)

# An enumeration: a page with the name of the list of symbols, positions of 8 bytes.
def enumeration(domain, positions):
    page = bytearray(4096)
    page[0:2] = b'\xfd\x20'
    page[16:16 + len(domain)] = domain.encode()
    page[4080:4084] = bytes([0xfd, 0, 20, 0])
    struct.pack_into('<q', page, 4088, len(positions))
    return bytes(page) + pack('q', positions)

# A compressed file: the blocks, a description of 32 bytes with the size of the content, the size and the codec of every block,
# and the number of the blocks. The codec 0 keeps a block as it is.
def compressed(blocks, content_size, block_size):
    data = b''.join(blocks)
    return b'kxzipped' + data \
        + struct.pack('<iBBxxQQQ', 3, 0, 0, content_size, 8 + len(data), block_size) \
        + b''.join(struct.pack('<II', len(block), 0) for block in blocks) \
        + struct.pack('<Q', len(blocks))

def stored(content, block_size=4096):
    return compressed([content[i:i + block_size] for i in range(0, len(content), block_size)], len(content), block_size)

# A file that promises 128 GiB in 131072 blocks of 1 MiB:
# - 'empty': no block has a byte;
# - 'small': every block has one byte;
# - 'first': the first block is the megabyte that a file begins with, and every other block has one byte.
def promising(content, kind):
    block_size = 1 << 20
    count = 1 << 17
    if kind == 'empty':
        blocks = [b''] * count
    elif kind == 'small':
        blocks = [b'\0'] * count
    else:
        blocks = [(content + b'\0' * block_size)[:block_size]] + [b'\0'] * (count - 1)
    return compressed(blocks, count * block_size, block_size)

rows = 3000
names = ['name%04d' % i for i in range(2000)]

files = {
    'sym': serialized(symbols(names)),
    'd': serialized(symbols(['x', 's', 'z'])),
    'x': column(7, 'q', list(range(rows))),
    's': enumeration('sym', [i % len(names) for i in range(rows)]),
    'z': serialized(general([chars('str%d' % i) for i in range(rows)])),
    'flat': serialized(table(['x', 'f', 's'], [
        vector(7, 'q', list(range(rows))),
        vector(9, 'd', [i / 2 for i in range(rows)]),
        general([chars('s%d' % (i % 7)) for i in range(rows)])])),
}

def write_database(path, wrap):
    write(path + '/sym', wrap('sym'))
    write(path + '/t/.d', wrap('d'))
    write(path + '/t/x', wrap('x'))
    write(path + '/t/s', wrap('s'))
    write(path + '/t/z', wrap('z'))
    write(path + '/flat', wrap('flat'))

# The files in blocks of 4096 bytes: every one of them takes several blocks, apart from the names of the columns.
write_database('good', lambda name: stored(files[name]))

# The databases with one file that promises more than it has, for every kind of such file.
for kind in ['empty', 'small', 'first']:
    for bad in files:
        if bad != 's':
            write_database('%s/%s' % (kind, bad), lambda name: promising(files[name], kind) if name == bad else files[name])
EOF

queries="
    SELECT '--- The files in several blocks are read';
    SELECT count(), sum(x), min(s), max(s), uniqExact(s), sum(length(z)), argMax(z, x) FROM kdb('$DIR/good', 't');
    SELECT x, s, z FROM kdb('$DIR/good', 't') WHERE x IN (0, 1999, 2000, 2999) ORDER BY x;
    SELECT count(), sum(x), sum(f), sum(length(s)) FROM kdb('$DIR/good/flat');
"
# A file with a block of no bytes is found when it is opened, and a block that is not what the file tells is found when it is decompressed.
for kind in empty small first
do
    error=CANNOT_DECOMPRESS
    [ "$kind" = "empty" ] && error=INCORRECT_DATA
    queries+="
        SELECT '--- The files that promise 128 GiB: $kind';
        DESCRIBE kdb('$DIR/$kind/d', 't') SETTINGS max_memory_usage = 1000000000; -- { serverError $error }
        SELECT max(s) FROM kdb('$DIR/$kind/sym', 't') SETTINGS max_memory_usage = 1000000000; -- { serverError $error }
        SELECT sum(x) FROM kdb('$DIR/$kind/x', 't') SETTINGS max_memory_usage = 1000000000; -- { serverError $error }
        SELECT sum(length(z)) FROM kdb('$DIR/$kind/z', 't') SETTINGS max_memory_usage = 1000000000; -- { serverError $error }
        SELECT count() FROM kdb('$DIR/$kind/flat/flat') SETTINGS max_memory_usage = 1000000000; -- { serverError $error }
    "
done

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "$queries"
