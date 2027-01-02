#!/usr/bin/env bash

# kdb+ appends to a list in a file without changing the number of the items in the header of the file: the lists of symbols
# and the logs of a tickerplant are such files. So in a file with a serialized list, what follows the items of the list
# is more items of it, and they are read. What follows an object of another kind, like a table in one file,
# makes the file incorrect. The files are made here byte by byte.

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
    return b''.join(struct.pack('<' + fmt, x) for x in items)

# The objects as kdb+ serializes them: the type, the attribute, the number of items, the items.
def longs(items):
    return b'\x07\x00' + struct.pack('<i', len(items)) + pack('q', items)

def symbols(names, count=None):
    return b'\x0b\x00' + struct.pack('<i', len(names) if count is None else count) + b''.join(n.encode() + b'\0' for n in names)

def chars(s):
    return b'\x0a\x00' + struct.pack('<i', len(s)) + s.encode()

def general(items, count=None):
    return b'\x00\x00' + struct.pack('<i', len(items) if count is None else count) + b''.join(items)

def table(names, columns):
    return b'\x62\x00\x63' + symbols(names) + general(columns)

def serialized(obj):
    return b'\xff\x01' + obj

# A file of a column of longs: the type, the attribute and the number of rows in 16 bytes, then the values.
def column(items):
    return b'\xfe\x20\x07\x00\0\0\0\0' + struct.pack('<q', len(items)) + pack('q', items)

def splayed(name, names, rows, second):
    write(name + '/.d', serialized(symbols(names)))
    write(name + '/' + names[0], column(list(range(1, rows + 1))))
    write(name + '/' + names[1], second)

# A table in one file, and the same file with something after the table.
flat = serialized(table(['id', 'name'], [longs([1, 2, 3]), general([chars('a'), chars('bb'), chars('ccc')])]))
write('flat', flat)
write('flat_and_a_byte', flat + b'\0')
write('flat_and_an_object', flat + longs([4, 5]))
keyed = serialized(b'\x63' + table(['id'], [longs([1, 2])]) + table(['name'], [general([chars('a'), chars('bb')])]))
write('keyed', keyed)
write('keyed_and_bytes', keyed + b'more')

# A column that is a serialized list of two items by its header, with a third item appended.
splayed('appended', ['id', 'tags'], 3, serialized(general([longs([1]), longs([2, 3])])) + longs([4, 5, 6]))
# A list of no items by its header, as a log of a tickerplant is: all items are appended.
splayed('log', ['id', 'text'], 2, serialized(general([])) + chars('first') + chars('second'))
# A list of symbols with one name by its header: the others are appended, as in the `sym` files.
splayed('names', ['id', 'name'], 3, serialized(symbols(['a', 'b', 'c'], count=1)))

# What is appended is cut in the middle of an item, and in the middle of a name.
splayed('cut_item', ['id', 'tags'], 2, serialized(general([longs([1])])) + longs([4, 5, 6])[:-3])
splayed('cut_name', ['id', 'name'], 2, serialized(symbols(['a'])) + b'bc')
# A vector of numbers is not appended to this way.
splayed('vector', ['id', 'x'], 2, serialized(longs([10, 20])) + pack('q', [30]))
splayed('vector_as_it_is', ['id', 'x'], 2, serialized(longs([10, 20])))
EOF

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A table in one file';
    SELECT * FROM kdb('$DIR/flat') ORDER BY id;
    SELECT * FROM kdb('$DIR/keyed') ORDER BY id;

    SELECT '--- Something after the table';
    SELECT count() FROM kdb('$DIR/flat_and_a_byte'); -- { serverError INCORRECT_DATA }
    SELECT count() FROM kdb('$DIR/flat_and_an_object'); -- { serverError INCORRECT_DATA }
    SELECT count() FROM kdb('$DIR/keyed_and_bytes'); -- { serverError INCORRECT_DATA }
    DESCRIBE kdb('$DIR/flat_and_a_byte'); -- { serverError INCORRECT_DATA }

    SELECT '--- Items that are appended to a list';
    SELECT * FROM kdb('$DIR/appended') ORDER BY id;
    SELECT * FROM kdb('$DIR/log') ORDER BY id;

    SELECT '--- Names that are appended to a list of symbols';
    SELECT * FROM kdb('$DIR/names') ORDER BY id;

    SELECT '--- An item or a name that is cut';
    SELECT sum(length(tags)) FROM kdb('$DIR/cut_item'); -- { serverError INCORRECT_DATA }
    SELECT sum(length(name)) FROM kdb('$DIR/cut_name'); -- { serverError INCORRECT_DATA }

    SELECT '--- Values after a vector';
    SELECT sum(x) FROM kdb('$DIR/vector_as_it_is');
    SELECT sum(x) FROM kdb('$DIR/vector'); -- { serverError INCORRECT_DATA }
"

rm -rf "$DIR"
