#!/usr/bin/env bash

# The files that kdb+ writes and ClickHouse does not: the formats of kdb+ before 3.6, attributes with indices, tables in one file,
# and files that are not correct. The files are made here byte by byte.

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
NULL_INT = -2147483648
NAN = float('nan')

def write(path, data):
    path = os.path.join(root, path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'wb') as f:
        f.write(data)

def pack(fmt, items):
    return b''.join(struct.pack('<' + fmt, x) for x in items)

# The objects as kdb+ serializes them: the type, the attribute, the number of items, the items.
def vector(type, fmt, items, attribute=0):
    return bytes([type, attribute]) + struct.pack('<i', len(items)) + pack(fmt, items)

def symbols(names, count=None):
    return b'\x0b\x00' + struct.pack('<i', len(names) if count is None else count) + b''.join(n.encode() + b'\0' for n in names)

def chars(s):
    return vector(10, 'c', [bytes([c]) for c in s.encode()])

def general(items):
    return b'\x00\x00' + struct.pack('<i', len(items)) + b''.join(items)

def enumeration(domain, positions):
    return bytes([20]) + domain.encode() + b'\0\0' + struct.pack('<i', len(positions)) + pack('i', positions)

def table(names, columns):
    return b'\x62\x00\x63' + symbols(names) + general(columns)

def serialized(obj):
    return b'\xff\x01' + obj

# A file of a column: the type, the attribute and the number of rows in 16 bytes, then the values.
def column(type, fmt, items, attribute=0, count=None, trailer=b''):
    return b'\xfe\x20' + bytes([type, attribute]) + b'\0\0\0\0' + struct.pack('<q', len(items) if count is None else count) \
        + pack(fmt, items) + trailer

# A list inside of a file, as the indices of the attributes have them: a header of 8 bytes, the number of the items, the items.
def vector_with_header(type, fmt, items, attribute=0):
    return bytes([0, 0, type, attribute, 0, 0, 0, 0]) + struct.pack('<q', len(items)) + pack(fmt, items)

# An enumeration of kdb+ before 3.6: the name of the list of symbols in place of the type, positions of 4 bytes.
def old_enumeration(domain, positions, attribute=0):
    header = bytearray(24)
    header[0] = 0xfe
    header[1:1 + len(domain)] = domain.encode()
    header[11] = attribute
    struct.pack_into('<q', header, 16, len(positions))
    return bytes(header) + pack('i', positions)

# A splayed table of kdb+ 3.x. The newer versions write zero as the number of names in the list of symbols.
write('old/sym', serialized(symbols(['a', 'b', 'c'], count=0)))
write('old/t/.d', serialized(symbols(['id', 'price', 's', 'tags', 'name', 'u', 'g'])))
# Zero in place of the number of rows: the size of the file tells it.
write('old/t/id', column(7, 'q', [1, 2, 3, 4], count=0))
# s#: sorted.
write('old/t/price', column(9, 'd', [1.5, 2.5, NAN, 4.5], attribute=1))
write('old/t/s', old_enumeration('sym', [0, 2, NULL_INT, 1]))
# A column of lists: the type is 77 plus the type of the values, the file has where every list ends, the values are in another file.
write('old/t/tags', column(77 + 7, 'q', [2, 2, 5, 6]))
write('old/t/tags#', pack('q', [10, 20, 30, 40, 50, 60]))
write('old/t/name', column(77 + 10, 'q', [5, 5, 8, 12]))
write('old/t/name#', b'helloabcwxyz')
# u# and g#: an index follows the values, and the header tells the number of rows. The index of u# is a hash table.
# The index of g# is the values of the groups as a list with the attribute u#, the hash table of that list,
# where the rows of every group start in the list that follows, and the rows of every group: as many as the column has.
write('old/t/u', column(6, 'i', [10, 20, 30, 40], attribute=2, trailer=b'\x01' * 100))
write('old/t/g', column(5, 'h', [7, 7, 8, 8], attribute=4, trailer=vector_with_header(5, 'h', [7, 8], attribute=2) + b'\0' * 4 + b'\xff' * 32
    + vector_with_header(7, 'q', [0, 2, 4]) + vector_with_header(7, 'q', [0, 1, 2, 3])))

# The older versions write the number of names.
write('exact/sym', serialized(symbols(['a', 'b'])))
write('exact/t/.d', serialized(symbols(['s'])))
write('exact/t/s', old_enumeration('sym', [1, 0]))

# Tables in one file.
write('old/flat', serialized(table(
    ['id', 'sym', 'str', 'lists', 'en', 'f', 'd'],
    [
        vector(7, 'q', [1, 2, 3], attribute=1),
        symbols(['x', 'y', '']),
        general([chars('one'), chars(''), chars('three')]),
        general([vector(6, 'i', [1, NULL_INT]), vector(6, 'i', []), vector(6, 'i', [3])]),
        enumeration('sym', [1, NULL_INT, 0]),
        vector(9, 'd', [0.5, NAN, -1.5]),
        vector(14, 'i', [0, NULL_INT, 8766]),
    ])))
write('old/keyed', serialized(b'\x63' + table(['k', 'k2'], [vector(7, 'q', [1, 2]), symbols(['p', 'q'])]) + table(['v'], [vector(9, 'd', [0.5, 1.5])])))
write('old/sorted', serialized(b'\x7f' + table(['k'], [vector(6, 'i', [1, 2], attribute=1)]) + table(['v'], [symbols(['p', 'q'])])))
write('old/mixed', serialized(table(['id', 'mix'], [vector(7, 'q', [1, 2]), general([chars('str'), vector(7, 'q', [1])])])))
write('old/dict', serialized(b'\x63' + symbols(['a']) + vector(7, 'q', [1])))
write('old/list', serialized(vector(7, 'q', [1, 2, 3])))
write('old/cut', serialized(table(['id'], [vector(7, 'q', [1, 2, 3])]))[:-4])

# A column with dictionaries in its rows: in a table in one file, and as the first column of a splayed table.
dictionary = b'\x63' + symbols(['k']) + vector(7, 'q', [1])
write('old/dicts', serialized(table(['id', 'd'], [vector(7, 'q', [7, 8]), general([dictionary, dictionary])])))
write('dicts/t/.d', serialized(symbols(['d', 'id'])))
write('dicts/t/d', serialized(general([dictionary, dictionary])))
write('dicts/t/id', column(7, 'q', [7, 8]))

# Files that are not correct.
write('bad/sym', serialized(symbols(['a', 'b'])))
write('bad/t/.d', serialized(symbols(['ok', 'position', 'ends', 'count', 'short', 'two', 'unknown', 'garbage', 'fewer'])))
write('bad/t/ok', column(7, 'q', [1, 2]))
write('bad/t/position', old_enumeration('sym', [0, 99]))
write('bad/t/ends', column(77 + 7, 'q', [5, 3]))
write('bad/t/ends#', pack('q', [1, 2]))
write('bad/t/count', column(7, 'q', [1, 2], attribute=2, count=1000))
write('bad/t/short', b'\xfe')
write('bad/t/two', b'\xff\x20' + b'\0' * 30)
write('bad/t/unknown', column(3, 'q', [1, 2]))
write('bad/t/garbage', b'garbage that is not a file of kdb+')
write('bad/t/fewer', column(7, 'q', [1]))
write('bad/nosym/.d', serialized(symbols(['s'])))
write('bad/nosym/s', old_enumeration('other', [0, 1]))
EOF

# The first bytes of a file.
function head_of()
{
    echo "$1: $(od -An -tx1 -N"$2" "$DIR/$1" | tr -s ' \n' ' ' | sed 's/^ //; s/ $//'), $(stat -c %s "$DIR/$1") bytes"
}

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A splayed table of kdb+ before 3.6';
    DESCRIBE kdb('$DIR/old/t') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT * FROM kdb('$DIR/old/t') ORDER BY id;
    SELECT count() FROM kdb('$DIR/old/t');

    SELECT '--- An INSERT that fails leaves the attributes and their indices';
    -- The value of the last column does not fit, and that is found after the columns before it are prepared.
    CREATE TABLE old_wide (id Int64, price Float64, s String, tags Array(Int64), name String, u Int32, g Int64) ENGINE = KDB('$DIR/old/t');
    INSERT INTO old_wide VALUES (5, 5.5, 'new', [70], 'more', 50, 100000); -- { serverError CANNOT_CONVERT_TYPE }
    DROP TABLE old_wide;
    SELECT count() FROM kdb('$DIR/old/t');
"

head_of old/t/price 16
head_of old/t/u 16

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- New rows in it: the files stay in their formats, the indices are removed';
    INSERT INTO FUNCTION kdb('$DIR/old/t') VALUES (5, 5.5, 'new', [70, NULL], 'more', 50, 5);
    INSERT INTO FUNCTION kdb('$DIR/old/t')
        SELECT number, number / 2, 's' || toString(number), range(number % 3), toString(number), number * 10, number + 1 FROM numbers(6, 3);
    -- The list of symbols of a file that has the number of them.
    INSERT INTO FUNCTION kdb('$DIR/exact/t') VALUES ('b'), ('c'), ('');
    SELECT * FROM kdb('$DIR/exact/t') SETTINGS max_threads = 1;
    SELECT * FROM kdb('$DIR/old/t') ORDER BY id;
"

head_of old/sym 8
head_of old/t/id 16
head_of old/t/price 16
head_of old/t/s 24
head_of old/t/tags 16
head_of 'old/t/tags#' 8
head_of old/t/name 16
head_of 'old/t/name#' 8
head_of old/t/u 16
head_of old/t/g 16
head_of exact/sym 8
head_of exact/t/s 24

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A table in a file';
    DESCRIBE kdb('$DIR/old/flat') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT * FROM kdb('$DIR/old/flat') ORDER BY id;
    SELECT * FROM kdb('$DIR/old', 'flat') ORDER BY id SETTINGS schema_inference_make_columns_nullable = 0;
    SELECT count(), sum(id) FROM kdb('$DIR/old/flat');
    SELECT en, str FROM kdb('$DIR/old/flat') WHERE id > 1 ORDER BY id;
    SELECT id FROM kdb('$DIR/old/flat') ORDER BY id LIMIT 1 OFFSET 1 SETTINGS max_block_size = 1;
    INSERT INTO FUNCTION kdb('$DIR/old/flat') VALUES (4, 'x', 'four', [4], 'a', 4, '2024-01-01'); -- { serverError NOT_IMPLEMENTED }

    SELECT '--- A keyed table';
    DESCRIBE kdb('$DIR/old/keyed') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT * FROM kdb('$DIR/old/keyed') ORDER BY k;
    SELECT * FROM kdb('$DIR/old/sorted') ORDER BY k;

    SELECT '--- A column whose rows are of different types does not prevent from reading the other columns';
    SELECT id FROM kdb('$DIR/old/mixed') ORDER BY id;
    SELECT count() FROM kdb('$DIR/old/mixed');
    SELECT mix FROM kdb('$DIR/old/mixed'); -- { serverError TYPE_MISMATCH }

    SELECT '--- A column with dictionaries in its rows does not prevent that either, if the columns are listed';
    DESCRIBE kdb('$DIR/old/dicts'); -- { serverError NOT_IMPLEMENTED }
    CREATE TABLE flat_dicts (id Int64) ENGINE = KDB('$DIR/old/dicts');
    SELECT id FROM flat_dicts ORDER BY id;
    CREATE TABLE flat_dicts_all (id Int64, d String) ENGINE = KDB('$DIR/old/dicts');
    SELECT id FROM flat_dicts_all ORDER BY id;
    SELECT d FROM flat_dicts_all; -- { serverError NOT_IMPLEMENTED }
    -- It is the first column of a splayed table, the one that tells the number of rows.
    DESCRIBE kdb('$DIR/dicts/t'); -- { serverError NOT_IMPLEMENTED }
    CREATE TABLE splayed_dicts (id Int64) ENGINE = KDB('$DIR/dicts/t');
    SELECT id FROM splayed_dicts ORDER BY id;
    SELECT count() FROM splayed_dicts;
    CREATE TABLE splayed_dicts_all (d String, id Int64) ENGINE = KDB('$DIR/dicts/t');
    SELECT id FROM splayed_dicts_all ORDER BY id;
    SELECT d FROM splayed_dicts_all; -- { serverError NOT_IMPLEMENTED }
    DROP TABLE flat_dicts;
    DROP TABLE flat_dicts_all;
    DROP TABLE splayed_dicts;
    DROP TABLE splayed_dicts_all;

    SELECT '--- What is not a table';
    SELECT * FROM kdb('$DIR/old/dict'); -- { serverError INCORRECT_DATA }
    SELECT * FROM kdb('$DIR/old/list'); -- { serverError INCORRECT_DATA }
    SELECT * FROM kdb('$DIR/old/cut'); -- { serverError INCORRECT_DATA }
    SELECT * FROM kdb('$DIR/old/sym'); -- { serverError INCORRECT_DATA }
    SELECT * FROM kdb('$DIR/old'); -- { serverError BAD_ARGUMENTS }

    SELECT '--- Files that are not correct';
    CREATE TABLE bad
    (
        ok Int64, position String, ends Array(Int64), count Int64, short Int64, two Int64, unknown Int64, garbage Int64, fewer Int64
    )
    ENGINE = KDB('$DIR/bad/t');
    SELECT ok FROM bad ORDER BY ok;
    SELECT position FROM bad; -- { serverError INCORRECT_DATA }
    SELECT ends FROM bad; -- { serverError INCORRECT_DATA }
    SELECT count FROM bad; -- { serverError INCORRECT_DATA }
    SELECT short FROM bad; -- { serverError INCORRECT_DATA }
    SELECT two FROM bad; -- { serverError NOT_IMPLEMENTED }
    SELECT unknown FROM bad; -- { serverError NOT_IMPLEMENTED }
    SELECT garbage FROM bad; -- { serverError INCORRECT_DATA }
    SELECT fewer FROM bad; -- { serverError INCORRECT_DATA }
    DESCRIBE kdb('$DIR/bad/t'); -- { serverError INCORRECT_DATA }
    INSERT INTO bad VALUES (3, 'a', [1], 3, 3, 3, 3, 3, 3); -- { serverError INCORRECT_DATA }
    SELECT ok FROM bad ORDER BY ok;
    DROP TABLE bad;
    -- The list of symbols that a column refers to is not there.
    SELECT * FROM kdb('$DIR/bad/nosym'); -- { serverError FILE_DOESNT_EXIST }
"

rm -rf "$DIR"
