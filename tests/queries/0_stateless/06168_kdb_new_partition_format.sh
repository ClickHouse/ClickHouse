#!/usr/bin/env bash

# A new partition of a kdb+ table is written like the latest partition of the table: its columns of symbols are enumerated
# over the same list of symbols, and the columns that are in the formats of kdb+ before 3.6 get the same formats.
# The files of the partitions that are there are made here byte by byte.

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

def symbols(names):
    return b'\xff\x01\x0b\x00' + struct.pack('<i', len(names)) + b''.join(n.encode() + b'\0' for n in names)

# A file of a column: the type and the number of rows in 16 bytes, then the values.
def column(type, fmt, items):
    return b'\xfe\x20' + bytes([type, 0]) + b'\0\0\0\0' + struct.pack('<q', len(items)) + pack(fmt, items)

# An enumeration of kdb+ 3.6 and newer: a page with the name of the list of symbols, positions of 8 bytes.
def enumeration(domain, positions):
    page = bytearray(4096)
    page[0:2] = b'\xfd\x20'
    page[16:16 + len(domain)] = domain.encode()
    page[4080:4083] = bytes([0xfd, 0, 20])
    struct.pack_into('<q', page, 4088, len(positions))
    return bytes(page) + pack('q', positions)

# An enumeration of kdb+ before 3.6: the name of the list of symbols in the header, positions of 4 bytes.
def old_enumeration(domain, positions):
    header = bytearray(24)
    header[0] = 0xfe
    header[1:1 + len(domain)] = domain.encode()
    struct.pack_into('<q', header, 16, len(positions))
    return bytes(header) + pack('i', positions)

# A database whose symbols are in the list `codes`, not in `sym`.
write('new/codes', symbols(['A', 'B']))
write('new/2024.01.01/t/.d', symbols(['id', 's']))
write('new/2024.01.01/t/id', column(7, 'q', [1, 2]))
write('new/2024.01.01/t/s', enumeration('codes', [1, 0]))

# A database of kdb+ before 3.6. A column of lists has where every list ends, and the values are in another file.
write('old/codes', symbols(['A', 'B']))
write('old/2024.01.01/t/.d', symbols(['id', 's', 'tags', 'name']))
write('old/2024.01.01/t/id', column(7, 'q', [1, 2]))
write('old/2024.01.01/t/s', old_enumeration('codes', [1, 0]))
write('old/2024.01.01/t/tags', column(77 + 7, 'q', [2, 3]))
write('old/2024.01.01/t/tags#', pack('q', [10, 20, 30]))
write('old/2024.01.01/t/name', column(77 + 10, 'q', [3, 5]))
write('old/2024.01.01/t/name#', b'onetw')

# A table that kdb+ of different versions wrote.
write('mixed/sym', symbols(['A', 'B']))
write('mixed/2024.01.01/t/.d', symbols(['s']))
write('mixed/2024.01.01/t/s', old_enumeration('sym', [0]))
write('mixed/2024.01.02/t/.d', symbols(['s']))
write('mixed/2024.01.02/t/s', enumeration('sym', [1]))
EOF

# The first bytes of a file and its size.
function head_of()
{
    echo "$1: $(od -An -tx1 -N"$2" "$DIR/$1" | tr -s ' \n' ' ' | sed 's/^ //; s/ $//'), $(($(wc -c < "$DIR/$1"))) bytes"
}

# The names of a list of symbols.
function names_of()
{
    echo "$1: $(tail -c +9 "$DIR/$1" | tr '\0' ' ' | sed 's/ $//')"
}

function files_of()
{
    echo "$1: $(ls -A "$DIR/$1" | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $//')"
}

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- The symbols of a new partition go to the list of symbols of the table';
    INSERT INTO FUNCTION kdb('$DIR/new', 't') PARTITION BY date VALUES ('2024-01-02', 3, 'B'), ('2024-01-02', 4, 'C'), ('2024-01-03', 5, '');
    SELECT * FROM kdb('$DIR/new', 't') ORDER BY id;
"

# The name of the list is in the page of the file, from the byte 16.
echo "new/2024.01.02/t/s refers to: $(tail -c +17 "$DIR/new/2024.01.02/t/s" | head -c 5)"
head_of new/2024.01.02/t/s 2
names_of new/codes
files_of new

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A new partition of a table in the formats of kdb+ before 3.6';
    INSERT INTO FUNCTION kdb('$DIR/old', 't') PARTITION BY date VALUES ('2024-01-02', 3, 'C', [40, NULL], 'three'), ('2024-01-02', 4, '', [], '');
    -- More rows for the files that were created.
    INSERT INTO FUNCTION kdb('$DIR/old', 't') PARTITION BY date VALUES ('2024-01-02', 5, 'A', [50], 'five');
    SELECT * FROM kdb('$DIR/old', 't') ORDER BY id;
"

head_of old/2024.01.02/t/id 16
head_of old/2024.01.02/t/s 24
head_of old/2024.01.02/t/tags 16
head_of 'old/2024.01.02/t/tags#' 8
head_of old/2024.01.02/t/name 16
head_of 'old/2024.01.02/t/name#' 9
names_of old/codes
files_of old
files_of old/2024.01.02/t

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- Rows cannot be appended to a compressed file in such a format, so it is not created';
    INSERT INTO FUNCTION kdb('$DIR/old', 't', SETTINGS compression_method = 'gzip') PARTITION BY date
        VALUES ('2024-01-05', 6, 'A', [60], 'six'); -- { serverError NOT_IMPLEMENTED }
    SELECT count() FROM kdb('$DIR/old', 't');
"
files_of old

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- The latest partition tells the format';
    INSERT INTO FUNCTION kdb('$DIR/mixed', 't') PARTITION BY date VALUES ('2023-12-31', 'B'), ('2024-01-03', 'A');
    SELECT * FROM kdb('$DIR/mixed', 't') ORDER BY date;
"
head_of mixed/2023.12.31/t/s 2
head_of mixed/2024.01.01/t/s 2
head_of mixed/2024.01.02/t/s 2
head_of mixed/2024.01.03/t/s 2

rm -rf "$DIR"
