#!/usr/bin/env bash

# The files of the columns in the formats of kdb+ before 3.6: an enumeration with indices of 4 bytes, and a column of lists,
# which has where every list ends in one file and the values in another. A file that ends in the middle of a row
# or of a value is not read: a part of the column is lost.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

python3 - "$DIR" <<'PYTHON'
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

# A file of a column: the type, the attribute and the number of rows in 16 bytes, then the values.
def column(type, fmt, items):
    return b'\xfe\x20' + bytes([type, 0]) + b'\0\0\0\0' + struct.pack('<q', len(items)) + pack(fmt, items)

# An enumeration of kdb+ before 3.6: the name of the list of symbols in place of the type, positions of 4 bytes.
def old_enumeration(domain, positions):
    header = bytearray(24)
    header[0] = 0xfe
    header[1:1 + len(domain)] = domain.encode()
    struct.pack_into('<q', header, 16, len(positions))
    return bytes(header) + pack('i', positions)

write('db/sym', symbols(['a', 'b', 'c']))
write('db/t/.d', symbols(['id', 's', 'l']))
write('db/t/id', column(7, 'q', [1, 2, 3]))
write('db/t/s', old_enumeration('sym', [2, 0, 1]))
# A column of lists of long: the type is 77 plus the type of the values.
write('db/t/l', column(77 + 7, 'q', [2, 2, 5]))
write('db/t/l#', pack('q', [10, 20, 30, 40, 50]))
PYTHON

cp -r "$DIR/db/t" "$DIR/good"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    CREATE TABLE old (id Int64, s LowCardinality(String), l Array(Int64)) ENGINE = KDB('$DIR/db', 't');
    SELECT * FROM old ORDER BY id;
"

# Adds bytes to a file of the table, reads the column of this file and another one, and brings the file back.
function check()
{
    echo "--- $1, $3 bytes more in the file $2"
    head -c "$3" /dev/zero >> "$DIR/db/t/$2"
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "
        SELECT count() FROM old WHERE NOT ignore($1); -- { serverError INCORRECT_DATA }
        SELECT count() FROM kdb('$DIR/db', 't'); -- { serverError INCORRECT_DATA }
        SELECT count(), sum(id) FROM old;
    "
    cp "$DIR/good/$2" "$DIR/db/t/$2"
}

check s s 2
check l l 4
check l 'l#' 4
check l 'l#' 7

# Such files are among the ones that kdb+ wrote.
echo "--- Whole values after the last list are not a part of a row, and the column is read"
head -c 8 /dev/zero >> "$DIR/db/t/l#"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "SELECT * FROM old ORDER BY id"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE old;
"

rm -rf "$DIR"
