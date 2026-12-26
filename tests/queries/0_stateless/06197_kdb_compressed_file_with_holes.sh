#!/usr/bin/env bash

# A compressed file of kdb+ ends with the size and the codec of every block and with the number of the blocks.
# The number is what the file tells, and a file with holes can be of any size and take no place on the disk,
# so the memory to read the blocks is not taken by that number: the description of the file is checked first,
# and the sizes of the blocks are read by portions and checked as they are read.
# The size of a block is what the file tells as well, and a block is read as a whole before it is decompressed,
# so a block that is larger than any codec makes it is refused when the file is opened.
# The files here are of 8 GiB (one is of 2 GiB) with a few bytes that are not holes, and the queries have a limit
# of memory of 1 GB, so the memory of what such a file tells would be an error of another kind.
# A file of more blocks than a portion has is read as well. It is made here byte by byte, with the blocks stored
# as they are: the inserts of one server into kdb+ tables are done one after another, so an `INSERT` of millions
# of rows in small blocks would hold up the inserts of the tests that run at the same time.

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
from array import array

root = sys.argv[1]
size = 8 << 30
block_size = 4096

# A column of 4200000 numbers, compressed in 8204 blocks of 4096 bytes that are stored as they are (the codec 0):
# the header of a column (its type, the attribute `s#` and the number of its rows), then the values.
# The values are in order, so a query reads the rows that it asks for, and not all of the file.
rows = 4200000
values = array('q', range(rows))
if sys.byteorder == 'big':
    values.byteswap()
content = b'\xfe\x20\x07\x01\x00\x00\x00\x00' + struct.pack('<q', rows) + values.tobytes()
sizes_of_blocks = [min(block_size, len(content) - offset) for offset in range(0, len(content), block_size)]
os.makedirs(os.path.join(root, 'many'))
with open(os.path.join(root, 'many', 'x'), 'wb') as f:
    f.write(b'kxzipped' + content
        + struct.pack('<iBBxxQQQ', 3, 0, 0, len(content), 8 + len(content), block_size)
        + b''.join(struct.pack('<II', size_of_block, 0) for size_of_block in sizes_of_blocks)
        + struct.pack('<Q', len(sizes_of_blocks)))

# The names of the columns of a table with the column `x`, as kdb+ serializes them.
names_of_columns = b'\xff\x01\x0b\x00' + struct.pack('<i', 1) + b'x\0'

# A compressed file is: 'kxzipped', the blocks, a description of 32 bytes, the size and the codec of every block (8 bytes),
# the number of the blocks (8 bytes). Only what is written here is not a hole.
# - 'nothing': the file has only its first and last bytes: it tells the largest number of blocks that its size lets;
# - 'description': also the description that is right for this number of blocks, and every block is of no bytes;
# - 'entries': also the first 10000 blocks, of one byte each: the next one, in the second portion, is of no bytes;
# - 'block': a file of 2 GiB with one block of content of 4096 bytes, which is told to take all of the file.
def with_holes(path, kind):
    path = os.path.join(root, path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    file_size = size
    blocks = (size - 8 - 40) // 8
    if kind == 'entries':
        blocks -= 4096
    if kind == 'block':
        file_size = 2 << 30
        blocks = 1
    description_offset = file_size - 40 - 8 * blocks
    with open(path, 'wb') as f:
        f.write(b'kxzipped')
        f.truncate(file_size)
        if kind != 'nothing':
            f.seek(description_offset)
            f.write(struct.pack('<iBBxxQQQ', 3, 0, 0, blocks * block_size, description_offset, block_size))
        if kind == 'entries':
            f.write(struct.pack('<II', 1, 0) * 10000)
        if kind == 'block':
            f.write(struct.pack('<II', description_offset - 8, 0))
        f.seek(file_size - 8)
        f.write(struct.pack('<Q', blocks))

for kind in ['nothing', 'description', 'entries', 'block']:
    # A table whose file with the names of the columns is such a file, and a table whose column is.
    with_holes(kind + '/d/.d', kind)
    with_holes(kind + '/x/x', kind)
    with open(os.path.join(root, kind + '/x/.d'), 'wb') as f:
        f.write(names_of_columns)

with open(os.path.join(root, 'many', '.d'), 'wb') as f:
    f.write(names_of_columns)
EOF

queries="
    SELECT '--- A file of more blocks than are read at once';
    -- The block 8192, the first one of the second portion, begins with the row 4194302.
    SELECT count() FROM kdb('$DIR/many');
    SELECT count(), sum(x), min(x), max(x) FROM kdb('$DIR/many') WHERE x BETWEEN 4190000 AND 4199999 SETTINGS max_rows_to_read = 100000;
    SELECT x FROM kdb('$DIR/many') WHERE x IN (0, 4194301, 4194302, 4194303, 4199999) ORDER BY x SETTINGS max_rows_to_read = 100000;
"
for kind in nothing description entries block
do
    queries+="
        SELECT '--- The files with holes: $kind';
        DESCRIBE kdb('$DIR/$kind/d') SETTINGS max_memory_usage = 1000000000; -- { serverError INCORRECT_DATA }
        DESCRIBE kdb('$DIR/$kind/x') SETTINGS max_memory_usage = 1000000000; -- { serverError INCORRECT_DATA }
        -- With the columns that the table is told to have, the file of the column is opened only when it is read.
        CREATE TABLE ${kind}_x (x Int64) ENGINE = KDB('$DIR/$kind/x');
        SELECT sum(x) FROM ${kind}_x SETTINGS max_memory_usage = 1000000000; -- { serverError INCORRECT_DATA }
    "
done

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "$queries"

echo "--- The number of the blocks of the file that is read"
tail -c 8 "$DIR/many/x" | od -An -t u8 | tr -d ' '

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE block_x;
    DROP TABLE description_x;
    DROP TABLE entries_x;
    DROP TABLE nothing_x;
"

rm -rf "$DIR"
