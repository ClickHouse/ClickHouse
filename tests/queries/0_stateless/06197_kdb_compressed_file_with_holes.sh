#!/usr/bin/env bash

# A compressed file of kdb+ ends with the size and the codec of every block and with the number of the blocks.
# The number is what the file tells, and a file with holes can be of any size and take no place on the disk,
# so the memory to read the blocks is not taken by that number: the description of the file is checked first,
# and the sizes of the blocks are read by portions and checked as they are read.
# The files here are of 8 GiB with a few bytes that are not holes, and the queries have a limit of memory of 1 GB,
# so the memory of what such a file tells would be an error of another kind.
# A file of more blocks than a portion has is read as well.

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
size = 8 << 30
block_size = 4096

# The names of the columns of a table with the column `x`, as kdb+ serializes them.
names_of_columns = b'\xff\x01\x0b\x00' + struct.pack('<i', 1) + b'x\0'

# A compressed file is: 'kxzipped', the blocks, a description of 32 bytes, the size and the codec of every block (8 bytes),
# the number of the blocks (8 bytes). Only what is written here is not a hole.
# - 'nothing': the file has only its first and last bytes: it tells the largest number of blocks that its size lets;
# - 'description': also the description that is right for this number of blocks, and every block is of no bytes;
# - 'entries': also the first 10000 blocks, of one byte each: the next one, in the second portion, is of no bytes.
def with_holes(path, kind):
    path = os.path.join(root, path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    blocks = (size - 8 - 40) // 8
    if kind == 'entries':
        blocks -= 4096
    description_offset = size - 40 - 8 * blocks
    with open(path, 'wb') as f:
        f.write(b'kxzipped')
        f.truncate(size)
        if kind != 'nothing':
            f.seek(description_offset)
            f.write(struct.pack('<iBBxxQQQ', 3, 0, 0, blocks * block_size, description_offset, block_size))
        if kind == 'entries':
            f.write(struct.pack('<II', 1, 0) * 10000)
        f.seek(size - 8)
        f.write(struct.pack('<Q', blocks))

for kind in ['nothing', 'description', 'entries']:
    # A table whose file with the names of the columns is such a file, and a table whose column is.
    with_holes(kind + '/d/.d', kind)
    with_holes(kind + '/x/x', kind)
    with open(os.path.join(root, kind + '/x/.d'), 'wb') as f:
        f.write(names_of_columns)
EOF

queries="
    SELECT '--- A file of more blocks than are read at once';
    INSERT INTO FUNCTION kdb('$DIR/many', SETTINGS compression_method = 'lz4', compression_block_size = 4096)
        SELECT toInt64(number) AS x FROM numbers(4200000);
    SELECT count(), sum(x), min(x), max(x) FROM kdb('$DIR/many');
    -- The block 8192 begins with the row 4194302.
    SELECT x FROM kdb('$DIR/many') WHERE x IN (0, 4194301, 4194302, 4194303, 4199999) ORDER BY x;
"
for kind in nothing description entries
do
    queries+="
        SELECT '--- The files of 8 GiB with holes: $kind';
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

rm -rf "$DIR"
