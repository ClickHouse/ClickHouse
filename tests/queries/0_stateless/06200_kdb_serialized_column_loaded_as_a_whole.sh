#!/usr/bin/env bash

# A column that is stored as one serialized object is loaded as a whole, as the documentation tells: such a file does not
# tell where its rows are. So a query needs the memory for the file if it reads the column, whatever rows `PREWHERE` leaves,
# and every query needs it if the column is the first one, which tells the number of the rows.
#
# The serialized columns here are 2 GiB of holes, and the queries have a limit of memory of 1 GB: a query that loads
# such a file is refused before anything is read, and a query that does not need the file is done.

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
# With the header, the values of 8 bytes take 2 GiB.
MANY = (1 << 28) - 1

def write(path, data, size=None):
    path = os.path.join(root, path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'wb') as f:
        f.write(data)
        if size is not None:
            f.truncate(size)

def names_of_columns(names):
    return b'\xff\x01\x0b\x00' + struct.pack('<i', len(names)) + b''.join(n.encode() + b'\0' for n in names)

# A vector of longs as a serialized object: the type, the attribute, the number of the values, the values.
def serialized_longs(count, values=()):
    return b'\xff\x01\x07\x00' + struct.pack('<i', count) + struct.pack('<%dq' % len(values), *values)

# A vector of longs as kdb+ writes a column of them.
def vector_of_longs(count, values=()):
    return b'\xfe\x20\x07\x00\x00\x00\x00\x00' + struct.pack('<q', count) + struct.pack('<%dq' % len(values), *values)

# The serialized column is the first one.
write('first/.d', names_of_columns(['big', 'id']))
write('first/big', serialized_longs(MANY), 8 + 8 * MANY)
write('first/id', vector_of_longs(MANY), 16 + 8 * MANY)

# The serialized column is not the first one. It has more rows than the table has.
write('second/.d', names_of_columns(['id', 'big']))
write('second/id', vector_of_longs(3, [0, 1, 2]))
write('second/big', serialized_longs(MANY), 8 + 8 * MANY)

# The same table with a column that fits into the memory.
write('small/.d', names_of_columns(['big', 'id']))
write('small/big', serialized_longs(3, [10, 20, 30]))
write('small/id', vector_of_longs(3, [0, 1, 2]))
EOF

$CLICKHOUSE_CLIENT --enable_kdb 1 --max_memory_usage 1000000000 -q "
    SELECT '--- The first column: every query loads it to tell the number of the rows';
    CREATE TABLE first_only_id (id Int64) ENGINE = KDB('$DIR/first');
    SELECT count() FROM first_only_id; -- { serverError MEMORY_LIMIT_EXCEEDED }
    SELECT id FROM first_only_id LIMIT 1; -- { serverError MEMORY_LIMIT_EXCEEDED }

    SELECT '--- Not the first column: the queries that do not read it are done';
    CREATE TABLE second (id Int64, big Int64) ENGINE = KDB('$DIR/second');
    SELECT count() FROM second;
    SELECT id FROM second ORDER BY id;
    SELECT id FROM second PREWHERE id = 1;

    SELECT '--- A query that reads it loads all of it, also for one row that PREWHERE leaves';
    SELECT big FROM second PREWHERE id = 1; -- { serverError MEMORY_LIMIT_EXCEEDED }
    SELECT id FROM second WHERE big = 0; -- { serverError MEMORY_LIMIT_EXCEEDED }

    SELECT '--- The table function loads it to find the type of the column';
    SELECT count() FROM kdb('$DIR/second'); -- { serverError MEMORY_LIMIT_EXCEEDED }

    SELECT '--- A column that fits into the memory';
    SELECT count() FROM kdb('$DIR/small');
    SELECT * FROM kdb('$DIR/small') ORDER BY id;
    SELECT big FROM kdb('$DIR/small') PREWHERE id = 1;
    SELECT id FROM kdb('$DIR/small') PREWHERE big >= 20 ORDER BY id;
"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE first_only_id;
    DROP TABLE second;
"

rm -rf "$DIR"
