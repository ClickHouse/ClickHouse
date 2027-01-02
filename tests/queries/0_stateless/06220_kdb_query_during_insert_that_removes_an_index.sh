#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# Tag no-parallel: the fail points are global for the server, and a query of another test to a kdb+ table would hit them.
# Tag no-fasttest: the Fast test build has no fail points.

# An `INSERT` into a kdb+ table removes the index that the attribute `p#` or `u#` of a column has after the rows,
# and the attribute itself, and writes the new rows in place of the index. A query that looks at the table at any moment
# of that sees the rows as they were before the `INSERT` or as they are after it, and never the bytes of the index as rows:
# - a query that has opened the file of the first column before the `INSERT` and reads its header after it
#   does not count the rows by the size that the file had with the index;
# - a query in the middle of the `INSERT`, when the other columns have the new rows and the first one does not,
#   does not find the number of the rows with the new ones in the header of the first column, which still has the index.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

READER_FAILPOINT=kdb_pause_before_header_of_column_is_read
WRITER_FAILPOINT=kdb_pause_before_first_column_is_appended

# The fail points do not stay for the other tests, whatever happens here.
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $READER_FAILPOINT; SYSTEM DISABLE FAILPOINT $WRITER_FAILPOINT"' EXIT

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

def longs(items):
    return struct.pack('<%dq' % len(items), *items)

def names_of_columns(names):
    return b'\xff\x01\x0b\x00' + struct.pack('<i', len(names)) + b''.join(n.encode() + b'\0' for n in names)

# A file of a column of longs: the type, the attribute and the number of rows in 16 bytes, then the values.
def column(items, attribute=0):
    return b'\xfe\x20' + bytes([7, attribute]) + b'\0\0\0\0' + struct.pack('<q', len(items)) + longs(items)

# What stands for the hash table of an index: its bytes are not looked at, and as rows they would be this number.
hash_table = b'\x5a' * 96

# What kdb+ writes after the values of a column with the attribute p#: the values of the groups as a list with the attribute u#,
# the hash table of that list, and, at the end of the file, a list of longs: the first row of every group and the number of the rows.
def parted_index(values, starts):
    return bytes([0, 0, 7, 2, 0, 0, 0, 0]) + struct.pack('<q', len(values)) + longs(values) \
        + hash_table \
        + bytes([0, 0, 7, 0, 0, 0, 0, 0]) + struct.pack('<q', len(starts)) + longs(starts)

# Three tables whose first column has the values 1, 1, 2 with the attribute p# (3), and one with the values 1, 2, 3
# and the attribute u# (2), whose index is a hash table.
for table in ('counted', 'read', 'parted'):
    write(table + '/.d', names_of_columns(['k', 'v']))
    write(table + '/k', column([1, 1, 2], attribute=3) + parted_index([1, 2], [0, 2, 3]))
    write(table + '/v', column([10, 20, 30]))

write('unique/.d', names_of_columns(['k', 'v']))
write('unique/k', column([1, 2, 3], attribute=2) + hash_table)
write('unique/v', column([10, 20, 30]))
EOF

function wait_for_pause()
{
    timeout 120 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $1 PAUSE" || echo "No query has got to the fail point $1"
}

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    CREATE TABLE counted (k Int64, v Int64) ENGINE = KDB('$DIR/counted');
    CREATE TABLE read (k Int64, v Int64) ENGINE = KDB('$DIR/read');
    CREATE TABLE parted (k Int64, v Int64) ENGINE = KDB('$DIR/parted');
    CREATE TABLE unique (k Int64, v Int64) ENGINE = KDB('$DIR/unique');
    SELECT 'before', (SELECT count() FROM counted), (SELECT count() FROM read), (SELECT count() FROM parted), (SELECT count() FROM unique);
"

echo '--- A query opens a file, an INSERT removes the index, the query reads the header'
for table in counted read
do
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $READER_FAILPOINT"
    if [ "$table" == counted ]
    then
        $CLICKHOUSE_CLIENT --enable_kdb 1 -q "SELECT 'the query that waited', count() FROM counted" &
    else
        $CLICKHOUSE_CLIENT --enable_kdb 1 -q "SELECT 'the query that waited', k, v FROM read ORDER BY v" &
    fi
    wait_for_pause $READER_FAILPOINT
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "INSERT INTO $table VALUES (3, 40)"
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $READER_FAILPOINT"
    wait
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "SELECT 'after', count(), groupArray(k), groupArray(v) FROM (SELECT k, v FROM $table ORDER BY v)"
done

echo '--- A query in the middle of an INSERT: the other columns have the new rows, the first one does not'
for table in unique parted
do
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $WRITER_FAILPOINT"
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "INSERT INTO $table VALUES (4, 40)" &
    wait_for_pause $WRITER_FAILPOINT
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "
        SELECT '$table, in the middle', count() FROM $table;
        SELECT '$table, in the middle', count(), groupArray(k), groupArray(v) FROM (SELECT k, v FROM $table ORDER BY v);
    "
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $WRITER_FAILPOINT"
    wait
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "SELECT '$table, after', count(), groupArray(k), groupArray(v) FROM (SELECT k, v FROM $table ORDER BY v)"
done

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE counted;
    DROP TABLE parted;
    DROP TABLE read;
    DROP TABLE unique;
"

rm -rf "$DIR"
