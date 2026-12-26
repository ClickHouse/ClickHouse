#!/usr/bin/env bash

# A query loads the list of symbols of a kdb+ database once, and an `INSERT` or kdb+ can append symbols to the file
# while the query reads a partitioned table: the rows of the partitions that the query opens after that refer to them.
#
# The queries are stopped in the middle of the first partition without waiting for a time: `clickhouse-local` writes
# the result to a pipe that nobody reads, and the rows of the first partition (4 MiB, read by one row) are many times
# larger than what is on the way to the pipe (a query stops when 7 of the 64 rows are read).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

# A table that ClickHouse writes: a column of symbols is positions in the list of the database.
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY date
    SELECT toDate32('2024-01-01') AS date, toLowCardinality('A') AS sym, number AS x, repeat('p', 65536) AS payload FROM numbers(64)
    UNION ALL
    SELECT toDate32('2024-01-02'), toLowCardinality('A'), 1000, 'q';
"

# A table as kdb+ before 3.6 writes it: a column of lists of symbols is one serialized list, its items are positions as well.
# With the argument `append` it does what kdb+ does to append a row: a symbol to the list, then the row to every column.
function write_table_with_lists()
{
    python3 - "$DIR/db" "$1" <<'EOF'
import os
import struct
import sys

root = sys.argv[1]

def write(path, data):
    path = os.path.join(root, path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'wb') as f:
        f.write(data)

def symbols(names):
    return b'\x0b\x00' + struct.pack('<i', len(names)) + b''.join(n.encode() + b'\0' for n in names)

def general(items):
    return b'\x00\x00' + struct.pack('<i', len(items)) + b''.join(items)

def enumeration(domain, positions):
    return bytes([20]) + domain.encode() + b'\0\0' + struct.pack('<i', len(positions)) + struct.pack('<%di' % len(positions), *positions)

def serialized(obj):
    return b'\xff\x01' + obj

def longs(items):
    return b'\xfe\x20\x07\x00\x00\x00\x00\x00' + struct.pack('<q', len(items)) + struct.pack('<%dq' % len(items), *items)

def table(partition, lists):
    write(partition + '/lists/.d', serialized(symbols(['x', 'l'])))
    write(partition + '/lists/l', serialized(general([enumeration('sym', positions) for positions in lists])))
    # The first column tells the number of the rows, so it is written last.
    write(partition + '/lists/x', longs([1000 * (i + 1) for i in range(len(lists))]))

if sys.argv[2] == 'create':
    # 16384 symbols in a row: 64 KiB of text.
    table('2024.01.01', [[0] * 16384] * 64)
    table('2024.01.02', [[0]])
else:
    with open(os.path.join(root, 'sym'), 'ab') as f:
        f.write(b'C\0')
    table('2024.01.02', [[0], [0, 2]])
EOF
}

write_table_with_lists create

mkfifo "$DIR/result_of_t" "$DIR/result_of_lists"
$CLICKHOUSE_LOCAL --enable_kdb 1 --max_threads 1 --max_block_size 1 -q "
    SELECT date, sym, x, payload FROM kdb('$DIR/db', 't') FORMAT TSV
" > "$DIR/result_of_t" &
pid_of_t=$!
$CLICKHOUSE_LOCAL --enable_kdb 1 --max_threads 1 --max_block_size 1 -q "
    SELECT date, arrayDistinct(l), x, l FROM kdb('$DIR/db', 'lists') FORMAT TSV
" > "$DIR/result_of_lists" &
pid_of_lists=$!

# The first byte of a result: the query has read rows of the first partition, and the list of symbols with them.
# The shell chooses the descriptors: the descriptor 3 is the trace of the test (see `shell_config.sh`).
exec {fd_of_t}< "$DIR/result_of_t"
exec {fd_of_lists}< "$DIR/result_of_lists"
first_byte_of_t=$(dd bs=1 count=1 <&"$fd_of_t" 2>/dev/null)
first_byte_of_lists=$(dd bs=1 count=1 <&"$fd_of_lists" 2>/dev/null)

# The second partition of every table gets a row with a symbol that the list did not have: `B`, then `C`.
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY date
    SELECT toDate32('2024-01-02') AS date, toLowCardinality('B') AS sym, 2000 AS x, 'q' AS payload;
"
write_table_with_lists append

# The partition, the symbols, the number of the rows and the sum of `x`.
function summary()
{
    awk -F'\t' '
        { key = $1 "\t" $2; rows[key] += 1; sum[key] += $3 }
        END { for (key in rows) print key "\t" rows[key] "\t" sum[key] }' | LC_ALL=C sort
}

echo '--- The query that was reading the table of ClickHouse'
{ printf '%s' "$first_byte_of_t"; cat <&"$fd_of_t"; } | summary
exec {fd_of_t}<&-
wait "$pid_of_t" && echo 'It is done'

echo '--- The query that was reading the table with a serialized list'
{ printf '%s' "$first_byte_of_lists"; cat <&"$fd_of_lists"; } | summary
exec {fd_of_lists}<&-
wait "$pid_of_lists" && echo 'It is done'

echo '--- The next queries'
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT date, sym, count(), sum(x) FROM kdb('$DIR/db', 't') GROUP BY ALL ORDER BY ALL;
    SELECT date, arrayDistinct(l) AS symbols, count(), sum(x) FROM kdb('$DIR/db', 'lists') GROUP BY ALL ORDER BY ALL;
"

rm -rf "$DIR"
