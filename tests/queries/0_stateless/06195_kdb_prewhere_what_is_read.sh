#!/usr/bin/env bash

# What a query with `PREWHERE` reads from a table of kdb+: the columns of the condition are read first, and the other
# columns are read only for the rows that the condition leaves. The filter of a row policy is calculated the same way,
# before `PREWHERE`. A table in one file is read as a whole. What is wrong with the file of a column fails the query,
# wherever its conditions are calculated.
# What a query reads is seen with `max_bytes_to_read`: the query fails if it reads more.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# This test tells what the queries read (`max_rows_to_read` and the like). The query condition cache leaves less to read
# for a condition that a query before has calculated, once the files of a table are not new: it has a test of its own.
CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --use_query_condition_cache 0"

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

# A table in one file, as kdb+ serializes it: it is read as a whole, and `PREWHERE` is calculated for the rows that were read.
python3 - "$DIR" <<'EOF'
import os
import struct
import sys

def pack(fmt, items):
    return struct.pack('<%d%s' % (len(items), fmt), *items)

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

rows = 3000
columns = [
    vector(7, 'q', list(range(rows))),
    vector(9, 'd', [i / 2 for i in range(rows)]),
    general([chars('s%d' % (i % 7)) for i in range(rows)]),
]
with open(os.path.join(sys.argv[1], 'flat'), 'wb') as f:
    f.write(b'\xff\x01' + table(['x', 'f', 's'], columns))
EOF

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    CREATE TABLE wide (id Int64, k Int64, str String) ENGINE = KDB('$DIR/wide');
    INSERT INTO wide SELECT number, intDiv(number, 10000), repeat('x', 100) FROM numbers(100000) ORDER BY number;
    CREATE TABLE flat (x Int64, f Float64, s String) ENGINE = KDB('$DIR/flat');
    INSERT INTO FUNCTION kdb('$DIR/whole') SELECT number AS id, number % 10 AS k, number AS v FROM numbers(1000) ORDER BY number;
    INSERT INTO FUNCTION kdb('$DIR/nosym/t') SELECT number AS id, toLowCardinality('s' || toString(number % 3)) AS s FROM numbers(1000) ORDER BY number;

    SELECT '--- What is read: a column of numbers takes 0.9 MB of 100000 rows, and the column of strings takes 10.8 MB';

    -- The strings of 10000 rows that are together.
    SELECT count(), sum(length(str)) FROM wide PREWHERE k = 3 SETTINGS max_bytes_to_read = 3000000;
    SELECT count(), sum(length(str)) FROM wide WHERE k = 3 SETTINGS max_bytes_to_read = 3000000, optimize_move_to_prewhere = 1;
    SELECT count(), sum(length(str)) FROM wide WHERE k = 3 SETTINGS max_bytes_to_read = 3000000, optimize_move_to_prewhere = 0; -- { serverError TOO_MANY_BYTES }
    -- The strings of 100 rows that are far from each other: every one is read alone.
    SELECT count(), sum(length(str)) FROM wide PREWHERE id % 1000 = 7 SETTINGS max_bytes_to_read = 1000000;
    -- The rows that are close to each other are read together with what is between them.
    SELECT count(), sum(length(str)) FROM wide PREWHERE id % 100 = 7 SETTINGS max_bytes_to_read = 1000000; -- { serverError TOO_MANY_BYTES }
    SELECT count(), sum(length(str)) FROM wide PREWHERE id % 100 = 7;
    -- No rows are left: the strings are not read.
    SELECT count(), sum(length(str)) FROM wide PREWHERE id < 0 SETTINGS max_bytes_to_read = 1000000;
    -- A condition on the strings is calculated for the rows that the conditions on the numbers left.
    SELECT count() FROM wide PREWHERE k = 3 AND str LIKE '%x' AND id % 2 = 0 SETTINGS max_bytes_to_read = 3000000, enable_multiple_prewhere_read_steps = 1;
    SELECT count() FROM wide PREWHERE k = 3 AND str LIKE '%x' AND id % 2 = 0 SETTINGS max_bytes_to_read = 3000000, enable_multiple_prewhere_read_steps = 0; -- { serverError TOO_MANY_BYTES }
    SELECT count() FROM wide WHERE k = 3 AND str LIKE '%x' AND id % 2 = 0
        SETTINGS max_bytes_to_read = 3000000, enable_multiple_prewhere_read_steps = 1, optimize_move_to_prewhere = 1;
    -- The rows that a query looked at are its rows, also when none of them is left.
    SELECT count() FROM wide PREWHERE id < 0 SETTINGS max_rows_to_read = 50000; -- { serverError TOO_MANY_ROWS }

    SELECT '--- A table in one file';
    SELECT count(), sum(x), sum(f), sum(length(s)) FROM kdb('$DIR/flat') PREWHERE x % 10 = 3 AND s = 's3';
    SELECT count(), sum(x), sum(f), sum(length(s)) FROM kdb('$DIR/flat') WHERE x % 10 = 3 AND s = 's3' SETTINGS optimize_move_to_prewhere = 0;
    SELECT x, f, s FROM kdb('$DIR/flat') PREWHERE x IN (5, 2999, 3000) ORDER BY x SETTINGS max_block_size = 100;
    SELECT count() FROM kdb('$DIR/flat') PREWHERE x < 0;

    SELECT '--- A row policy: its filter is calculated first, and the other columns are read for the rows that it leaves';
    CREATE ROW POLICY only_k3 ON wide USING k = 3 TO ALL;
    SELECT count() FROM wide;
    SELECT count(), sum(length(str)) FROM wide SETTINGS max_bytes_to_read = 3000000;
    SELECT count(), sum(id) FROM wide PREWHERE id % 2 = 0 SETTINGS max_bytes_to_read = 3000000;
    -- The conditions of a query are not calculated for the rows that the policy hides.
    SELECT count() FROM wide PREWHERE throwIf(k != 3) = 0;
    SELECT count() FROM wide WHERE throwIf(k != 3) = 0 SETTINGS optimize_move_to_prewhere = 1;
    SELECT count() FROM wide WHERE throwIf(k != 3) = 0 SETTINGS optimize_move_to_prewhere = 0;
    -- A condition of the query on the rows that the policy leaves: the strings of five rows are read if it is moved to PREWHERE.
    SELECT count(), sum(length(str)) FROM wide WHERE id % 2000 = 7 SETTINGS max_bytes_to_read = 1100000, optimize_move_to_prewhere = 1;
    SELECT count(), sum(length(str)) FROM wide WHERE id % 2000 = 7 SETTINGS max_bytes_to_read = 1100000, optimize_move_to_prewhere = 0; -- { serverError TOO_MANY_BYTES }
    DROP ROW POLICY only_k3 ON wide;
    SELECT count() FROM wide;

    CREATE ROW POLICY small_x ON flat USING x < 10 TO ALL;
    SELECT count(), sum(x) FROM flat;
    SELECT count() FROM flat PREWHERE throwIf(x >= 10) = 0;
    SELECT x FROM flat PREWHERE s = 's3';
    DROP ROW POLICY small_x ON flat;
    SELECT count(), sum(x) FROM flat;
"

# The files of all columns of a query are opened in every part that is read, and only their rows are read as they are needed.
cp -r "$DIR/whole" "$DIR/garbage"
echo -n "garbage" > "$DIR/garbage/k"
cp -r "$DIR/whole" "$DIR/absent"
rm "$DIR/absent/k"
# A table with a column of symbols whose list of symbols is not there.
rm "$DIR/nosym/sym"
cp -r "$DIR/whole" "$DIR/short"
python3 - "$DIR/short/k" <<'EOF'
import struct
import sys

# The last row is removed: from the values and from the number of the rows in the header.
with open(sys.argv[1], 'rb') as f:
    data = f.read()
rows = struct.unpack_from('<q', data, 8)[0]
with open(sys.argv[1], 'wb') as f:
    f.write(data[:8] + struct.pack('<q', rows - 1) + data[16:-8])
EOF

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- What is wrong with the file of a column fails the query, whatever rows pass the conditions and wherever they are calculated';
    SELECT sum(k) FROM kdb('$DIR/whole') PREWHERE id < 10;
    -- The tables are declared with their columns: the table function looks at the files of all columns to tell what they are.
    CREATE TABLE garbage (id Int64, k Int64, v Int64) ENGINE = KDB('$DIR/garbage');
    CREATE TABLE short (id Int64, k Int64, v Int64) ENGINE = KDB('$DIR/short');
    CREATE TABLE absent (id Int64, k Int64, v Int64) ENGINE = KDB('$DIR/absent');
    SELECT sum(k) FROM garbage PREWHERE id < 0; -- { serverError INCORRECT_DATA }
    SELECT sum(k) FROM garbage WHERE id < 0 SETTINGS optimize_move_to_prewhere = 1; -- { serverError INCORRECT_DATA }
    SELECT sum(k) FROM garbage WHERE id < 0 SETTINGS optimize_move_to_prewhere = 0; -- { serverError INCORRECT_DATA }
    SELECT sum(k) FROM short PREWHERE id < 10; -- { serverError INCORRECT_DATA }
    SELECT sum(k) FROM short WHERE id < 10 SETTINGS optimize_move_to_prewhere = 1; -- { serverError INCORRECT_DATA }
    SELECT sum(k) FROM short WHERE id < 10 SETTINGS optimize_move_to_prewhere = 0; -- { serverError INCORRECT_DATA }
    SELECT sum(k) FROM kdb('$DIR/short') PREWHERE id < 10; -- { serverError INCORRECT_DATA }
    SELECT sum(k) FROM absent PREWHERE id < 0; -- { serverError FILE_DOESNT_EXIST }
    SELECT sum(k) FROM absent WHERE id < 0 SETTINGS optimize_move_to_prewhere = 1; -- { serverError FILE_DOESNT_EXIST }
    SELECT sum(k) FROM absent WHERE id < 0 SETTINGS optimize_move_to_prewhere = 0; -- { serverError FILE_DOESNT_EXIST }
    SELECT max(s) FROM kdb('$DIR/nosym/t') PREWHERE id < 0; -- { serverError FILE_DOESNT_EXIST }
    SELECT max(s) FROM kdb('$DIR/nosym/t') WHERE id < 0 SETTINGS optimize_move_to_prewhere = 1; -- { serverError FILE_DOESNT_EXIST }
    SELECT max(s) FROM kdb('$DIR/nosym/t') WHERE id < 0 SETTINGS optimize_move_to_prewhere = 0; -- { serverError FILE_DOESNT_EXIST }
    -- The columns that a query does not ask for are not looked at.
    SELECT count(), sum(id) FROM kdb('$DIR/nosym/t') PREWHERE id < 10;
    SELECT count(), sum(v) FROM garbage PREWHERE id < 10;
    SELECT count(), sum(v) FROM short PREWHERE id < 10;
    SELECT count(), sum(v) FROM absent PREWHERE id < 10;
"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE absent;
    DROP TABLE flat;
    DROP TABLE garbage;
    DROP TABLE short;
    DROP TABLE wide;
"

rm -rf "$DIR"
