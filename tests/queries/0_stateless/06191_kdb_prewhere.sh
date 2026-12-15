#!/usr/bin/env bash

# `PREWHERE` for the tables of kdb+: the columns of the condition are read first, and the other columns are read only
# for the rows that the condition leaves. The filter of a row policy is calculated the same way, before `PREWHERE`.
# The results are compared with the same queries to a table in memory with the same rows.
# What a query reads is seen with `max_bytes_to_read`: the query fails if it reads more.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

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
    CREATE TABLE src (id Int64, k Int64, sym LowCardinality(String), n Nullable(Int64), str String, arr Array(Int64)) ENGINE = Memory;
    INSERT INTO src SELECT number, intDiv(number, 2000), 's' || toString(number % 7), if(number % 5 = 0, NULL, number % 11), toString(number * 7), range(number % 4)
        FROM numbers(20000);
    CREATE TABLE t (id Int64, k Int64, sym LowCardinality(String), n Nullable(Int64), str String, arr Array(Int64)) ENGINE = KDB('$DIR/t');
    INSERT INTO t SELECT * FROM src ORDER BY id;
"

conditions=(
    "k = 3"
    "id BETWEEN 5000 AND 5099"
    "id % 1000 = 7"
    "sym = 's3'"
    "n IS NULL"
    "n = 4"
    "has(arr, 2)"
    "str LIKE '%99'"
    "k = 3 AND sym = 's3' AND str LIKE '%7'"
    "k = 3 OR id < 10"
    "k IN (2, 5) AND NOT has(arr, 1)"
    "id IN (SELECT number * 1000 FROM numbers(5))"
    "k"
    "n"
    "1"
    "0"
    "id < 0"
)

# Usage: compare <table> <PREWHERE or WHERE> [options of the client]
# For every condition: the condition, what the table gives, and if the table in memory gives the same.
function compare()
{
    local result="(count(), sum(id), sum(cityHash64(id, k, sym, ifNull(n, -1), str, arr)))"
    local queries=""
    local condition
    for condition in "${conditions[@]}"
    do
        queries+="SELECT \$\$${condition}\$\$, (SELECT $result FROM $1 $2 ${condition}) AS res, res = (SELECT $result FROM src WHERE ${condition});"
    done
    $CLICKHOUSE_CLIENT --enable_kdb 1 "${@:3}" -q "$queries"
}

# The same, but only the number of the conditions with the same result is shown.
function count_equal()
{
    echo "$(compare "$@" | grep -c -P '\t1$') of ${#conditions[@]}: $*"
}

echo '--- The conditions in PREWHERE: the number of the rows, the sum of a column, the sum of the hashes of the rows, and if it is what a table in memory gives'
compare t PREWHERE

echo '--- The same with other settings, and with the conditions in WHERE that are moved to PREWHERE or not'
count_equal t PREWHERE --enable_multiple_prewhere_read_steps 0
count_equal t PREWHERE --enable_multiple_prewhere_read_steps 1 --max_block_size 1000 --max_threads 1
count_equal t PREWHERE --max_block_size 100 --max_threads 4
count_equal t WHERE --optimize_move_to_prewhere 1
count_equal t WHERE --optimize_move_to_prewhere 0

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- PREWHERE and WHERE together, a column of the condition in the result, a limit';
    SELECT k, count(), sum(length(str)) FROM t PREWHERE k IN (2, 5) WHERE sym = 's1' GROUP BY k ORDER BY k;
    SELECT id, sym, n, str, arr FROM t PREWHERE id % 1000 = 7 WHERE n IS NOT NULL ORDER BY id LIMIT 3;
    SELECT * FROM t PREWHERE str = '70007';
    SELECT count() FROM t PREWHERE k = 3 WHERE k = 4;

    SELECT '--- The table function';
    SELECT count(), sum(id), sum(length(str)) FROM kdb('$DIR/t') PREWHERE k = 3 AND sym = 's3';
    SELECT count(), sum(id), sum(length(str)) FROM kdb('$DIR/t') WHERE k = 3 AND sym = 's3' SETTINGS optimize_move_to_prewhere = 1;

    SELECT '--- A table in one file';
    SELECT count(), sum(x), sum(f), sum(length(s)) FROM kdb('$DIR/flat') PREWHERE x % 10 = 3 AND s = 's3';
    SELECT count(), sum(x), sum(f), sum(length(s)) FROM kdb('$DIR/flat') WHERE x % 10 = 3 AND s = 's3' SETTINGS optimize_move_to_prewhere = 0;
    SELECT x, f, s FROM kdb('$DIR/flat') PREWHERE x IN (5, 2999, 3000) ORDER BY x SETTINGS max_block_size = 100;
    SELECT count() FROM kdb('$DIR/flat') PREWHERE x < 0;
"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- What is read: a column of numbers takes 0.9 MB of 100000 rows, and the column of strings takes 10.8 MB';
    CREATE TABLE wide (id Int64, k Int64, str String) ENGINE = KDB('$DIR/wide');
    INSERT INTO wide SELECT number, intDiv(number, 10000), repeat('x', 100) FROM numbers(100000) ORDER BY number;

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

    CREATE TABLE flat (x Int64, f Float64, s String) ENGINE = KDB('$DIR/flat');
    CREATE ROW POLICY small_x ON flat USING x < 10 TO ALL;
    SELECT count(), sum(x) FROM flat;
    SELECT count() FROM flat PREWHERE throwIf(x >= 10) = 0;
    SELECT x FROM flat PREWHERE s = 's3';
    DROP ROW POLICY small_x ON flat;
    SELECT count(), sum(x) FROM flat;

    SELECT '--- A partitioned table: the conditions of PREWHERE choose the partitions';
    CREATE TABLE trade (date Date32, id Int64, sym LowCardinality(String), price Float64) ENGINE = KDB('$DIR/db', 'trade') PARTITION BY date;
    INSERT INTO trade SELECT toDate32('2024-01-01') + intDiv(number, 10000), number, 's' || toString(number % 3), number / 10 FROM numbers(30000) ORDER BY number;
    SELECT count(), sum(id) FROM trade PREWHERE date = '2024-01-02' SETTINGS max_rows_to_read = 10000;
    SELECT count(), sum(id) FROM trade PREWHERE date >= '2024-01-02' AND sym = 's1' SETTINGS max_rows_to_read = 20000;
    SELECT count(), sum(id) FROM trade PREWHERE date >= '2024-01-02' AND sym = 's1' SETTINGS max_rows_to_read = 19999; -- { serverError TOO_MANY_ROWS }
    SELECT date, count(), sum(id) FROM trade PREWHERE id % 3 = 0 AND date != '2024-01-02' GROUP BY date ORDER BY date;
    SELECT date, sym, price FROM trade PREWHERE id = 20001;
    SELECT date, count() FROM trade PREWHERE toDayOfMonth(date) + id % 2 = 3 WHERE sym != 's0' GROUP BY date ORDER BY date;

    SELECT '--- A table with a key: the conditions of PREWHERE choose the rows, and PREWHERE is calculated for the rows that are chosen';
    CREATE TABLE sorted (id Int64, v Int64, str String) ENGINE = KDB('$DIR/sorted') ORDER BY id;
    INSERT INTO sorted SELECT number, number % 7, toString(number) FROM numbers(100000) ORDER BY number;
    SELECT count(), sum(v), sum(length(str)) FROM sorted PREWHERE id BETWEEN 50000 AND 50099 SETTINGS max_rows_to_read = 10000, max_threads = 1;
    SELECT count(), sum(v), sum(length(str)) FROM sorted PREWHERE id BETWEEN 50000 AND 50099 AND v = 3 SETTINGS max_rows_to_read = 10000, max_threads = 1;
    SELECT count(), sum(id), sum(length(str)) FROM sorted PREWHERE id IN (100, 30000, 70000) AND v != 0 SETTINGS max_rows_to_read = 30000, max_threads = 1;
    SELECT count(), sum(id), sum(length(str)) FROM sorted PREWHERE id IN (100, 30000, 70000) WHERE v != 0 SETTINGS max_rows_to_read = 30000, max_threads = 1;
    SELECT count() FROM sorted PREWHERE id BETWEEN 50000 AND 50099 SETTINGS max_rows_to_read = 10000, max_threads = 1, use_kdb_sort_order = 0; -- { serverError TOO_MANY_ROWS }

    CREATE TABLE ts (id Int64, k Int64, sym LowCardinality(String), n Nullable(Int64), str String, arr Array(Int64)) ENGINE = KDB('$DIR/ts') ORDER BY (k, id);
    INSERT INTO ts SELECT * FROM src ORDER BY k, id;
"

count_equal ts PREWHERE
count_equal ts PREWHERE --max_block_size 1000 --max_threads 1 --enable_multiple_prewhere_read_steps 1
count_equal ts WHERE --optimize_move_to_prewhere 1
count_equal ts PREWHERE --use_kdb_sort_order 0

# The files of all columns of a query are opened in every part that is read, and only their rows are read as they are needed.
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "INSERT INTO FUNCTION kdb('$DIR/whole') SELECT number AS id, number % 10 AS k, number AS v FROM numbers(1000) ORDER BY number"
cp -r "$DIR/whole" "$DIR/garbage"
echo -n "garbage" > "$DIR/garbage/k"
cp -r "$DIR/whole" "$DIR/absent"
rm "$DIR/absent/k"
# A table with a column of symbols whose list of symbols is not there.
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "INSERT INTO FUNCTION kdb('$DIR/nosym/t') SELECT number AS id, toLowCardinality('s' || toString(number % 3)) AS s FROM numbers(1000) ORDER BY number"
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
