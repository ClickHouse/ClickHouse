#!/usr/bin/env bash

# The attributes of the files that kdb+ writes: `s#` (the values are sorted) and `p#` (equal values are together, and the file
# has where every group of them begins). The queries read only the rows that their conditions can hold for.
# The files are made here byte by byte. What a query reads is seen with `max_rows_to_read`: the query fails if it reads more.
# The queries read in one thread, apart from the ones that are about several threads: a thread of a query costs more than its rows.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# This test tells what the queries read (`max_rows_to_read` and the like). The query condition cache leaves less to read
# for a condition that a query before has calculated, once the files of a table are not new: it has a test of its own.
CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --use_query_condition_cache 0"

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

python3 - "$DIR" <<'EOF'
import os
import struct
import sys

root = sys.argv[1]
NULL_LONG = -2**63
NULL_INT = -2**31
NAN = float('nan')

def write(path, data):
    path = os.path.join(root, path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'wb') as f:
        f.write(data)

def pack(fmt, items):
    return struct.pack('<%d%s' % (len(items), fmt), *items)

def symbols(names):
    return b'\xff\x01\x0b\x00' + struct.pack('<i', len(names)) + b''.join(n.encode() + b'\0' for n in names)

# A file of a column: the type, the attribute and the number of rows in 16 bytes, then the values.
def column(type, fmt, items, attribute=0):
    return b'\xfe\x20' + bytes([type, attribute]) + b'\0\0\0\0' + struct.pack('<q', len(items)) + pack(fmt, items)

# An enumeration of kdb+ 3.6 and newer: a page with the name of the list of symbols, positions of 8 bytes.
def enumeration(domain, positions, attribute=0):
    page = bytearray(4096)
    page[0:2] = b'\xfd\x20'
    page[16:16 + len(domain)] = domain.encode()
    page[4080:4084] = bytes([0xfd, 0, 20, attribute])
    struct.pack_into('<q', page, 4088, len(positions))
    return bytes(page) + pack('q', positions)

# An enumeration of kdb+ before 3.6: the name of the list of symbols in the header, positions of 4 bytes.
def old_enumeration(domain, positions, attribute=0):
    header = bytearray(24)
    header[0] = 0xfe
    header[1:1 + len(domain)] = domain.encode()
    header[11] = attribute
    struct.pack_into('<q', header, 16, len(positions))
    return bytes(header) + pack('i', positions)

# What kdb+ writes after the values of a column with the attribute p#: zeros up to a multiple of 8 bytes (and 8 more of them
# in the format of kdb+ 3.6), the values of the groups as a list with the attribute u#, the hash table of that list,
# and, at the end of the file, a list of longs: the first row of every group and the number of the rows.
def parted_index(size_of_rows, type, fmt, values, sizes, new_format=False, hash_table=b'\x5a' * 96, starts=None):
    if starts is None:
        starts = [sum(sizes[:i]) for i in range(len(sizes) + 1)]
    return b'\0' * (-size_of_rows % 8 + (8 if new_format else 0)) \
        + bytes([0, 0, type, 2, 0, 0, 0, 0]) + struct.pack('<q', len(values)) + pack(fmt, values) \
        + hash_table \
        + bytes([0, 0, 7, 0, 0, 0, 0, 0]) + struct.pack('<q', len(starts)) + pack('q', starts)

def repeat(values, sizes):
    return [value for value, size in zip(values, sizes) for _ in range(size)]

# The order of the symbols in the list is not the order of their text.
names = ['ZZZ', 'AAA', 'MMM', 'CCC', 'KKK', 'BBB']
write('db/sym', symbols(names))

# p# on an enumeration: six groups of 10000 rows, in no order. In every group, `seq` is sorted.
groups = [names.index(name) for name in ['MMM', 'AAA', 'ZZZ', 'CCC', 'KKK', 'BBB']]
sizes = [10000] * 6
write('db/trades/.d', symbols(['sym', 'seq', 'id']))
write('db/trades/sym', enumeration('sym', repeat(groups, sizes), attribute=3)
    + parted_index(8 * 60000, 20, 'q', groups, sizes, new_format=True))
write('db/trades/seq', column(7, 'q', [2 * i for i in range(10000)] * 6))
write('db/trades/id', column(7, 'q', range(60000)))

# The same in the format of kdb+ before 3.6. The number of rows is odd, so the index is 4 bytes after the rows.
groups = [names.index(name) for name in ['CCC', 'ZZZ', 'AAA']]
sizes = [9001, 12000, 9000]
write('db/old/.d', symbols(['sym', 'id']))
write('db/old/sym', old_enumeration('sym', repeat(groups, sizes), attribute=3) + parted_index(4 * 30001, 20, 'i', groups, sizes))
write('db/old/id', column(7, 'q', range(30001)))

# A database with a partition for every date, as kdb+ keeps the data of a day: p# on the symbols of every partition.
for date, group_names, sizes in [('2024.01.02', ['AAA', 'CCC'], [9000, 9000]), ('2024.01.03', ['CCC', 'BBB', 'AAA'], [10000, 500, 12000])]:
    groups = [names.index(name) for name in group_names]
    write('db/%s/quotes/.d' % date, symbols(['sym', 'id']))
    write('db/%s/quotes/sym' % date, enumeration('sym', repeat(groups, sizes), attribute=3)
        + parted_index(8 * sum(sizes), 20, 'q', groups, sizes, new_format=True))
    write('db/%s/quotes/id' % date, column(7, 'q', range(sum(sizes))))

# p# on a column of long. One of the groups is of nulls.
values = [50, NULL_LONG, 10, 30]
sizes = [15000] * 4
write('db/longs/.d', symbols(['k', 'id']))
write('db/longs/k', column(7, 'q', repeat(values, sizes), attribute=3) + parted_index(8 * 60000, 7, 'q', values, sizes))
write('db/longs/id', column(7, 'q', range(60000)))

# p# on a column of int, with an odd number of rows.
values = [7, -3, NULL_INT, 100]
sizes = [5001, 5000, 5000, 5000]
write('db/ints/.d', symbols(['k', 'id']))
write('db/ints/k', column(6, 'i', repeat(values, sizes), attribute=3) + parted_index(4 * 20001, 6, 'i', values, sizes, hash_table=b''))
write('db/ints/id', column(7, 'q', range(20001)))

# p# on a column of long with a large group and two small ones. In every group, `seq` is sorted.
values = [5, 2, 9]
sizes = [20000, 300, 400]
write('db/mixed/.d', symbols(['k', 'seq', 'id']))
write('db/mixed/k', column(7, 'q', repeat(values, sizes), attribute=3) + parted_index(8 * 20700, 7, 'q', values, sizes))
write('db/mixed/seq', column(7, 'q', list(range(20000)) + list(range(1000, 1300)) + list(range(400))))
write('db/mixed/id', column(7, 'q', range(20700)))

# p# on a column with many groups of a few rows, in no order of their values.
values = [(7 * i) % 300 for i in range(300)]
sizes = [400] * 300
write('db/many/.d', symbols(['k', 'id']))
write('db/many/k', column(7, 'q', repeat(values, sizes), attribute=3) + parted_index(8 * 120000, 7, 'q', values, sizes))
write('db/many/id', column(7, 'q', range(120000)))

# s# on columns of several types. The nulls are the first rows, and the symbols are in the order of their text.
rows = 60000
sorted_names = [NULL_LONG] + [names.index(name) for name in ['AAA', 'BBB', 'CCC', 'KKK', 'MMM', 'ZZZ']]
write('db/sorted/.d', symbols(['sym', 'k', 'f', 'd', 'id']))
write('db/sorted/sym', enumeration('sym', repeat(sorted_names, [5000, 10000, 15000, 10000, 5000, 5000, 10000]), attribute=1))
write('db/sorted/k', column(7, 'q', [NULL_LONG] * 1000 + [3 * (i - 1000) for i in range(1000, rows)], attribute=1))
write('db/sorted/f', column(9, 'd', [NAN] * 500 + [(i - 500) / 4 for i in range(500, rows)], attribute=1))
# A date is the number of days since 2000-01-01, and 8766 is 2024-01-01.
write('db/sorted/d', column(14, 'i', [NULL_INT] * 100 + [8766 + (i - 100) // 100 for i in range(100, rows)], attribute=1))
write('db/sorted/id', column(7, 'q', range(rows)))

# s# on a column that is not sorted.
write('db/unsorted/.d', symbols(['k', 'id']))
write('db/unsorted/k', column(7, 'q', list(range(30000, 60000)) + list(range(30000)), attribute=1))
write('db/unsorted/id', column(7, 'q', range(60000)))

# p# on columns without the index that kdb+ writes: no index, an index that is not of all rows,
# and an index of all rows whose groups are not one after another.
values = [50, 10]
sizes = [15000] * 2
write('db/cut/.d', symbols(['k', 'id']))
write('db/cut/k', column(7, 'q', repeat(values, sizes), attribute=3))
write('db/cut/id', column(7, 'q', range(30000)))
write('db/wrong/.d', symbols(['k', 'id']))
write('db/wrong/k', column(7, 'q', repeat(values, sizes), attribute=3) + parted_index(8 * 30000, 7, 'q', values, [15000, 14999]))
write('db/wrong/id', column(7, 'q', range(30000)))
write('db/disorder/.d', symbols(['k', 'id']))
write('db/disorder/k', column(7, 'q', repeat([50, 10, 30], [10000] * 3), attribute=3)
    + parted_index(8 * 30000, 7, 'q', [50, 10, 30], None, starts=[0, 20000, 10000, 30000]))
write('db/disorder/id', column(7, 'q', range(30000)))
EOF

# The attribute of a column: a byte of its file.
function attribute_of()
{
    echo "$1: attribute $(od -An -tu1 -j"$2" -N1 "$DIR/db/$1" | tr -d ' '), $(stat -c %s "$DIR/db/$1") bytes"
}

$CLICKHOUSE_CLIENT --enable_kdb 1 --max_threads 1 -q "
    SELECT '--- p# on an enumeration: the rows of the groups that the condition holds for are read';
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'trades') WHERE sym = 'ZZZ' SETTINGS max_rows_to_read = 10000;
    SELECT count() FROM kdb('$DIR/db', 'trades') WHERE sym = 'ZZZ' SETTINGS max_rows_to_read = 10000, use_kdb_sort_order = 0; -- { serverError TOO_MANY_ROWS }
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'trades') WHERE sym IN ('AAA', 'BBB') SETTINGS max_rows_to_read = 20000;
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'trades') WHERE sym > 'K' AND id % 7 = 0 SETTINGS max_rows_to_read = 30000;
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'trades') WHERE sym LIKE '%M' OR endsWith(sym, 'C') SETTINGS max_rows_to_read = 20000;
    SELECT count() FROM kdb('$DIR/db', 'trades') WHERE sym = 'nothing' SETTINGS max_rows_to_read = 1;
    SELECT count() FROM kdb('$DIR/db', 'trades') WHERE sym != 'CCC' SETTINGS max_rows_to_read = 50000;
    SELECT sym, count() FROM kdb('$DIR/db', 'trades') GROUP BY sym ORDER BY sym;

    SELECT '--- The same column as Nullable: the group is found as well';
    CREATE TABLE trades_nullable (sym Nullable(String), seq Int64, id Int64) ENGINE = KDB('$DIR/db', 'trades');
    SELECT count(), min(id), max(id) FROM trades_nullable WHERE sym = 'CCC' SETTINGS max_rows_to_read = 10000;
    SELECT count() FROM trades_nullable WHERE sym IS NULL SETTINGS max_rows_to_read = 1;

    SELECT '--- A key whose first column has p#: the next column of the key is searched in every group';
    CREATE TABLE trades (sym LowCardinality(String), seq Int64, id Int64) ENGINE = KDB('$DIR/db', 'trades') ORDER BY (sym, seq);
    SELECT count(), min(id), max(id) FROM trades WHERE sym = 'KKK' AND seq BETWEEN 1000 AND 1198 SETTINGS max_rows_to_read = 5000;
    SELECT count(), min(id), max(id) FROM trades WHERE sym IN ('MMM', 'BBB') AND seq >= 19990 SETTINGS max_rows_to_read = 10000;
    SELECT count(), min(id), max(id) FROM trades WHERE seq < 20 SETTINGS max_rows_to_read = 30000;
    SELECT count(), min(id), max(id) FROM trades WHERE seq < 20 SETTINGS max_rows_to_read = 30000, use_kdb_sort_order = 0; -- { serverError TOO_MANY_ROWS }
    -- Without the key, the order of the second column is not known.
    SELECT count() FROM kdb('$DIR/db', 'trades') WHERE sym = 'KKK' AND seq BETWEEN 1000 AND 1198 SETTINGS max_rows_to_read = 5000; -- { serverError TOO_MANY_ROWS }

    SELECT '--- Only the groups of more than 8192 rows are searched: a smaller group is read as a whole';
    CREATE TABLE mixed (k Int64, seq Int64, id Int64) ENGINE = KDB('$DIR/db', 'mixed') ORDER BY (k, seq);
    SELECT count(), min(id), max(id) FROM mixed WHERE seq < 10 SETTINGS max_rows_to_read = 5700;
    SELECT count(), min(id), max(id) FROM mixed WHERE seq < 10 SETTINGS max_rows_to_read = 5700, use_kdb_sort_order = 0; -- { serverError TOO_MANY_ROWS }
    SELECT k, count(), min(id), max(id) FROM mixed WHERE seq >= 350 AND k != 5 GROUP BY k ORDER BY k SETTINGS max_rows_to_read = 700;
    SELECT count() FROM mixed WHERE k = 2 AND seq < 1000 SETTINGS max_rows_to_read = 300;

    SELECT '--- Many groups of a few rows: a block takes the rows of many of them';
    SELECT count(), sum(id), min(k), max(k) FROM kdb('$DIR/db', 'many') WHERE k % 3 = 0 SETTINGS max_rows_to_read = 40000;
    SELECT count() FROM kdb('$DIR/db', 'many') WHERE k % 3 = 0 SETTINGS max_rows_to_read = 40000, use_kdb_sort_order = 0; -- { serverError TOO_MANY_ROWS }
    SELECT count(), sum(id), min(k), max(k) FROM kdb('$DIR/db', 'many') WHERE k % 3 = 0 SETTINGS use_kdb_sort_order = 0;
    SELECT count(), sum(id), min(k), max(k) FROM kdb('$DIR/db', 'many') WHERE k % 3 = 0 SETTINGS max_rows_to_read = 40000, max_block_size = 1000, max_threads = 4;
    SELECT count(), sum(id), min(k), max(k) FROM kdb('$DIR/db', 'many') WHERE k IN (7, 150, 299) SETTINGS max_rows_to_read = 1200, max_block_size = 37;
    -- The groups that are left are close to each other: the rows between them are read as well, and the conditions drop them.
    SELECT count(), sum(id), min(k), max(k) FROM kdb('$DIR/db', 'many') WHERE k % 2 = 0;
    SELECT count(), sum(id), min(k), max(k) FROM kdb('$DIR/db', 'many') WHERE k % 2 = 0 SETTINGS use_kdb_sort_order = 0;

    SELECT '--- p# in every partition of a table';
    SELECT date, count(), min(id), max(id) FROM kdb('$DIR/db', 'quotes') WHERE sym = 'AAA' GROUP BY date ORDER BY date SETTINGS max_rows_to_read = 21000;
    SELECT date, count(), min(id), max(id) FROM kdb('$DIR/db', 'quotes') WHERE sym = 'BBB' GROUP BY date ORDER BY date SETTINGS max_rows_to_read = 500;
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'quotes') WHERE date = '2024-01-02' AND sym != 'AAA' SETTINGS max_rows_to_read = 9000;
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'quotes') WHERE (date = '2024-01-02' AND sym = 'AAA') OR (date = '2024-01-03' AND sym = 'BBB')
        SETTINGS max_rows_to_read = 21500;
    SELECT count() FROM kdb('$DIR/db', 'quotes') WHERE sym = 'AAA' SETTINGS max_rows_to_read = 21000, use_kdb_sort_order = 0; -- { serverError TOO_MANY_ROWS }

    SELECT '--- p# on an enumeration of kdb+ before 3.6, with an odd number of rows';
    SELECT sym, count(), min(id), max(id) FROM kdb('$DIR/db', 'old') WHERE sym != 'ZZZ' GROUP BY sym ORDER BY sym SETTINGS max_rows_to_read = 18001;
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'old') WHERE sym = 'ZZZ' SETTINGS max_rows_to_read = 12000;

    SELECT '--- p# on a column of long, with a group of nulls';
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'longs') WHERE k = 10 SETTINGS max_rows_to_read = 15000;
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'longs') WHERE k IS NULL SETTINGS max_rows_to_read = 15000;
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'longs') WHERE k > 20 SETTINGS max_rows_to_read = 30000;
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'longs') WHERE k IS NULL OR k % 100 = 30 SETTINGS max_rows_to_read = 30000;
    -- The ten rows of the subquery are read as well.
    SELECT count() FROM kdb('$DIR/db', 'longs') WHERE k IN (SELECT 30 + number FROM numbers(10)) SETTINGS max_rows_to_read = 15010;
    SELECT '--- In a column that is not Nullable, the nulls are zeros';
    CREATE TABLE longs (k Int64, id Int64) ENGINE = KDB('$DIR/db', 'longs');
    SELECT count(), min(id), max(id) FROM longs WHERE k = 0 SETTINGS max_rows_to_read = 15000;
    SELECT count(), min(id), max(id) FROM longs WHERE k < 40 SETTINGS max_rows_to_read = 45000;

    SELECT '--- p# on a column of int, with an odd number of rows';
    SELECT k, count(), min(id), max(id) FROM kdb('$DIR/db', 'ints') WHERE k < 50 OR k IS NULL GROUP BY k ORDER BY k SETTINGS max_rows_to_read = 15001;
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'ints') WHERE k = 100 SETTINGS max_rows_to_read = 5000;

    SELECT '--- s#: the rows are searched for, down to 8192 rows';
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'sorted') WHERE sym = 'CCC' SETTINGS max_rows_to_read = 26384;
    SELECT count() FROM kdb('$DIR/db', 'sorted') WHERE sym = 'CCC' SETTINGS max_rows_to_read = 26384, use_kdb_sort_order = 0; -- { serverError TOO_MANY_ROWS }
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'sorted') WHERE sym = '' SETTINGS max_rows_to_read = 8192;
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'sorted') WHERE sym > 'M' SETTINGS max_rows_to_read = 26384;
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'sorted') WHERE k = 30000 SETTINGS max_rows_to_read = 8192;
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'sorted') WHERE k IS NULL SETTINGS max_rows_to_read = 8192;
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'sorted') WHERE f BETWEEN 100 AND 101 SETTINGS max_rows_to_read = 8192;
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'sorted') WHERE isNaN(f);
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'sorted') WHERE d = '2024-02-01' SETTINGS max_rows_to_read = 8192;
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'sorted') WHERE toYYYYMM(d) = 202403 SETTINGS max_rows_to_read = 16384;
    SELECT '--- Conditions on several columns: the rows that all of them leave';
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'sorted') WHERE sym = 'BBB' AND k < 60000 SETTINGS max_rows_to_read = 8192;
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'sorted') WHERE sym = 'ZZZ' AND d < '2025-01-01' SETTINGS max_rows_to_read = 1;

    SELECT '--- In columns that are not Nullable, the nulls are zeros, and they are not where the zeros are in the order';
    CREATE TABLE sorted_table (sym LowCardinality(String), k Int64, f Float64, d Date32, id Int64) ENGINE = KDB('$DIR/db', 'sorted');
    SELECT count(), min(id), max(id) FROM sorted_table WHERE k = 0 SETTINGS max_rows_to_read = 8192;
    SELECT count(), min(id), max(id) FROM sorted_table WHERE k < 0 SETTINGS max_rows_to_read = 8192;
    SELECT count(), min(id), max(id) FROM sorted_table WHERE d = '1970-01-01' SETTINGS max_rows_to_read = 8192;
    SELECT count(), min(id), max(id) FROM sorted_table WHERE f < 1 SETTINGS max_rows_to_read = 8192;
    SELECT count(), min(id), max(id) FROM sorted_table WHERE isNaN(f);
    -- The first rows are read as well: the nulls are there, and what they are read as can be anywhere in the order.
    SELECT count(), min(id), max(id) FROM sorted_table WHERE k BETWEEN 150000 AND 150010 SETTINGS max_rows_to_read = 16384;
    SELECT count(), min(id), max(id) FROM sorted_table WHERE k BETWEEN 150000 AND 150010 SETTINGS max_rows_to_read = 16384, use_kdb_sort_order = 0; -- { serverError TOO_MANY_ROWS }
    SELECT '--- A type that does not keep the order of the values: the order is not used';
    CREATE TABLE sorted_as_other (sym LowCardinality(String), k Float32, f Float64, d Date32, id Int64) ENGINE = KDB('$DIR/db', 'sorted');
    SELECT count(), min(id), max(id) FROM sorted_as_other WHERE k = 30000;
    SELECT count() FROM sorted_as_other WHERE k = 30000 SETTINGS max_rows_to_read = 8192; -- { serverError TOO_MANY_ROWS }

    SELECT '--- Several threads read the rows that are left, in small blocks';
    SELECT count(), sum(id) FROM kdb('$DIR/db', 'trades') WHERE sym IN ('AAA', 'KKK', 'ZZZ')
        SETTINGS max_threads = 8, max_block_size = 1000, max_rows_to_read = 30000;
    SELECT count(), sum(id) FROM trades WHERE seq < 4000 AND sym != 'MMM' SETTINGS max_threads = 8, max_block_size = 500, max_rows_to_read = 25000;
    SELECT count(), sum(id) FROM kdb('$DIR/db', 'quotes') WHERE sym = 'AAA' SETTINGS max_threads = 8, max_block_size = 1000, max_rows_to_read = 21000;
    SELECT count(), sum(id) FROM kdb('$DIR/db', 'sorted') WHERE sym IN ('AAA', 'MMM')
        SETTINGS max_threads = 8, max_block_size = 1000, max_rows_to_read = 22500;
    SELECT count(), sum(id) FROM kdb('$DIR/db', 'sorted') WHERE sym IN ('AAA', 'MMM') SETTINGS max_threads = 8, max_block_size = 1000, use_kdb_sort_order = 0;

    SELECT '--- s# on a column that is not sorted';
    SELECT count() FROM kdb('$DIR/db', 'unsorted') WHERE k = 5; -- { serverError INCORRECT_DATA }
    SELECT count() FROM kdb('$DIR/db', 'unsorted') WHERE k = 5 SETTINGS use_kdb_sort_order = 0;
    SELECT count() FROM kdb('$DIR/db', 'unsorted') WHERE id = 5;

    SELECT '--- p# without the index that kdb+ writes';
    -- The index tells where the rows end, as the header does. A column without it, or with another number of rows in it, is not read.
    SELECT count() FROM kdb('$DIR/db', 'cut'); -- { serverError INCORRECT_DATA }
    SELECT count() FROM kdb('$DIR/db', 'cut') WHERE k = 10 SETTINGS use_kdb_sort_order = 0; -- { serverError INCORRECT_DATA }
    SELECT count() FROM kdb('$DIR/db', 'wrong') WHERE k = 10; -- { serverError INCORRECT_DATA }
    SELECT count() FROM kdb('$DIR/db', 'wrong') WHERE k = 10 SETTINGS use_kdb_sort_order = 0; -- { serverError INCORRECT_DATA }
    -- An index of all rows that is wrong inside is not used: the rows are read without it.
    SELECT count() FROM kdb('$DIR/db', 'disorder');
    SELECT count() FROM kdb('$DIR/db', 'disorder') WHERE id < 10;
    SELECT count() FROM kdb('$DIR/db', 'disorder') WHERE k = 10; -- { serverError INCORRECT_DATA }
    SELECT count() FROM kdb('$DIR/db', 'disorder') WHERE k = 10 SETTINGS use_kdb_sort_order = 0;
"

echo "--- An INSERT removes p# and its index"
attribute_of longs/k 3
attribute_of trades/sym 4083
attribute_of old/sym 11
$CLICKHOUSE_CLIENT --enable_kdb 1 --max_threads 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/db', 'longs') VALUES (10, -1);
    INSERT INTO trades VALUES ('BBB', 20000, -1);
    INSERT INTO FUNCTION kdb('$DIR/db', 'old') VALUES ('AAA', -1);
"
attribute_of longs/k 3
attribute_of trades/sym 4083
attribute_of old/sym 11
$CLICKHOUSE_CLIENT --enable_kdb 1 --max_threads 1 -q "
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'longs') WHERE k = 10;
    SELECT count() FROM kdb('$DIR/db', 'longs') WHERE k = 10 SETTINGS max_rows_to_read = 15001; -- { serverError TOO_MANY_ROWS }
    -- The first column of the key has no attribute now, so the key says nothing of the files.
    SELECT count(), min(id), max(id) FROM trades WHERE sym = 'BBB' AND seq >= 19990;
    SELECT count() FROM trades WHERE sym = 'BBB' AND seq >= 19990 SETTINGS max_rows_to_read = 10001; -- { serverError TOO_MANY_ROWS }
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'old') WHERE sym = 'AAA';
"

echo "--- An INSERT keeps s# on the columns whose new values are greater than the last one and than the ones before them"
attribute_of sorted/sym 4083
attribute_of sorted/k 3
attribute_of sorted/f 3
attribute_of sorted/d 3
$CLICKHOUSE_CLIENT --enable_kdb 1 --max_threads 1 -q "
    -- The table function does not know a key. Rows with equal values of a column could be out of the order of a key of several
    -- columns, which the attribute certifies to a table with such a key: see the test 06214_kdb_key_order_kept_by_every_insert.
    INSERT INTO FUNCTION kdb('$DIR/db', 'sorted') VALUES ('ZZZA', 1000000, 1e9, '2030-01-01', -1), ('ZZZB', 1000001, 2e9, '2030-01-02', -2);
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'sorted') WHERE k >= 176997 SETTINGS max_rows_to_read = 8192;
    -- The first rows are read as well: the nulls of the column are there, and they are NaN for the query.
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'sorted') WHERE f > 1e8 SETTINGS max_rows_to_read = 16384;
"
attribute_of sorted/sym 4083
attribute_of sorted/k 3
attribute_of sorted/f 3
attribute_of sorted/d 3
$CLICKHOUSE_CLIENT --enable_kdb 1 --max_threads 1 -q "
    -- The symbol and the date are before the last ones. The table has no key, so the rows of a block are written as they are,
    -- and the numbers of the second column are not sorted.
    INSERT INTO FUNCTION kdb('$DIR/db', 'sorted') VALUES ('AAA', 2000001, 3e9, '2029-01-01', -3), ('BBB', 2000000, 4e9, '2029-01-01', -4);
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'sorted') WHERE sym = 'AAA';
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'sorted') WHERE k >= 176997;
    SELECT count(), min(id), max(id) FROM kdb('$DIR/db', 'sorted') WHERE f > 1e8 SETTINGS max_rows_to_read = 16384;
    SELECT count() FROM kdb('$DIR/db', 'sorted') WHERE k >= 176997 SETTINGS max_rows_to_read = 16384; -- { serverError TOO_MANY_ROWS }
"
attribute_of sorted/sym 4083
attribute_of sorted/k 3
attribute_of sorted/f 3
attribute_of sorted/d 3

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE longs;
    DROP TABLE mixed;
    DROP TABLE sorted_as_other;
    DROP TABLE sorted_table;
    DROP TABLE trades;
    DROP TABLE trades_nullable;
"

rm -rf "$DIR"
