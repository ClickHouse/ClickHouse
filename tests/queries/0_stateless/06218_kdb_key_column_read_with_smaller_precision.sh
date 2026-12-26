#!/usr/bin/env bash

# A column of the key of a kdb+ table can be declared with a type that has one value for many values of the file:
# a `DateTime64` of a smaller precision. The rows are in the order of such a column, but the rows that are read with one
# value of it are rows with different values in the file, so they are not in the order of the next column of the key:
# the conditions on the next column leave only the rows that have one value of the first column in the file.
# The same holds for the temporal types of kdb+ as they are: the types of ClickHouse do not have all their values.
# The rows that a query finds are the same with and without the order.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- Three rows with different nanoseconds of one second';
    CREATE TABLE fine (a DateTime64(9, 'UTC'), b Nullable(Int64)) ENGINE = KDB('$DIR/small') ORDER BY (a, b);
    INSERT INTO fine VALUES ('2024-01-01 00:00:00.000000001', 10), ('2024-01-01 00:00:00.000000002', 30), ('2024-01-01 00:00:00.000000003', 20);
    CREATE TABLE coarse (a DateTime64(0, 'UTC'), b Nullable(Int64)) ENGINE = KDB('$DIR/small') ORDER BY (a, b);
    SELECT count() FROM coarse WHERE b = 30 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM coarse WHERE b = 30 SETTINGS use_kdb_sort_order = 0;
    SELECT count() FROM coarse WHERE a = '2024-01-01 00:00:00' AND b >= 20 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM fine WHERE b = 30 SETTINGS use_kdb_sort_order = 1;
    SELECT a, b FROM coarse ORDER BY b;

    SELECT '--- Five groups of rows, each with one value of the first column in the file, in one second';
    CREATE TABLE fine_groups (a DateTime64(9, 'UTC'), b Int64, c Int64) ENGINE = KDB('$DIR/groups') ORDER BY (a, b);
    INSERT INTO fine_groups SELECT toDateTime64('2024-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(intDiv(number, 80000)), number % 80000, number
        FROM numbers(400000) ORDER BY number;
    CREATE TABLE coarse_groups (a DateTime64(0, 'UTC'), b Int64, c Int64) ENGINE = KDB('$DIR/groups') ORDER BY (a, b);
    CREATE TABLE millis_groups (a DateTime64(3, 'UTC'), b Int64, c Int64) ENGINE = KDB('$DIR/groups') ORDER BY (a, b);

    SELECT count(), sum(c) FROM coarse_groups WHERE b = 12345 SETTINGS use_kdb_sort_order = 0;
    -- With the order, the rows of the value are searched for in every group: far from all rows are read.
    SELECT count(), sum(c) FROM coarse_groups WHERE b = 12345 SETTINGS use_kdb_sort_order = 1, max_rows_to_read = 100000;
    SELECT count(), sum(c) FROM millis_groups WHERE b = 12345 SETTINGS use_kdb_sort_order = 1, max_rows_to_read = 100000;
    SELECT count(), sum(c) FROM fine_groups WHERE b = 12345 SETTINGS use_kdb_sort_order = 1, max_rows_to_read = 100000;
    SELECT count() FROM coarse_groups WHERE b = 12345 SETTINGS use_kdb_sort_order = 0, max_rows_to_read = 100000; -- { serverError TOO_MANY_ROWS }

    -- The conditions on the first column are about what it is read with.
    SELECT count() FROM coarse_groups WHERE a = '2024-01-01 00:00:00' AND b < 3;
    SELECT count() FROM coarse_groups WHERE a > '2024-01-01 00:00:00';
    SELECT count(), min(c), max(c) FROM fine_groups WHERE a = '2024-01-01 00:00:00.000000003' AND b BETWEEN 100 AND 109
        SETTINGS max_rows_to_read = 20000;

    SELECT '--- The nulls of the first column, read as zeros, are not in the order of the zeros either';
    CREATE TABLE with_nulls (a Nullable(Int64), b Int64) ENGINE = KDB('$DIR/nulls') ORDER BY (a, b);
    INSERT INTO with_nulls VALUES (NULL, 30), (NULL, 40), (0, 10), (0, 20), (1, 5);
    CREATE TABLE without_nulls (a Int64, b Int64) ENGINE = KDB('$DIR/nulls') ORDER BY (a, b);
    SELECT a, b FROM without_nulls SETTINGS max_threads = 1, use_kdb_sort_order = 0;
    SELECT count() FROM without_nulls WHERE b = 5 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM without_nulls WHERE b = 10 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM without_nulls WHERE b = 20 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM without_nulls WHERE b = 30 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM without_nulls WHERE b = 40 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM without_nulls WHERE a = 0 AND b = 30 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM without_nulls WHERE a = 0 AND b = 10 SETTINGS use_kdb_sort_order = 1;
"

# The types of ClickHouse do not have all values of the temporal types of kdb+ either. A `datetime` of kdb+ is a number
# of days with a fraction, and it is read with milliseconds. A timestamp that is later than the last `DateTime64(9)` is read
# as the last one, and so is a `timespan` that is longer than a `Time64(9)` can be. The tables below have three rows with
# three different values of the first column, which are read as one, and the second column is in the order of the first one
# in the files: 0, 500, 100.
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

def names_of_columns(names):
    return b'\xff\x01\x0b\x00' + struct.pack('<i', len(names)) + b''.join(n.encode() + b'\0' for n in names)

# A file of a column: the type, the attribute and the number of rows in 16 bytes, then the values.
def column(type, fmt, items, attribute=0):
    return b'\xfe\x20' + bytes([type, attribute]) + b'\0\0\0\0' + struct.pack('<q', len(items)) + struct.pack('<%d%s' % (len(items), fmt), *items)

ids = column(7, 'q', [0, 500, 100])

# 10000 days and two of the next numbers that a float has: they are far less than a millisecond apart.
bits = struct.unpack('<q', struct.pack('<d', 10000.0))[0]
days = [struct.unpack('<d', struct.pack('<q', bits + i))[0] for i in (0, 64, 127)]
write('datetime/.d', names_of_columns(['d', 'id']))
write('datetime/d', column(15, 'd', days, attribute=1))
write('datetime/id', ids)

# Nanoseconds since the year 2000 that are after the last value of `DateTime64(9)`.
write('late/.d', names_of_columns(['t', 'id']))
write('late/t', column(12, 'q', [2 ** 63 - 1000, 2 ** 63 - 900, 2 ** 63 - 800], attribute=1))
write('late/id', ids)

# 42 days in nanoseconds, and one and two nanoseconds more.
write('long/.d', names_of_columns(['a', 'id']))
write('long/a', column(16, 'q', [3628800000000000, 3628800000000001, 3628800000000002], attribute=1))
write('long/id', ids)

# The same first columns with a second column that goes down: the rows are in the order of the first column of the files,
# where its values are different, and not out of the order because they are read with one value of it.
ids_down = column(7, 'q', [500, 200, 100])
write('datetime_down/.d', names_of_columns(['d', 'id']))
write('datetime_down/d', column(15, 'd', days, attribute=1))
write('datetime_down/id', ids_down)
write('late_down/.d', names_of_columns(['t', 'id']))
write('late_down/t', column(12, 'q', [2 ** 63 - 1000, 2 ** 63 - 900, 2 ** 63 - 800], attribute=1))
write('late_down/id', ids_down)
write('long_down/.d', names_of_columns(['a', 'b']))
write('long_down/a', column(16, 'q', [3628800000000000, 3628800000000001, 3628800000000002], attribute=1))
write('long_down/b', column(7, 'q', [30, 10, 20]))

# Two groups of rows with two values of the first column, which are read as one. The second column starts anew, with lesser
# values, in the second group.
write('datetime_groups/.d', names_of_columns(['d', 'id']))
write('datetime_groups/d', column(15, 'd', [days[0]] * 10000 + [days[1]] * 10000, attribute=1))
write('datetime_groups/id', column(7, 'q', list(range(10000, 20000)) + list(range(10000))))

# And rows that are out of the order: the second column goes down in the rows with one value of the first one in the file.
write('disorder/.d', names_of_columns(['d', 'id']))
write('disorder/d', column(15, 'd', [days[0]] * 3, attribute=1))
write('disorder/id', ids_down)
EOF

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A datetime of kdb+ is read with milliseconds';
    CREATE TABLE datetimes (d Nullable(DateTime64(3, 'UTC')), id Int64) ENGINE = KDB('$DIR/datetime') ORDER BY (d, id);
    SELECT uniqExact(d), count() FROM datetimes;
    SELECT count() FROM datetimes WHERE id = 500 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM datetimes WHERE id = 500 SETTINGS use_kdb_sort_order = 0;

    SELECT '--- Timestamps that are later than the last value of the type are read as it';
    CREATE TABLE late (t Nullable(DateTime64(9, 'UTC')), id Int64) ENGINE = KDB('$DIR/late') ORDER BY (t, id);
    SELECT uniqExact(t), count() FROM late;
    SELECT count() FROM late WHERE id = 500 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM late WHERE id = 500 SETTINGS use_kdb_sort_order = 0;

    SELECT '--- So are the durations that are longer than the type has';
    CREATE TABLE long (a Time64(9), id Int64) ENGINE = KDB('$DIR/long') ORDER BY (a, id);
    SELECT uniqExact(a), count() FROM long;
    SELECT count() FROM long WHERE id = 500 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM long WHERE id = 500 SETTINGS use_kdb_sort_order = 0;

    SELECT '--- Rows with different values of the file are in its order, whatever the next column is';
    CREATE TABLE datetimes_down (d Nullable(DateTime64(3, 'UTC')), id Int64) ENGINE = KDB('$DIR/datetime_down') ORDER BY (d, id);
    SELECT count() FROM datetimes_down WHERE id = 500 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM datetimes_down WHERE id = 500 SETTINGS use_kdb_sort_order = 0;
    CREATE TABLE late_down (t Nullable(DateTime64(9, 'UTC')), id Int64) ENGINE = KDB('$DIR/late_down') ORDER BY (t, id);
    SELECT count() FROM late_down WHERE id = 200 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM late_down WHERE id = 200 SETTINGS use_kdb_sort_order = 0;
    CREATE TABLE long_down (a Time64(9), b Int64) ENGINE = KDB('$DIR/long_down') ORDER BY (a, b);
    SELECT count() FROM long_down WHERE b = 10 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM long_down WHERE b = 10 SETTINGS use_kdb_sort_order = 0;

    SELECT '--- The rows of a value of the next column are searched for among the rows with one value of the file';
    CREATE TABLE datetime_groups (d Nullable(DateTime64(3, 'UTC')), id Int64) ENGINE = KDB('$DIR/datetime_groups') ORDER BY (d, id);
    SELECT uniqExact(d), count() FROM datetime_groups;
    SELECT count(), min(id), max(id) FROM datetime_groups WHERE id BETWEEN 5000 AND 5009 SETTINGS use_kdb_sort_order = 1, max_rows_to_read = 6000;
    SELECT count(), min(id), max(id) FROM datetime_groups WHERE id BETWEEN 15000 AND 15009 SETTINGS use_kdb_sort_order = 1, max_rows_to_read = 6000;
    SELECT count(), min(id), max(id) FROM datetime_groups WHERE id BETWEEN 5000 AND 5009 SETTINGS use_kdb_sort_order = 0;
    SELECT count() FROM datetime_groups WHERE id = 5000 SETTINGS use_kdb_sort_order = 0, max_rows_to_read = 6000; -- { serverError TOO_MANY_ROWS }

    SELECT '--- Rows with one value of the file that are out of the order of the next column are still found out';
    CREATE TABLE disorder (d Nullable(DateTime64(3, 'UTC')), id Int64) ENGINE = KDB('$DIR/disorder') ORDER BY (d, id);
    SELECT count() FROM disorder WHERE id = 500 SETTINGS use_kdb_sort_order = 1; -- { serverError INCORRECT_DATA }
    SELECT count() FROM disorder WHERE id = 500 SETTINGS use_kdb_sort_order = 0;

    SELECT '--- A byte of kdb+ that is read as Bool: every value but zero is true';
    CREATE TABLE bytes (b UInt8, v Int64) ENGINE = KDB('$DIR/bytes') ORDER BY (b, v);
    INSERT INTO bytes VALUES (1, 100), (2, 0);
    CREATE TABLE nullable_bools (b Nullable(Bool), v Int64) ENGINE = KDB('$DIR/bytes') ORDER BY (b, v);
    SELECT count() FROM nullable_bools WHERE b = true AND v = 0 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM nullable_bools WHERE b = true AND v = 0 SETTINGS use_kdb_sort_order = 0;
    CREATE TABLE bools (b Bool, v Int64) ENGINE = KDB('$DIR/bytes') ORDER BY (b, v);
    SELECT count() FROM bools WHERE b = true AND v = 0 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM bools WHERE b = true AND v = 0 SETTINGS use_kdb_sort_order = 0;
    SELECT b, toUInt8(b), v FROM bools ORDER BY v;
    SELECT uniqExact(b) FROM bools;
    SELECT uniqExact(b) FROM nullable_bools;
"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE bools;
    DROP TABLE bytes;
    DROP TABLE coarse;
    DROP TABLE coarse_groups;
    DROP TABLE datetime_groups;
    DROP TABLE datetimes;
    DROP TABLE datetimes_down;
    DROP TABLE disorder;
    DROP TABLE fine;
    DROP TABLE fine_groups;
    DROP TABLE late;
    DROP TABLE late_down;
    DROP TABLE long;
    DROP TABLE long_down;
    DROP TABLE millis_groups;
    DROP TABLE nullable_bools;
    DROP TABLE with_nulls;
    DROP TABLE without_nulls;
"

rm -rf "$DIR"
