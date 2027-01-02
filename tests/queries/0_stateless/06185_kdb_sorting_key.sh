#!/usr/bin/env bash

# A `KDB` table with a key (`ORDER BY`): the rows of a block are written in the order of the key, rows are appended only
# after the rows that the table has, the first column of the key gets the attribute `s#`, and the queries read only the rows
# that their conditions can hold for. What a query reads is seen with `max_rows_to_read`: the query fails if it reads more.
# The queries read in one thread, apart from the ones that compare the results: a thread of a query costs more than its rows.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

$CLICKHOUSE_CLIENT --enable_kdb 1 --max_threads 1 -q "
    SELECT '--- The rows of a block are written in the order of the key, the nulls first';
    CREATE TABLE small (sym LowCardinality(String), x Nullable(Int64), note String) ENGINE = KDB('$DIR/small') ORDER BY (sym, x);
    SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 'small';
    INSERT INTO small VALUES ('b', 2, 'first b 2'), ('a', 5, ''), ('b', NULL, ''), ('', 1, ''), ('a', -1, ''), ('b', 2, 'second b 2');
    SELECT * FROM small SETTINGS max_threads = 1;

    SELECT '--- Rows are appended only after the last row of the table';
    INSERT INTO small VALUES ('c', NULL, ''), ('b', 2, 'third b 2');
    INSERT INTO small VALUES ('b', 3, ''); -- { serverError BAD_ARGUMENTS }
    INSERT INTO small VALUES ('z', 0, ''), ('a', 100, ''); -- { serverError BAD_ARGUMENTS }
    INSERT INTO small VALUES ('c', NULL, 'the same as the last row'), ('c', -5, '');
    INSERT INTO small VALUES ('c', -6, ''); -- { serverError BAD_ARGUMENTS }
    SELECT * FROM small SETTINGS max_threads = 1;

    SELECT '--- The key is a list of columns of symbols, numbers, dates and times, without the column of the partitions';
    CREATE TABLE bad (s String, x Int64) ENGINE = KDB('$DIR/bad') ORDER BY s; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (s FixedString(1), x Int64) ENGINE = KDB('$DIR/bad') ORDER BY s; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (u UUID, x Int64) ENGINE = KDB('$DIR/bad') ORDER BY u; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (a Array(Int64), x Int64) ENGINE = KDB('$DIR/bad') ORDER BY a; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (s LowCardinality(String), x Int64) ENGINE = KDB('$DIR/bad') ORDER BY (s, x + 1); -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (s LowCardinality(String), x Int64) ENGINE = KDB('$DIR/bad') ORDER BY (s, x, s); -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (s LowCardinality(String), x Int64 ALIAS 1, y Int64) ENGINE = KDB('$DIR/bad') ORDER BY (s, x); -- { serverError UNKNOWN_IDENTIFIER }
    CREATE TABLE bad (date Date32, s LowCardinality(String)) ENGINE = KDB('$DIR', 'bad') PARTITION BY date ORDER BY (date, s); -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (s LowCardinality(String), x Int64) ENGINE = KDB('$DIR/bad') PRIMARY KEY s; -- { serverError BAD_ARGUMENTS }
    -- The values of these types are not in the order of what they are written as.
    CREATE TABLE bad (x Int8, y Int64) ENGINE = KDB('$DIR/bad') ORDER BY x; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (x UInt64, y Int64) ENGINE = KDB('$DIR/bad') ORDER BY x; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (e Enum8('b' = 1, 'a' = 2), y Int64) ENGINE = KDB('$DIR/bad') ORDER BY e; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (d Date, y Int64) ENGINE = KDB('$DIR/bad') ORDER BY d; -- { serverError BAD_ARGUMENTS }
    -- A table that exists: the files tell what the columns are.
    CREATE TABLE bad (sym String, x Int64, note String) ENGINE = KDB('$DIR/small') ORDER BY note; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (sym String, x Int8, note String) ENGINE = KDB('$DIR/small') ORDER BY (sym, x); -- { serverError BAD_ARGUMENTS }
    SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'bad';
    -- The types that keep the order of the values of the files.
    CREATE TABLE good (sym Nullable(String), x Int64, note String) ENGINE = KDB('$DIR/small') ORDER BY (sym, x);
    SELECT count() FROM good WHERE sym IS NULL;

    SELECT '--- A table of 200000 rows: five symbols, 40000 times in each';
    CREATE TABLE trades (sym LowCardinality(String), time DateTime64(9, 'UTC'), size Int64) ENGINE = KDB('$DIR/db', 'trades') ORDER BY (sym, time);
    INSERT INTO trades
        SELECT ['AAA', 'BBB', 'CCC', 'DDD', 'EEE'][number % 5 + 1] AS sym,
            toDateTime64('2024-01-02 09:30:00', 9, 'UTC') + toIntervalMillisecond(intDiv(number, 5)) AS time,
            number
        FROM numbers(200000) ORDER BY sym, time;
    SELECT count(), uniqExact(sym), min(time), max(time) FROM trades;

    SELECT '--- The rows of one symbol';
    SELECT count(), sum(size) FROM trades WHERE sym = 'CCC' SETTINGS max_rows_to_read = 60000;
    SELECT count(), sum(size) FROM trades WHERE sym = 'CCC' SETTINGS max_rows_to_read = 60000, use_kdb_sort_order = 0; -- { serverError TOO_MANY_ROWS }
    SELECT '--- A second of one symbol';
    SELECT count(), min(time), max(time) FROM trades
        WHERE sym = 'DDD' AND time >= '2024-01-02 09:30:10' AND time < '2024-01-02 09:30:11' SETTINGS max_rows_to_read = 15000;
    SELECT '--- The last second of every symbol';
    SELECT count() FROM trades WHERE time >= '2024-01-02 09:30:39' SETTINGS max_rows_to_read = 100000;
    SELECT '--- No rows: the search stops at 8192 rows, and these are read';
    SELECT count() FROM trades WHERE sym = 'CCD' SETTINGS max_rows_to_read = 8192;
    SELECT count() FROM trades WHERE sym > 'EEE' SETTINGS max_rows_to_read = 8192;
    SELECT count() FROM trades WHERE sym = 'AAA' AND time < '2024-01-02' SETTINGS max_rows_to_read = 8192;
    SELECT count() FROM trades WHERE sym = 'CCD' SETTINGS max_rows_to_read = 8192, use_kdb_sort_order = 0; -- { serverError TOO_MANY_ROWS }

    SELECT '--- The first column of the key has the attribute s# in the files, so the table function finds the rows as well';
    SELECT count(), sum(size) FROM kdb('$DIR/db', 'trades') WHERE sym = 'CCC' SETTINGS max_rows_to_read = 60000;
    -- The second column has no attribute, and the table function does not know the key.
    SELECT count() FROM kdb('$DIR/db', 'trades') WHERE time >= '2024-01-02 09:30:39' SETTINGS max_rows_to_read = 100000; -- { serverError TOO_MANY_ROWS }

    SELECT '--- The attribute stays when rows are appended in the order, and the new rows are found';
    INSERT INTO trades VALUES ('EEE', '2024-01-02 10:00:00', -1), ('FFF', '2024-01-02 09:00:00', -2);
    SELECT count(), sum(size) FROM kdb('$DIR/db', 'trades') WHERE sym = 'CCC' SETTINGS max_rows_to_read = 60000;
    SELECT sym, count(), min(size) FROM trades WHERE sym >= 'EEE' AND time >= '2024-01-02 09:30:39.999' GROUP BY sym ORDER BY sym
        SETTINGS max_rows_to_read = 60000;
"

echo "--- The same rows are found with and without the order of the rows, by several threads"
for condition in \
    "sym = 'BBB'" \
    "sym > 'BBB' AND time < '2024-01-02 09:30:05.5'" \
    "sym IN ('AAA', 'EEE') AND time >= '2024-01-02 09:30:30'" \
    "sym = 'AAA' OR time = '2024-01-02 09:30:20.123'" \
    "NOT (sym = 'AAA' OR sym >= 'CCC')" \
    "sym != 'CCC' AND toSecond(time) = 7" \
    "sym LIKE 'D%' AND size % 1000 = 3" \
    "time BETWEEN '2024-01-02 09:30:12.345' AND '2024-01-02 09:30:12.444'" \
    "sym < 'BBB' AND toStartOfSecond(time) = '2024-01-02 09:30:01'" \
    "sym = '' OR sym IS NULL" \
    "(sym, time) > ('DDD', '2024-01-02 09:30:39.9')" \
    "size < 100"
do
    echo "SELECT \$\$$condition\$\$ FORMAT TSVRaw;"
    for use_order in 1 0
    do
        echo "SELECT count(), sum(size), sum(cityHash64(sym, time)) FROM trades WHERE $condition
            SETTINGS use_kdb_sort_order = $use_order, max_threads = 3;"
    done
done | $CLICKHOUSE_CLIENT --enable_kdb 1

$CLICKHOUSE_CLIENT --enable_kdb 1 --max_threads 1 -q "
    SELECT '--- Nulls in the key: they are the first rows';
    CREATE TABLE with_nulls (k Nullable(Int64), v Int64) ENGINE = KDB('$DIR/with_nulls') ORDER BY k;
    INSERT INTO with_nulls SELECT if(number < 30000, NULL, number - 100000), number FROM numbers(200000) ORDER BY number;
    SELECT count(), sum(v) FROM with_nulls WHERE k IS NULL SETTINGS max_rows_to_read = 40000;
    SELECT count(), sum(v) FROM with_nulls WHERE k = 5 SETTINGS max_rows_to_read = 10000;
    SELECT count(), sum(v) FROM with_nulls WHERE k < -60000 SETTINGS max_rows_to_read = 25000;
    SELECT count(), sum(v) FROM with_nulls WHERE k IS NULL OR k >= 99990 SETTINGS max_rows_to_read = 50000;
    SELECT count(), sum(v) FROM with_nulls WHERE k IS NOT NULL AND k <= -69990 SETTINGS max_rows_to_read = 25000;

    SELECT '--- The same files in a table where the nulls are zeros: they are not where the zeros are in the order';
    CREATE TABLE with_zeros (k Int64, v Int64) ENGINE = KDB('$DIR/with_nulls') ORDER BY k;
    SELECT count(), sum(v) FROM with_zeros WHERE k = 0 SETTINGS max_rows_to_read = 60000;
    SELECT count(), sum(v) FROM with_zeros WHERE k = 0 SETTINGS use_kdb_sort_order = 0;
    SELECT count(), sum(v) FROM with_zeros WHERE k = 5 SETTINGS max_rows_to_read = 60000;
    SELECT count(), sum(v) FROM with_zeros WHERE k < 0 SETTINGS use_kdb_sort_order = 0;
    SELECT count(), sum(v) FROM with_zeros WHERE k < 0;

    SELECT '--- Nulls in the second column of the key: they are the first rows of every value of the first one';
    CREATE TABLE two (a Int32, b Nullable(Int32), v Int64) ENGINE = KDB('$DIR/two') ORDER BY (a, b);
    INSERT INTO two SELECT intDiv(number, 20000), if(number % 20000 < 5000, NULL, number % 20000 - 12000), number FROM numbers(200000) ORDER BY number;
    SELECT count(), sum(v) FROM two WHERE a = 7 AND b IS NULL SETTINGS max_rows_to_read = 20000;
    SELECT count(), sum(v) FROM two WHERE a = 7 AND b = 0 SETTINGS max_rows_to_read = 20000;
    SELECT count(), sum(v) FROM two WHERE b = 0 SETTINGS max_rows_to_read = 180000;
    CREATE TABLE two_with_zeros (a Int32, b Int32, v Int64) ENGINE = KDB('$DIR/two') ORDER BY (a, b);
"

echo "--- The nulls of the second column that are read as zeros are found"
for a in 0 3 6 7 9
do
    echo "SELECT $a, count(), sum(v) FROM two_with_zeros WHERE a = $a AND b = 0 SETTINGS max_rows_to_read = 60000;"
    echo "SELECT $a, count(), sum(v) FROM two_with_zeros WHERE a = $a AND b = 0 SETTINGS use_kdb_sort_order = 0;"
done | $CLICKHOUSE_CLIENT --enable_kdb 1 --max_threads 1

$CLICKHOUSE_CLIENT --enable_kdb 1 --max_threads 1 -q "
    SELECT count(), sum(v) FROM two_with_zeros WHERE b = 0;
    SELECT count(), sum(v) FROM two_with_zeros WHERE a IN (2, 8) AND b BETWEEN -10 AND 10;
    SELECT count(), sum(v) FROM two_with_zeros WHERE a IN (2, 8) AND b BETWEEN -10 AND 10 SETTINGS use_kdb_sort_order = 0;

    SELECT '--- A partitioned table: the rows of every partition are in the order of the key';
    CREATE TABLE quotes (date Date32, sym LowCardinality(String), time DateTime64(9, 'UTC'), bid Float64)
    ENGINE = KDB('$DIR/hdb', 'quotes') PARTITION BY date ORDER BY (sym, time);
    INSERT INTO quotes
        SELECT toDate32('2024-01-02') + number % 3 AS date,
            ['AAA', 'BBB', 'CCC', 'DDD', 'EEE'][intDiv(number, 3) % 5 + 1] AS sym,
            toDateTime64(date, 9, 'UTC') + toIntervalMillisecond(intDiv(number, 15)) AS time,
            number / 8
        FROM numbers(300000) ORDER BY sym, time;
    SELECT date, count(), uniqExact(sym) FROM quotes GROUP BY date ORDER BY date;
    SELECT count(), sum(bid) FROM quotes WHERE date = '2024-01-03' AND sym = 'BBB' SETTINGS max_rows_to_read = 40000;
    SELECT count(), sum(bid) FROM quotes WHERE date = '2024-01-03' AND sym = 'BBB' SETTINGS max_rows_to_read = 40000, use_kdb_sort_order = 0; -- { serverError TOO_MANY_ROWS }
    SELECT count(), sum(bid) FROM quotes WHERE sym = 'EEE' AND toSecond(time) = 3 SETTINGS max_rows_to_read = 100000;
    -- The rows of a partition that are before its last row are refused, and the other partitions do not get their rows of the block.
    INSERT INTO quotes VALUES ('2024-01-02', 'EEE', '2024-01-02 23:00:00', 1), ('2024-01-03', 'AAA', '2024-01-03 23:00:00', 2); -- { serverError BAD_ARGUMENTS }
    INSERT INTO quotes VALUES ('2024-01-02', 'EEE', '2024-01-02 23:00:00', 1), ('2024-01-05', 'AAA', '2024-01-05 23:00:00', 2);
    SELECT date, count() FROM quotes GROUP BY date ORDER BY date;

    SELECT '--- A compressed table: the attribute stays when rows are appended in the order';
    CREATE TABLE compressed (sym LowCardinality(String), x Int64, v String) ENGINE = KDB('$DIR/zdb', 'compressed') ORDER BY (sym, x)
    SETTINGS compression_method = 'lz4';
    INSERT INTO compressed SELECT ['a', 'b', 'c'][intDiv(number, 30000) + 1], number, toString(number) FROM numbers(90000) ORDER BY number;
    INSERT INTO compressed VALUES ('c', 90000, 'in the order'), ('d', 0, 'in the order');
    SELECT count(), min(x), max(x) FROM compressed WHERE sym = 'b' AND x < 31000 SETTINGS max_rows_to_read = 8192;
    SELECT count(), any(v) FROM kdb('$DIR/zdb', 'compressed') WHERE sym = 'd' SETTINGS max_rows_to_read = 8192;
    INSERT INTO compressed VALUES ('d', -1, 'the second column of the key'); -- { serverError BAD_ARGUMENTS }
    INSERT INTO compressed VALUES ('a', 5, 'the first column of the key'); -- { serverError BAD_ARGUMENTS }
    -- Without the key, the rows are written, and the attribute has to be removed: the header of a compressed file is not modified.
    INSERT INTO FUNCTION kdb('$DIR/zdb', 'compressed') VALUES ('a', 5, 'no key'); -- { serverError NOT_IMPLEMENTED }
    SELECT count() FROM compressed;

    SELECT '--- A key of numbers: its column has the attribute as well';
    CREATE TABLE numbers_table (k Int64, v String) ENGINE = KDB('$DIR/numbers_table') ORDER BY k;
    INSERT INTO numbers_table SELECT number, toString(number) FROM numbers(100000) ORDER BY number;
    SELECT count(), any(v) FROM kdb('$DIR/numbers_table') WHERE k = 77777 SETTINGS max_rows_to_read = 8192;
    SELECT count(), any(v) FROM kdb('$DIR/numbers_table') WHERE k = 77777 SETTINGS max_rows_to_read = 8192, use_kdb_sort_order = 0; -- { serverError TOO_MANY_ROWS }
"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE compressed;
    DROP TABLE good;
    DROP TABLE numbers_table;
    DROP TABLE quotes;
    DROP TABLE small;
    DROP TABLE trades;
    DROP TABLE two;
    DROP TABLE two_with_zeros;
    DROP TABLE with_nulls;
    DROP TABLE with_zeros;
"

rm -rf "$DIR"
