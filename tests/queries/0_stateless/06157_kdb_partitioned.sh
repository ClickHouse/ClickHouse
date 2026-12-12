#!/usr/bin/env bash

# The partitioned and the segmented databases of kdb+: a directory per partition, the column of the partition is not in the files.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

function list_files()
{
    (cd "$1" && find . -mindepth 1 | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $/\n/')
}

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    CREATE TABLE trade (date Date32, sym LowCardinality(String), price Float64, size Int64)
        ENGINE = KDB('$DIR/db', 'trade') PARTITION BY date;
    INSERT INTO trade VALUES ('2024-01-02', 'AAPL', 185.5, 100), ('2024-01-03', 'MSFT', 370.25, 200), ('2024-01-02', 'MSFT', 371, 300),
        ('2024-01-03', 'AAPL', 184.25, 400), ('2024-01-05', 'GOOG', 140, 500);

    -- Another table of the same database, with the table function.
    INSERT INTO FUNCTION kdb('$DIR/db', 'quote') PARTITION BY date
        SELECT toDate32('2024-01-02') + number % 2 AS date, toLowCardinality('AAPL') AS sym, number AS bid FROM numbers(10);
"

echo "--- Partitions by date"
list_files "$DIR/db"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT * FROM trade ORDER BY date, sym;
    DESCRIBE kdb('$DIR/db', 'trade') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT date, count(), sum(bid) FROM kdb('$DIR/db', 'quote') GROUP BY date ORDER BY date;
    SELECT count() FROM trade;

    SELECT '--- New rows in the old partitions and in the new ones';
    INSERT INTO trade VALUES ('2024-01-02', 'TSLA', 250, 600), ('2023-12-29', 'TSLA', 251, 700);
    INSERT INTO FUNCTION kdb('$DIR/db', 'trade') VALUES ('2024-01-05', 'TSLA', 252, 800);
    SELECT date, arraySort(groupArray(sym)), sum(size) FROM trade GROUP BY date ORDER BY date;
    SELECT * FROM trade WHERE date = '2024-01-02' ORDER BY size SETTINGS max_threads = 1;

    SELECT '--- A table of one partition';
    DESCRIBE kdb('$DIR/db/2024.01.02/trade') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT * FROM kdb('$DIR/db/2024.01.02/trade') ORDER BY size;
"

echo "--- The partitions that a query does not need are not read"
cp -r "$DIR/db" "$DIR/broken"
echo -n "garbage" > "$DIR/broken/2024.01.03/trade/price"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT count(), sum(price) FROM kdb('$DIR/broken', 'trade') WHERE date < '2024-01-03';
    SELECT count(), sum(price) FROM kdb('$DIR/broken', 'trade') WHERE date IN ('2024-01-02', '2023-12-29', '2024-01-05');
    SELECT count(), sum(price) FROM kdb('$DIR/broken', 'trade') WHERE toYear(date) = 2023;
    SELECT count(), sum(price) FROM kdb('$DIR/broken', 'trade') WHERE date != '2024-01-03' AND sym = 'TSLA';
    SELECT count(), sum(size) FROM kdb('$DIR/broken', 'trade');
    SELECT count(), sum(price) FROM kdb('$DIR/broken', 'trade'); -- { serverError INCORRECT_DATA }
    SELECT count(), sum(price) FROM kdb('$DIR/broken', 'trade') WHERE sym = 'TSLA'; -- { serverError INCORRECT_DATA }
"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- Partitions by month, by year and by int';
    INSERT INTO FUNCTION kdb('$DIR/months', 't') PARTITION BY month
        SELECT toDate32('2023-11-15') + number * 20 AS month, number AS x FROM numbers(6);
    DESCRIBE kdb('$DIR/months', 't') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT month, arraySort(groupArray(x)) FROM kdb('$DIR/months', 't') GROUP BY month ORDER BY month;

    INSERT INTO FUNCTION kdb('$DIR/years', 't') PARTITION BY year SELECT 2020 + number % 3 AS year, number AS x FROM numbers(6);
    DESCRIBE kdb('$DIR/years', 't') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT year, arraySort(groupArray(x)) FROM kdb('$DIR/years', 't') GROUP BY year ORDER BY year;

    INSERT INTO FUNCTION kdb('$DIR/ints', 't') PARTITION BY int SELECT number % 3 * 1000 AS int, number AS x FROM numbers(6);
    DESCRIBE kdb('$DIR/ints', 't') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT int, arraySort(groupArray(x)) FROM kdb('$DIR/ints', 't') GROUP BY int ORDER BY int;
    SELECT sum(x) FROM kdb('$DIR/ints', 't') WHERE int >= 1000;
"

list_files "$DIR/months"
list_files "$DIR/years"
list_files "$DIR/ints"

# The segments are listed in the file par.txt: as paths from the directory of the database, or as full paths.
mkdir -p "$DIR/seg/first" "$DIR/second"
printf 'first\n%s/\n' "$DIR/second" > "$DIR/seg/par.txt"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A database of two segments';
    INSERT INTO FUNCTION kdb('$DIR/seg', 't') PARTITION BY int SELECT number % 5 AS int, toLowCardinality('s' || toString(number)) AS s FROM numbers(10);
    SELECT int, arraySort(groupArray(s)) FROM kdb('$DIR/seg', 't') GROUP BY int ORDER BY int;
    INSERT INTO FUNCTION kdb('$DIR/seg', 't') SELECT number + 3 AS int, toLowCardinality('new') AS s FROM numbers(3);
    SELECT int, count() FROM kdb('$DIR/seg', 't') GROUP BY int ORDER BY int;
"

list_files "$DIR/seg"
list_files "$DIR/second"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- What cannot be done';
    CREATE TABLE bad (date Date32, x Int64) ENGINE = KDB('$DIR/db', 'bad') PARTITION BY toYYYYMM(date); -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (d Date32, x Int64) ENGINE = KDB('$DIR/db', 'bad') PARTITION BY d; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (date Date32, x Int64) ENGINE = KDB('$DIR/db', 'bad') ORDER BY x; -- { serverError BAD_ARGUMENTS }
    -- The partitions of a database are all of one kind.
    INSERT INTO FUNCTION kdb('$DIR/db', 'bad') PARTITION BY month SELECT today()::Date32 AS month, 1 AS x; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/db', 'trade') PARTITION BY month VALUES ('2024-01-05', 'TSLA', 252, 800); -- { serverError BAD_ARGUMENTS }
    -- A partitioned table is a table of a database.
    INSERT INTO FUNCTION kdb('$DIR/alone') PARTITION BY date SELECT today()::Date32 AS date, 1 AS x; -- { serverError BAD_ARGUMENTS }
    -- The column of the partition is required, and it is not the only one.
    INSERT INTO FUNCTION kdb('$DIR/db', 'bad') PARTITION BY date SELECT 1 AS x; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/db', 'bad') PARTITION BY date SELECT today()::Date32 AS date; -- { serverError BAD_ARGUMENTS }
    -- The names of the directories are of the numbers that are not negative.
    INSERT INTO FUNCTION kdb('$DIR/ints', 't') SELECT -1 AS int, 1 AS x; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/ints', 'nulls') PARTITION BY int SELECT NULL::Nullable(Int64) AS int, 1 AS x; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
    -- A table that is not there.
    SELECT * FROM kdb('$DIR/db', 'nothing'); -- { serverError CANNOT_EXTRACT_TABLE_STRUCTURE }
    SELECT * FROM kdb('$DIR/db', '../db/trade'); -- { serverError BAD_ARGUMENTS }
    SELECT count() FROM kdb('$DIR/ints', 't');

    DROP TABLE trade;
"

rm -rf "$DIR"
