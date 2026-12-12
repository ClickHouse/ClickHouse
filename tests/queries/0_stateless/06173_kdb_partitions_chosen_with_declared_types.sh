#!/usr/bin/env bash

# The partitions of a kdb+ table are chosen by the conditions on the column of the partition,
# whatever type the table declares for this column: the conditions are on the values as the table has them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/dates', 't') PARTITION BY date
        SELECT toDate32('2024-01-01') + number % 4 AS date, number AS x FROM numbers(8);
    INSERT INTO FUNCTION kdb('$DIR/months', 't') PARTITION BY month
        SELECT addMonths(toDate32('2024-01-01'), number % 4) AS month, number AS x FROM numbers(8);
    INSERT INTO FUNCTION kdb('$DIR/years', 't') PARTITION BY year SELECT 2020 + number % 4 AS year, number AS x FROM numbers(8);
    INSERT INTO FUNCTION kdb('$DIR/ints', 't') PARTITION BY int SELECT number % 4 * 100 AS int, number AS x FROM numbers(8);
    -- A table can have a column with any name besides the column of the partition.
    INSERT INTO FUNCTION kdb('$DIR/ints', 'names') PARTITION BY int SELECT number % 4 * 100 AS int, number AS _position FROM numbers(8);
"

# The third partition of every table cannot be read, so a query succeeds only if it does not read this partition.
echo -n "garbage" > "$DIR/dates/2024.01.03/t/x"
echo -n "garbage" > "$DIR/months/2024.03/t/x"
echo -n "garbage" > "$DIR/years/2022/t/x"
echo -n "garbage" > "$DIR/ints/200/t/x"
echo -n "garbage" > "$DIR/ints/200/names/_position"

echo "--- Partitions by date"
for type in "Date32" "Date" "Nullable(Date32)" "Nullable(Date)" "String" "DateTime('UTC')"
do
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "
        CREATE TABLE t_dates (date $type, x Int64) ENGINE = KDB('$DIR/dates', 't') PARTITION BY date;
        SELECT any(toTypeName(date)), count(), sum(x), min(date), max(date) FROM t_dates WHERE date != '2024-01-03';
        SELECT count(), sum(x) FROM t_dates WHERE date < '2024-01-03' OR date > '2024-01-03';
        SELECT count(), sum(x) FROM t_dates WHERE date IN ('2024-01-01', '2024-01-04') AND x > 0;
        SELECT count(), sum(x) FROM t_dates WHERE date = '2024-02-01';
        SELECT sum(x) FROM t_dates WHERE date >= '2024-01-03'; -- { serverError INCORRECT_DATA }
        SELECT sum(x) FROM t_dates WHERE x > 0; -- { serverError INCORRECT_DATA }
        DROP TABLE t_dates;
    "
done

echo "--- Partitions by month"
for type in "Date32" "Date" "Nullable(Date)" "String"
do
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "
        CREATE TABLE t_months (month $type, x Int64) ENGINE = KDB('$DIR/months', 't') PARTITION BY month;
        SELECT any(toTypeName(month)), count(), sum(x), min(month), max(month) FROM t_months WHERE month != '2024-03-01';
        SELECT count(), sum(x) FROM t_months WHERE month >= '2024-04-01';
        SELECT sum(x) FROM t_months WHERE month >= '2024-02-01'; -- { serverError INCORRECT_DATA }
        DROP TABLE t_months;
    "
done

echo "--- Partitions by year"
for type in "Int32" "UInt16" "Int64" "Nullable(Int32)" "Nullable(UInt64)" "String"
do
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "
        CREATE TABLE t_years (year $type, x Int64) ENGINE = KDB('$DIR/years', 't') PARTITION BY year;
        SELECT any(toTypeName(year)), count(), sum(x), min(year), max(year) FROM t_years WHERE year != '2022';
        SELECT count(), sum(x) FROM t_years WHERE year IN ('2020', '2023');
        SELECT sum(x) FROM t_years WHERE year >= '2021'; -- { serverError INCORRECT_DATA }
        DROP TABLE t_years;
    "
done

echo "--- Partitions by int"
for type in "Int64" "UInt32" "UInt16" "Nullable(Int64)" "Float64" "String"
do
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "
        CREATE TABLE t_ints (int $type, x Int64) ENGINE = KDB('$DIR/ints', 't') PARTITION BY int;
        SELECT any(toTypeName(int)), count(), sum(x), min(int), max(int) FROM t_ints WHERE int != '200';
        SELECT count(), sum(x) FROM t_ints WHERE int IN ('0', '300');
        SELECT sum(x) FROM t_ints WHERE int != '100'; -- { serverError INCORRECT_DATA }
        DROP TABLE t_ints;
    "
done

echo "--- A column of the table does not choose the partitions"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    CREATE TABLE t_names (int UInt32, _position Int64) ENGINE = KDB('$DIR/ints', 'names') PARTITION BY int;
    SELECT int, _position FROM t_names WHERE int != 200 AND _position >= 4 ORDER BY int;
    SELECT int, _position FROM t_names WHERE int != 200 AND _position = 1;
    SELECT sum(_position) FROM t_names WHERE _position = 1; -- { serverError INCORRECT_DATA }
    DROP TABLE t_names;
"

rm -rf "$DIR"
