#!/usr/bin/env bash

# An INSERT that creates partitions of a kdb+ table: a new partition of a table that is in other partitions
# gets the columns of the table, and the values of the column of the partitions are not converted with a loss.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A new partition gets the columns of the table';
    -- It is created before the kdb+ table has files: a table with a column that the kdb+ table does not have
    -- is not created over the files that exist.
    CREATE TABLE more (date Date32, x Int64, y Int64, z Int64) ENGINE = KDB('$DIR/db', 't') PARTITION BY date;
    CREATE TABLE all_columns (date Date32, x Int64, y Int64) ENGINE = KDB('$DIR/db', 't') PARTITION BY date;
    INSERT INTO all_columns VALUES ('2024-01-01', 1, 2);

    CREATE TABLE fewer (date Date32, x Int64) ENGINE = KDB('$DIR/db', 't');
    CREATE TABLE other_order (date Date32, y Int64, x Int64) ENGINE = KDB('$DIR/db', 't');
    INSERT INTO fewer VALUES ('2024-01-02', 3); -- { serverError BAD_ARGUMENTS }
    INSERT INTO more VALUES ('2024-01-02', 3, 4, 5); -- { serverError BAD_ARGUMENTS }
    -- The same columns in another order are the columns of the table, and the files list them in the order of the table.
    INSERT INTO other_order VALUES ('2024-01-02', 20, 10);

    SELECT * FROM all_columns ORDER BY date;
    DESCRIBE kdb('$DIR/db', 't') SETTINGS describe_compact_output = 1 FORMAT TSV;

    -- A partition of another database, with fewer columns, to put it before the partitions of the table.
    INSERT INTO FUNCTION kdb('$DIR/other', 't') PARTITION BY date SELECT toDate32('2023-12-31') AS date, 7 AS x;
"

echo "--- The partitions and the columns of the new one"
ls "$DIR/db" | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $/\n/'
tail -c +9 "$DIR/db/2024.01.02/t/.d" | tr '\0' ' ' | sed 's/ $/\n/'

cp -r "$DIR/other/2023.12.31" "$DIR/db/"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- The last partition tells the columns of the table';
    -- A partition that exists takes the columns that it has.
    INSERT INTO fewer VALUES ('2023-12-31', 8);
    -- A block with rows for a new partition is refused before its rows go to the partition that exists.
    INSERT INTO fewer VALUES ('2023-12-31', 9), ('2024-02-01', 9); -- { serverError BAD_ARGUMENTS }
    SELECT date, x FROM fewer ORDER BY date, x;

    SELECT '--- A year or a number that is out of the range';
    CREATE TABLE by_year (year UInt64, x Int64) ENGINE = KDB('$DIR/years', 't') PARTITION BY year;
    CREATE TABLE by_year_signed (year Int64, x Int64) ENGINE = KDB('$DIR/years', 't') PARTITION BY year;
    INSERT INTO by_year VALUES (4294969319, 1); -- { serverError BAD_ARGUMENTS }
    INSERT INTO by_year VALUES (10000, 1); -- { serverError BAD_ARGUMENTS }
    INSERT INTO by_year VALUES (18446744073709551615, 1); -- { serverError CANNOT_CONVERT_TYPE }
    INSERT INTO by_year_signed VALUES (-4294965273, 1); -- { serverError BAD_ARGUMENTS }
    INSERT INTO by_year_signed VALUES (-1, 1); -- { serverError BAD_ARGUMENTS }
    -- The rows of a block are not inserted if one of them is refused.
    INSERT INTO by_year VALUES (2022, 0), (4294969319, 1); -- { serverError BAD_ARGUMENTS }
    INSERT INTO by_year VALUES (2023, 1), (9999, 2);
    SELECT * FROM by_year ORDER BY year;

    CREATE TABLE by_number (int UInt64, x Int64) ENGINE = KDB('$DIR/numbers', 't') PARTITION BY int;
    INSERT INTO by_number VALUES (9223372036854775808, 1); -- { serverError CANNOT_CONVERT_TYPE }
    INSERT INTO by_number VALUES (18446744073709551615, 1); -- { serverError CANNOT_CONVERT_TYPE }
    INSERT INTO by_number VALUES (2147483647, 1), (0, 2);
    SELECT * FROM by_number ORDER BY int;

    SELECT '--- The types of the values of the partitions';
    INSERT INTO FUNCTION kdb('$DIR/types', 't') PARTITION BY int SELECT 5.7 AS int, 1 AS x; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/types', 't') PARTITION BY year SELECT '2024' AS year, 1 AS x; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/types', 't') PARTITION BY date SELECT '2024-03-04' AS date, 1 AS x; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/types', 't') PARTITION BY date SELECT toDateTime('2024-03-04 00:00:00', 'UTC') AS date, 1 AS x; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/types', 't') PARTITION BY month SELECT 202403 AS month, 1 AS x; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/types', 't') PARTITION BY date SELECT CAST(NULL AS Nullable(Date32)) AS date, 1 AS x; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
"

[ -e "$DIR/types" ] && echo "Something is created" || echo "Nothing is created"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/types', 'dates') PARTITION BY date SELECT toDate('2024-03-04') AS date, 1 AS x;
    INSERT INTO FUNCTION kdb('$DIR/types', 'dates') PARTITION BY date SELECT toNullable(toDate32('2024-03-05')) AS date, 2 AS x;
    SELECT * FROM kdb('$DIR/types', 'dates') ORDER BY date;
    INSERT INTO FUNCTION kdb('$DIR/small', 't') PARTITION BY year SELECT toUInt8(99) AS year, toLowCardinality('a') AS s;
    SELECT * FROM kdb('$DIR/small', 't');
"

echo "--- The partitions of the tables"
ls "$DIR/years" | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $/\n/'
ls "$DIR/numbers" | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $/\n/'
ls "$DIR/small" | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $/\n/'

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE all_columns;
    DROP TABLE by_number;
    DROP TABLE by_year;
    DROP TABLE by_year_signed;
    DROP TABLE fewer;
    DROP TABLE more;
    DROP TABLE other_order;
"

rm -rf "$DIR"
