#!/usr/bin/env bash

# The column of the partitions of a kdb+ table is what the names of the directories tell: `date`, `month`, `year` or `int`.
# A `CREATE TABLE` that tells another kind with `PARTITION BY` than the files have is refused: the table would have a column
# that no query can read, and no `INSERT` could write to it. The same for a table that is not partitioned,
# and for a table that does not exist yet in a database with partitions of another kind.
# A definition that is already stored is not checked again: the table is loaded whatever the files have become.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A table in the partitions by date';
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY date SELECT toDate32('2024-01-01') AS date, 1 AS x;
    CREATE TABLE by_month (month Date32, x Int64) ENGINE = KDB('$DIR/db', 't') PARTITION BY month; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE by_year (year Int32, x Int64) ENGINE = KDB('$DIR/db', 't') PARTITION BY year; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE by_int (int Int32, x Int64) ENGINE = KDB('$DIR/db', 't') PARTITION BY int; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE by_date (date Date32, x Int64) ENGINE = KDB('$DIR/db', 't') PARTITION BY date;
    INSERT INTO by_date VALUES ('2024-01-02', 2);
    SELECT * FROM by_date ORDER BY date;

    SELECT '--- A table that does not exist yet in the database with partitions by date';
    CREATE TABLE new_by_month (month Date32, x Int64) ENGINE = KDB('$DIR/db', 'new') PARTITION BY month; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE new_by_int (int Int32, x Int64) ENGINE = KDB('$DIR/db', 'new') PARTITION BY int; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE new_by_date (date Date32, x Int64) ENGINE = KDB('$DIR/db', 'new') PARTITION BY date;
    INSERT INTO new_by_date VALUES ('2024-01-03', 3);
    SELECT * FROM new_by_date;

    SELECT '--- A table that is not partitioned';
    INSERT INTO FUNCTION kdb('$DIR/db', 'splayed') SELECT toDate32('2024-01-04') AS date, 4 AS x;
    CREATE TABLE splayed_by_date (date Date32, x Int64) ENGINE = KDB('$DIR/db', 'splayed') PARTITION BY date; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE splayed (date Date32, x Int64) ENGINE = KDB('$DIR/db', 'splayed');
    SELECT * FROM splayed;

    SELECT '--- The names of four digits are years or numbers, as the table tells, and nothing else';
    INSERT INTO FUNCTION kdb('$DIR/numbers', 't') PARTITION BY int SELECT 2024 AS int, 5 AS x;
    CREATE TABLE numbers_by_date (date Date32, x Int64) ENGINE = KDB('$DIR/numbers', 't') PARTITION BY date; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE numbers_by_month (month Date32, x Int64) ENGINE = KDB('$DIR/numbers', 't') PARTITION BY month; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE numbers_by_year (year Int32, x Int64) ENGINE = KDB('$DIR/numbers', 't') PARTITION BY year;
    CREATE TABLE numbers_by_int (int Int32, x Int64) ENGINE = KDB('$DIR/numbers', 't') PARTITION BY int;
    SELECT * FROM numbers_by_year;
    SELECT * FROM numbers_by_int;

    SELECT '--- A table that is already defined is loaded when the partitions of its database have become of another kind';
    CREATE TABLE late (month Date32, x Int64) ENGINE = KDB('$DIR/late', 't') PARTITION BY month;
    INSERT INTO FUNCTION kdb('$DIR/late', 'other') PARTITION BY date SELECT toDate32('2024-01-05') AS date, 6 AS x;
    DETACH TABLE late;
    ATTACH TABLE late;
    INSERT INTO late VALUES ('2024-01-01', 7); -- { serverError BAD_ARGUMENTS }
    CREATE TABLE late_again (month Date32, x Int64) ENGINE = KDB('$DIR/late', 't') PARTITION BY month; -- { serverError BAD_ARGUMENTS }

    SELECT '--- The tables that are created';
    SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name;
"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE by_date;
    DROP TABLE late;
    DROP TABLE new_by_date;
    DROP TABLE numbers_by_int;
    DROP TABLE numbers_by_year;
    DROP TABLE splayed;
"

rm -rf "$DIR"
