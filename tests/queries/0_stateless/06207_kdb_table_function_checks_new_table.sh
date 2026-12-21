#!/usr/bin/env bash

# `CREATE TABLE ... AS kdb(...)` with a list of columns makes a `KDB` table whose storage is made on the first query
# to the table. So the query checks the definition itself, as a query with `ENGINE = KDB` does: the path, the columns
# that the kdb+ table has, and the types that a new kdb+ table can have. A table that is attached is not checked.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
# A directory that is not in the directory of the files of users. Nothing is written there.
OUTSIDE="$(realpath "${CLICKHOUSE_TMP:?}")/${CLICKHOUSE_TEST_UNIQUE_NAME:?}_outside"

# What the message tells about the column and about the columns that the kdb+ table has.
function message_of()
{
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "$1" 2>&1 | grep -o -m 1 'does not have the column.*' | sed "s/ *(NO_SUCH_COLUMN_IN_TABLE).*//"
}

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A kdb+ table that exists';
    INSERT INTO FUNCTION kdb('$DIR/db/t') SELECT number::Int64 AS x, toString(number) AS s FROM numbers(3);

    CREATE TABLE bad (y Int64) AS kdb('$DIR/db/t'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    CREATE TABLE bad (x Int64, s String, y Int64) AS kdb('$DIR/db/t'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    CREATE TABLE bad (x Int64, y Int64 DEFAULT 1) AS kdb('$DIR/db/t'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    -- The same queries with the engine.
    CREATE TABLE bad (y Int64) ENGINE = KDB('$DIR/db/t'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    CREATE TABLE bad (x Int64, s String, y Int64) ENGINE = KDB('$DIR/db/t'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    CREATE TABLE bad (x Int64, y Int64 DEFAULT 1) ENGINE = KDB('$DIR/db/t'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    EXISTS TABLE bad;

    -- A part of the columns, in another order and with other types, and the columns that the files tell.
    CREATE TABLE part (s String) AS kdb('$DIR/db/t');
    CREATE TABLE reordered (s Nullable(String), x Int32, y Int64 ALIAS x + 10) AS kdb('$DIR/db/t');
    CREATE TABLE inferred AS kdb('$DIR/db/t');
    SELECT * FROM part ORDER BY s;
    SELECT *, y FROM reordered ORDER BY x;
    SELECT * FROM inferred ORDER BY x;
"
message_of "CREATE TABLE bad (x Int64, y Int64) AS kdb('$DIR/db/t')"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A partitioned table';
    INSERT INTO FUNCTION kdb('$DIR/hdb', 'p') PARTITION BY date
    SELECT toDate32('2024-01-01') + number AS date, number::Int64 AS x, toLowCardinality(toString(number)) AS s FROM numbers(2);

    CREATE TABLE p_bad (date Date, y Int64) AS kdb('$DIR/hdb', 'p'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    -- The partitions of this table are dates.
    CREATE TABLE p_bad (month Date, x Int64) AS kdb('$DIR/hdb', 'p'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    EXISTS TABLE p_bad;

    CREATE TABLE p_part (s String, date Date) AS kdb('$DIR/hdb', 'p');
    SELECT * FROM p_part ORDER BY date;
"
message_of "CREATE TABLE p_bad (date Date, x Int64, y Int64) AS kdb('$DIR/hdb', 'p')"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A kdb+ table that does not exist';
    -- The first INSERT creates it, and it could not create a column of such a type.
    CREATE TABLE new_bad (m Map(String, Int64)) AS kdb('$DIR/db/new_bad'); -- { serverError NOT_IMPLEMENTED }
    CREATE TABLE new_bad (m Map(String, Int64)) ENGINE = KDB('$DIR/db/new_bad'); -- { serverError NOT_IMPLEMENTED }
    EXISTS TABLE new_bad;

    CREATE TABLE new (x Int64, s LowCardinality(String)) AS kdb('$DIR/db/new');
    INSERT INTO new VALUES (1, 'a'), (2, 'b');
    SELECT * FROM new ORDER BY x;
    SELECT * FROM kdb('$DIR/db/new') ORDER BY x;

    SELECT '--- A path outside of the directory of the files of users';
    CREATE TABLE outside (x Int64) AS kdb('$OUTSIDE/t'); -- { serverError DATABASE_ACCESS_DENIED }
    CREATE TABLE outside (x Int64) AS kdb('$OUTSIDE', 't'); -- { serverError DATABASE_ACCESS_DENIED }
    CREATE TABLE outside (x Int64) ENGINE = KDB('$OUTSIDE/t'); -- { serverError DATABASE_ACCESS_DENIED }
    EXISTS TABLE outside;

    SELECT '--- A table that is created before the files, and a table that is attached';
    CREATE TABLE later (x Int64, y Int64) AS kdb('$DIR/db/later');
    INSERT INTO FUNCTION kdb('$DIR/db/later') SELECT 1::Int64 AS x;
    SELECT x FROM later;
    SELECT y FROM later; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    -- The same definition is not taken for a new table now, and the table that has it is attached.
    CREATE TABLE later_bad (x Int64, y Int64) AS kdb('$DIR/db/later'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    DETACH TABLE later;
    ATTACH TABLE later;
    SELECT x FROM later;
    SELECT * FROM later; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE inferred;
    DROP TABLE later;
    DROP TABLE new;
    DROP TABLE p_part;
    DROP TABLE part;
    DROP TABLE reordered;
"

rm -rf "$DIR"
