#!/usr/bin/env bash

# The list of the columns of a kdb+ table is the file `.d` in the directory of the table. A directory with this name
# is not that file: the directory around it is not a table, and a table is not created there, because it is not empty.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR/db/t/.d" "$DIR/splayed/.d" "$DIR/parted/2024.01.02/t/.d"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A table of a database';
    CREATE TABLE in_database (x Int64) ENGINE = KDB('$DIR/db', 't'); -- { serverError BAD_ARGUMENTS }
    SELECT count() FROM kdb('$DIR/db', 't'); -- { serverError CANNOT_EXTRACT_TABLE_STRUCTURE }
    INSERT INTO FUNCTION kdb('$DIR/db', 't') SELECT 1 AS x; -- { serverError BAD_ARGUMENTS }

    SELECT '--- A table by the path of its directory';
    CREATE TABLE by_path (x Int64) ENGINE = KDB('$DIR/splayed'); -- { serverError BAD_ARGUMENTS }
    SELECT count() FROM kdb('$DIR/splayed'); -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/splayed') SELECT 1 AS x; -- { serverError BAD_ARGUMENTS }

    SELECT '--- A partition of a table';
    CREATE TABLE partitioned (date Date32, x Int64) ENGINE = KDB('$DIR/parted', 't') PARTITION BY date;
    SELECT count() FROM partitioned; -- { serverError FILE_DOESNT_EXIST }
    INSERT INTO partitioned VALUES ('2024-01-02', 1); -- { serverError BAD_ARGUMENTS }
    INSERT INTO partitioned VALUES ('2024-01-03', 2);
    SELECT * FROM partitioned ORDER BY date;
"

echo "--- Without that directory, the tables are created"
rmdir "$DIR/db/t/.d" "$DIR/splayed/.d" "$DIR/parted/2024.01.02/t/.d"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    CREATE TABLE in_database (x Int64) ENGINE = KDB('$DIR/db', 't');
    CREATE TABLE by_path (x Int64) ENGINE = KDB('$DIR/splayed');
    INSERT INTO in_database VALUES (1);
    INSERT INTO by_path VALUES (2);
    INSERT INTO partitioned VALUES ('2024-01-02', 1);
    SELECT * FROM in_database;
    SELECT * FROM by_path;
    SELECT * FROM partitioned ORDER BY date;
"
find "$DIR" -name .d -type f | sed "s|$DIR/||" | sort

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE by_path;
    DROP TABLE in_database;
    DROP TABLE partitioned;
"

rm -rf "$DIR"
