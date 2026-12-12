#!/usr/bin/env bash

# What tells the kind of the partitions of a kdb+ table where the names of the directories do not,
# and what the conditions of a query on the columns of a partitioned table choose the partitions by.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- Partitions by number with names of four digits';
    CREATE TABLE by_number (int Int64, x Int64) ENGINE = KDB('$DIR/db', 't') PARTITION BY int;
    INSERT INTO by_number VALUES (1000, 7);
    SELECT * FROM by_number ORDER BY int, x;
    INSERT INTO by_number VALUES (1001, 8), (1000, 9);
    SELECT * FROM by_number ORDER BY int, x;
    SELECT * FROM by_number WHERE int = 1001;
    SELECT count() FROM by_number;

    SELECT '--- The columns are found with PARTITION BY as well';
    CREATE TABLE by_number_found ENGINE = KDB('$DIR/db', 't') PARTITION BY int;
    SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'by_number_found' ORDER BY position;
    SELECT * FROM by_number_found ORDER BY int, x;

    SELECT '--- Without PARTITION BY such names are years, as they are for kdb+';
    DESCRIBE kdb('$DIR/db', 't') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT * FROM kdb('$DIR/db', 't') ORDER BY year, x;

    SELECT '--- An INSERT into the table function tells the kind as well';
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY int SELECT 1002 AS int, 10 AS x;
    INSERT INTO FUNCTION kdb('$DIR/db', 'other') PARTITION BY int SELECT 1003 AS int, 11 AS x;
    SELECT * FROM by_number ORDER BY int, x;
    SELECT * FROM kdb('$DIR/db', 'other');
    -- The names can be years for another query.
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY year SELECT 2024 AS year, 12 AS x;
    -- They cannot be dates or months.
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY date SELECT toDate32('2024-01-01') AS date, 1 AS x; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/db', 'new') PARTITION BY month SELECT toDate32('2024-01-01') AS month, 1 AS x; -- { serverError BAD_ARGUMENTS }
    SELECT * FROM by_number ORDER BY int, x;

    SELECT '--- With another name the partitions are numbers for everything';
    INSERT INTO by_number VALUES (5, 13);
    DESCRIBE kdb('$DIR/db', 't') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT * FROM kdb('$DIR/db', 't') ORDER BY int, x;
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY year SELECT 2025 AS year, 1 AS x; -- { serverError BAD_ARGUMENTS }

    DROP TABLE by_number;
    DROP TABLE by_number_found;
"

ls "$DIR/db" | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $/\n/'

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- The conditions on the other columns do not choose the partitions';
    CREATE TABLE filtered (date Date32, _kdb_part_index UInt64, _part_index UInt64, x Int64)
        ENGINE = KDB('$DIR/fdb', 't') PARTITION BY date;
    INSERT INTO filtered VALUES ('2024-01-01', 42, 1, 1), ('2024-01-02', 0, 0, 2), ('2024-01-03', 1, 2, 3);
    SELECT * FROM filtered WHERE _kdb_part_index = 42;
    SELECT * FROM filtered WHERE _kdb_part_index = 0;
    SELECT * FROM filtered WHERE _part_index = 2;
    SELECT * FROM filtered WHERE _kdb_part_index = 1 AND date > '2024-01-01';
    SELECT * FROM filtered WHERE _kdb_part_index = 1 AND date < '2024-01-03';
    SELECT * FROM filtered WHERE _kdb_part_index = 42 OR date = '2024-01-02' ORDER BY date;
    DROP TABLE filtered;

    SELECT '--- A partition in two segments';
    INSERT INTO FUNCTION kdb('$DIR/segment1/2024.01.01/t') SELECT 1 AS x;
    INSERT INTO FUNCTION kdb('$DIR/segment2/2024.01.01/t') SELECT 2 AS x;
    INSERT INTO FUNCTION kdb('$DIR/segment2/2024.01.02/t') SELECT 3 AS x;
"

mkdir "$DIR/sdb"
printf '%s\n%s\n' "$DIR/segment1" "$DIR/segment2" > "$DIR/sdb/par.txt"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT * FROM kdb('$DIR/sdb', 't') ORDER BY date, x;
    SELECT * FROM kdb('$DIR/sdb', 't') WHERE date = '2024-01-01' ORDER BY x;
    SELECT * FROM kdb('$DIR/sdb', 't') WHERE date != '2024-01-01' ORDER BY x;
    SELECT count() FROM kdb('$DIR/sdb', 't') WHERE date > '2024-01-02';
"

rm -rf "$DIR"
