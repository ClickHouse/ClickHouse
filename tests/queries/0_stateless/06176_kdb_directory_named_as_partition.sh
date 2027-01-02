#!/usr/bin/env bash

# A kdb+ table that is told by one path is a table of the database in its parent directory, as it is with the directory
# and the name: the lists of symbols are there, also if the directory has the name of a partition (`2024`, `2024.01`, `17`).
# The directory of a table in a partition of a partitioned database is not a table by itself: its symbols are not found,
# and a new list of symbols is not created in place of the one that the rows of the table refer to.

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

for name in "2024" "2024.01" "2024.01.02" "17"
do
    echo "--- A database in the directory $name"
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "
        -- A database without symbols yet has nothing but the directories of its tables, as a partition does.
        INSERT INTO FUNCTION kdb('$DIR/root/$name', 'plain') SELECT 0 AS x;
        -- A table that is created by its path has its symbols in the same directory.
        INSERT INTO FUNCTION kdb('$DIR/root/$name/u') SELECT 4 AS x, toLowCardinality('c') AS s;
        INSERT INTO FUNCTION kdb('$DIR/root/$name', 't') SELECT 1 AS x, toLowCardinality('a') AS s;
        SELECT * FROM kdb('$DIR/root/$name/t');
        SELECT * FROM kdb('$DIR/root/$name/u');
        SELECT * FROM kdb('$DIR/root/$name', 'u');
        -- The symbols of the new rows go to the same list.
        INSERT INTO FUNCTION kdb('$DIR/root/$name/t') SELECT 2 AS x, toLowCardinality('b') AS s;
        INSERT INTO FUNCTION kdb('$DIR/root/$name', 't') SELECT 3 AS x, toLowCardinality('a') AS s;
        SELECT * FROM kdb('$DIR/root/$name/t') ORDER BY x;
        SELECT * FROM kdb('$DIR/root/$name', 't') ORDER BY x;
        CREATE TABLE by_path (x Int64, s LowCardinality(String)) ENGINE = KDB('$DIR/root/$name/t');
        INSERT INTO by_path VALUES (5, 'c');
        SELECT * FROM by_path ORDER BY x;
        DROP TABLE by_path;
    "
    list_files "$DIR/root"
    rm -rf "$DIR/root"
done

echo "--- The same files as a table of a partitioned database: its symbols would be in the directory of that database"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/root/2024', 't') SELECT 1 AS x, toLowCardinality('a') AS s;
    DESCRIBE kdb('$DIR/root', 't') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT year, x FROM kdb('$DIR/root', 't');
    SELECT s FROM kdb('$DIR/root', 't'); -- { serverError FILE_DOESNT_EXIST }
    INSERT INTO FUNCTION kdb('$DIR/root', 't') SELECT 2024 AS year, 2 AS x, toLowCardinality('b') AS s; -- { serverError FILE_DOESNT_EXIST }
    INSERT INTO FUNCTION kdb('$DIR/root', 't') SELECT 2025 AS year, 2 AS x, toLowCardinality('b') AS s; -- { serverError FILE_DOESNT_EXIST }
    SELECT * FROM kdb('$DIR/root/2024/t');
"
list_files "$DIR/root"

echo "--- The directory of a table in a partition of a database"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/db', 'trade') PARTITION BY date
        SELECT toDate32('2024-01-02') AS date, toInt64(100) AS size, toLowCardinality('AAPL') AS sym;
    -- The columns without symbols are read, and the symbols are not found: they are in the directory of the database.
    SELECT size FROM kdb('$DIR/db/2024.01.02/trade');
    SELECT sym FROM kdb('$DIR/db/2024.01.02/trade'); -- { serverError FILE_DOESNT_EXIST }
    SELECT * FROM kdb('$DIR/db/2024.01.02/trade'); -- { serverError FILE_DOESNT_EXIST }
    -- No list of symbols is created for the rows that are there, and no rows are left of the query.
    INSERT INTO FUNCTION kdb('$DIR/db/2024.01.02/trade') SELECT 200 AS size, toLowCardinality('MSFT') AS sym; -- { serverError FILE_DOESNT_EXIST }
    CREATE TABLE one_partition (size Int64, sym LowCardinality(String)) ENGINE = KDB('$DIR/db/2024.01.02/trade');
    INSERT INTO one_partition VALUES (300, 'TSLA'); -- { serverError FILE_DOESNT_EXIST }
    SELECT sum(size) FROM one_partition;
    DROP TABLE one_partition;
    -- The partition is read as a table of the database.
    SELECT * FROM kdb('$DIR/db', 'trade') WHERE date = '2024-01-02';
    INSERT INTO FUNCTION kdb('$DIR/db', 'trade') SELECT toDate32('2024-01-02') AS date, 200 AS size, toLowCardinality('MSFT') AS sym;
    SELECT * FROM kdb('$DIR/db', 'trade') WHERE date = '2024-01-02' ORDER BY size;
"
list_files "$DIR/db"

echo "--- The directory of a table in a partition of a segmented database"
mkdir -p "$DIR/sdb" "$DIR/segment"
echo "$DIR/segment" > "$DIR/sdb/par.txt"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/sdb', 'trade') PARTITION BY date
        SELECT toDate32('2024-01-02') AS date, toInt64(100) AS size, toLowCardinality('AAPL') AS sym;
    -- The list of symbols is in the directory of the database, and the partition is in the segment.
    SELECT sym FROM kdb('$DIR/segment/2024.01.02/trade'); -- { serverError FILE_DOESNT_EXIST }
    INSERT INTO FUNCTION kdb('$DIR/segment/2024.01.02/trade') SELECT 200 AS size, toLowCardinality('MSFT') AS sym; -- { serverError FILE_DOESNT_EXIST }
    SELECT * FROM kdb('$DIR/sdb', 'trade');
"
list_files "$DIR/sdb"
list_files "$DIR/segment"

rm -rf "$DIR"
