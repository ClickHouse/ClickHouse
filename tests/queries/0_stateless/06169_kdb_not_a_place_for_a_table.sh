#!/usr/bin/env bash

# Where a kdb+ table is not created: in a directory with the files of something else, under the name of the list of symbols.
# And what is not a table: a table in a file with a column that has no name.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR/db/t" "$DIR/db/2024.01.01/t" "$DIR/db/2024.01.03" "$DIR/empty/t" "$DIR/empty/2024.01.01/p"

echo "junk" > "$DIR/db/t/unrelated"
# A file with the name of a column and no list of the columns: the files of something else as well.
echo "junk" > "$DIR/db/2024.01.01/t/x"
# A file in place of the directory of a table.
echo "junk" > "$DIR/db/2024.01.03/t"

function files_of()
{
    echo "$1: $(ls -A "$DIR/$1" | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $//')"
}

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A directory with the files of something else';
    INSERT INTO FUNCTION kdb('$DIR/db', 't') SELECT 1 AS x; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/db/t') SELECT 1 AS x; -- { serverError BAD_ARGUMENTS }
    -- An INSERT of no rows creates a table as well.
    INSERT INTO FUNCTION kdb('$DIR/db', 't') SELECT 1 AS x WHERE 0; -- { serverError BAD_ARGUMENTS }

    SELECT '--- In a partition';
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY date SELECT toDate32('2024-01-01') AS date, 1 AS x; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY date SELECT toDate32('2024-01-03') AS date, 1 AS x; -- { serverError BAD_ARGUMENTS }
    -- The rows of the block that are for another partition are not written either.
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY date
        SELECT toDate32('2024-01-05') - number * 4 AS date, 1 AS x FROM numbers(2); -- { serverError BAD_ARGUMENTS }
"
files_of db
files_of db/t
files_of db/2024.01.01/t

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- An empty directory is a place for a table';
    INSERT INTO FUNCTION kdb('$DIR/empty', 't') SELECT 1 AS x;
    INSERT INTO FUNCTION kdb('$DIR/empty', 'p') PARTITION BY date SELECT toDate32('2024-01-01') AS date, 2 AS x;
    SELECT * FROM kdb('$DIR/empty', 't');
    SELECT * FROM kdb('$DIR/empty', 'p');

    SELECT '--- The name of the list of symbols is not a name for a table with symbols';
    INSERT INTO FUNCTION kdb('$DIR/s1', 'sym') PARTITION BY date
        SELECT toDate32('2024-01-01') AS date, toLowCardinality('s') AS y; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/s1', 'sym') SELECT toLowCardinality('s') AS y; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/s1/sym') SELECT toLowCardinality('s') AS y; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/s1/2024.01.01/sym') SELECT toLowCardinality('s') AS y; -- { serverError BAD_ARGUMENTS }
"
[ -e "$DIR/s1" ] || echo "Nothing is left of these tables"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    -- Another table of the same database is fine.
    INSERT INTO FUNCTION kdb('$DIR/s1', 'trade') PARTITION BY date SELECT toDate32('2024-01-01') AS date, toLowCardinality('s') AS y;
    SELECT * FROM kdb('$DIR/s1', 'trade');
"
files_of s1

# A table that is created before the file is there: a table over the file is not created, see below.
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "CREATE TABLE flat_b (b Int64) ENGINE = KDB('$DIR/flat')"

# A table in a file with the columns `` and `b`, as kdb+ serializes it.
printf '\xff\x01\x62\x00\x63\x0b\x00\x02\x00\x00\x00\x00b\x00\x00\x00\x02\x00\x00\x00' > "$DIR/flat"
printf '\x07\x00\x02\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x02\x00\x00\x00\x00\x00\x00\x00' >> "$DIR/flat"
printf '\x07\x00\x02\x00\x00\x00\x03\x00\x00\x00\x00\x00\x00\x00\x04\x00\x00\x00\x00\x00\x00\x00' >> "$DIR/flat"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A column without a name';
    DESCRIBE kdb('$DIR/flat'); -- { serverError INCORRECT_DATA }
    SELECT * FROM kdb('$DIR/flat'); -- { serverError INCORRECT_DATA }
    SELECT count() FROM kdb('$DIR/flat'); -- { serverError INCORRECT_DATA }
    SELECT b FROM flat_b; -- { serverError INCORRECT_DATA }
    DROP TABLE flat_b;
    -- The file is loaded to compare the columns of a new table with its columns.
    CREATE TABLE flat_b (b Int64) ENGINE = KDB('$DIR/flat'); -- { serverError INCORRECT_DATA }
"

rm -rf "$DIR"
