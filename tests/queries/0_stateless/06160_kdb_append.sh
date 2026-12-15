#!/usr/bin/env bash

# Inserts into the kdb+ tables that exist: the files tell the types, the columns have to match, and a failed check changes nothing.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"

# Prints the type of kdb+ in a file of a column: the byte at the offset 2, or at the offset 4082 if the file starts with a page.
function kdb_type()
{
    local offset=2
    [ "$(od -An -tx1 -N2 "$1" | tr -d ' \n')" = "fd20" ] && offset=4082
    echo "$(basename "$1") $(od -An -tu1 -j$offset -N1 "$1" | tr -d ' \n')"
}

function checksum_of_files()
{
    (cd "$1" && find . -type f | LC_ALL=C sort | xargs md5sum | md5sum)
}

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- The file tells the type';
    -- These two are created before the kdb+ table has files. It gets other columns than they have,
    -- and the queries to them tell that: a table with such columns is not created over a kdb+ table that exists.
    CREATE TABLE more (h Int16, e Float32, d Date32, s LowCardinality(String), str String, arr Array(Int32), more Int64) ENGINE = KDB('$DIR/t');
    CREATE TABLE other (h Int16, e Float32, d Date32, s LowCardinality(String), str String, other Array(Int32)) ENGINE = KDB('$DIR/t');
    CREATE TABLE t (h Int16, e Float32, d Date32, s LowCardinality(String), str String, arr Array(Int32)) ENGINE = KDB('$DIR/t');
    INSERT INTO t VALUES (1, 1.5, '2024-01-01', 'a', 'x', [1]);

    -- A table with other types over the same files: the values are converted to the types of the files.
    CREATE TABLE wide
    (
        h Nullable(Int64), e Nullable(Float64), d Nullable(DateTime('UTC')), s Nullable(String), str Nullable(FixedString(3)), arr Array(Nullable(UInt64))
    )
    ENGINE = KDB('$DIR/t');
    INSERT INTO wide VALUES (2, 2, '2024-01-02 12:00:00', 'b', 'y', [2, 3]), (NULL, NULL, NULL, NULL, NULL, [NULL]);

    -- The columns of a query go to the columns of the table function by position, and are converted as any INSERT does it.
    INSERT INTO FUNCTION kdb('$DIR/t') SELECT 3::UInt64, 3.5::Float64, '2024-01-03'::Date, 'a'::Enum8('a' = 1), 'z'::FixedString(3), []::Array(Int8);

    SELECT * FROM t ORDER BY str;
    SELECT * FROM wide ORDER BY str;
    SELECT * FROM kdb('$DIR/t') ORDER BY str;
"
for column in h e d s str arr
do
    kdb_type "$DIR/t/$column"
done | tr '\n' ',' | sed 's/,$/\n/'

BEFORE=$(checksum_of_files "$DIR/t")

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- What cannot be inserted';
    -- A value that the type of the file cannot hold.
    INSERT INTO wide VALUES (100000, 1, '2024-01-01 00:00:00', 'a', 'x', [1]); -- { serverError CANNOT_CONVERT_TYPE }
    INSERT INTO wide VALUES (1, 1, '2024-01-01 00:00:00', 'a', 'x', [10000000000]); -- { serverError CANNOT_CONVERT_TYPE }
    -- A symbol with a zero byte. It is found after the columns before it are prepared.
    INSERT INTO wide VALUES (1, 1, '2024-01-01 00:00:00', 'a\0b', 'x', [1]); -- { serverError BAD_ARGUMENTS }
    -- All columns of the table and nothing else.
    INSERT INTO FUNCTION kdb('$DIR/t') SELECT 1, 2, today(), 'a', 'x'; -- { serverError NUMBER_OF_COLUMNS_DOESNT_MATCH }
    CREATE TABLE fewer (h Int16, e Float32) ENGINE = KDB('$DIR/t');
    INSERT INTO fewer VALUES (1, 1); -- { serverError BAD_ARGUMENTS }
    INSERT INTO more VALUES (1, 1, '2024-01-01', 'a', 'x', [1], 1); -- { serverError BAD_ARGUMENTS }
    INSERT INTO other VALUES (1, 1, '2024-01-01', 'a', 'x', [1]); -- { serverError BAD_ARGUMENTS }
    -- The name of a column is the name of a file.
    INSERT INTO FUNCTION kdb('$DIR/names') SELECT 1 AS \`a/b\`; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/names') SELECT 1 AS \`..\`; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/names') SELECT 1 AS \`.d\`; -- { serverError BAD_ARGUMENTS }
"

[ "$BEFORE" = "$(checksum_of_files "$DIR/t")" ] && echo "The files are the same" || echo "The files are different"
[ -e "$DIR/names" ] && echo "The directory of a table that was not created is left" || echo "Nothing is left of a table that was not created"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A table that was not created leaves nothing';
    -- The last column fails after the files of the first one are created, with the file of the symbols of its lists.
    INSERT INTO FUNCTION kdb('$DIR/failed') SELECT [toLowCardinality('a')] AS syms, toLowCardinality('a\0b') AS s; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/failed_db', 't') PARTITION BY date
        SELECT toDate32('2024-01-01') AS date, [toLowCardinality('a')] AS syms, toLowCardinality('a\0b') AS s; -- { serverError BAD_ARGUMENTS }
"
if [ -e "$DIR/failed" ] || [ -e "$DIR/failed_db" ]; then echo "Something is left"; else echo "Nothing is left"; fi

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    -- So the next INSERT creates the table, and the database is not partitioned by date.
    INSERT INTO FUNCTION kdb('$DIR/failed') SELECT [toLowCardinality('a')] AS syms, toLowCardinality('b') AS s;
    SELECT * FROM kdb('$DIR/failed');
    INSERT INTO FUNCTION kdb('$DIR/failed_db', 't') PARTITION BY int SELECT 1 AS int, [toLowCardinality('a')] AS syms;
    SELECT * FROM kdb('$DIR/failed_db', 't');

    SELECT '--- A partition that cannot be created';
    INSERT INTO FUNCTION kdb('$DIR/gap_db', 't') PARTITION BY date SELECT toDate32('2024-01-02') AS date, [1] AS arr;
"
# A directory in place of the file of a column, in a partition that the table does not have yet.
# A table is created in a directory that has nothing, so nothing is added to this one.
mkdir -p "$DIR/gap_db/2024.01.01/t/arr"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/gap_db', 't') PARTITION BY date SELECT toDate32('2024-01-01') AS date, [2] AS arr; -- { serverError BAD_ARGUMENTS }
"
ls -A "$DIR/gap_db/2024.01.01/t" | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $/\n/'

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT count() FROM t;

    SELECT '--- The columns of a table are found by their names';
    SELECT * FROM fewer ORDER BY h;
    SELECT h, more FROM more; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    SELECT h FROM more ORDER BY h;
    DROP TABLE fewer;
    DROP TABLE more;
    DROP TABLE other;
    DROP TABLE wide;

    SELECT '--- An insert of no rows creates a table';
    INSERT INTO FUNCTION kdb('$DIR/empty') SELECT 1::Int64 AS x, 'a' AS s, ['b'] AS arr, toLowCardinality('c') AS sym WHERE 0;
    -- Nothing tells what the lists of a column are made of, if there are no lists: they are strings then.
    DESCRIBE kdb('$DIR/empty') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT count() FROM kdb('$DIR/empty');
    SELECT * FROM kdb('$DIR/empty');
    INSERT INTO FUNCTION kdb('$DIR/empty') SELECT 1::Int64 AS x, 'a' AS s, ['b'] AS arr, toLowCardinality('c') AS sym WHERE 0;
    -- The query that inserts tells it.
    INSERT INTO FUNCTION kdb('$DIR/empty') SELECT 1::Int64, 'a', ['b'], 'c';
    SELECT * FROM kdb('$DIR/empty');
    DESCRIBE kdb('$DIR/empty') SETTINGS describe_compact_output = 1 FORMAT TSV;

    SELECT '--- A table that is declared and is not created yet';
    CREATE TABLE later (x Int64, s LowCardinality(String)) ENGINE = KDB('$DIR/later');
    SELECT count() FROM later; -- { serverError FILE_DOESNT_EXIST }
    INSERT INTO later VALUES (1, 'a');
    SELECT * FROM later;
    DROP TABLE later;
    -- The files are not of the table: they stay.
    SELECT * FROM kdb('$DIR/later');

    SELECT '--- The tables of a directory have one list of symbols';
    INSERT INTO FUNCTION kdb('$DIR/empty') SELECT 2, 'b', ['c', 'd'], 'new';
    INSERT INTO FUNCTION kdb('$DIR/later') SELECT 2, 'c';
    SELECT x, sym FROM kdb('$DIR/empty') ORDER BY x;
    SELECT x, s FROM kdb('$DIR/later') ORDER BY x;
    SELECT h, s FROM t ORDER BY str;
"

echo "--- Inserts at the same time"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "INSERT INTO FUNCTION kdb('$DIR/many') SELECT toInt64(0) AS id, toLowCardinality('first') AS sym, 'first' AS str"
for i in {1..8}
do
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "
        INSERT INTO FUNCTION kdb('$DIR/many')
            SELECT number AS id, toLowCardinality('s$i' || toString(number % 50)) AS sym, repeat('$i', number % 20) AS str FROM numbers(2000)
            SETTINGS max_block_size = 100, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0" &
done
wait

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT count(), sum(id), uniqExact(sym), sum(length(str)) FROM kdb('$DIR/many');
    SELECT count() FROM kdb('$DIR/many') WHERE id > 0 AND sym != 's' || substring(str, 1, 1) || toString(id % 50) AND str != '';
    SELECT count() FROM kdb('$DIR/many') WHERE length(str) != id % 20 AND id > 0;

    DROP TABLE t;
"

rm -rf "$DIR"
