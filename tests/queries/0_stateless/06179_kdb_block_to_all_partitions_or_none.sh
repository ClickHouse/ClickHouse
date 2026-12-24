#!/usr/bin/env bash

# A block of rows is written to all partitions of a kdb+ table or to none: a value that cannot be written is found
# before the files of any partition are changed. What a block that failed has created is removed, but not the list
# of symbols of the database: it stays with the new symbols, also if it was created for the rows of the block,
# because another program can refer to its symbols as soon as they are in the file
# (see `06225_kdb_new_list_of_symbols_stays_after_write_error`).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

# The files of a directory with their sizes, and its directories.
function files()
{
    [ -d "$1" ] || return 0
    (
        cd "$1" || exit
        find . -mindepth 1 | LC_ALL=C sort | while read -r file
        do
            if [ -d "$file" ]; then echo "$file/"; else echo "$file $(wc -c < "$file" | tr -d ' ')"; fi
        done
    )
}

# The names of a list of symbols.
function symbols()
{
    python3 -c "
import sys
print(' '.join(name.decode() for name in open(sys.argv[1], 'rb').read()[8:].split(b'\0')[:-1]))" "$1"
}

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A new table: the rows of the second partition cannot be written';
    CREATE TABLE new_table (date Date32, s LowCardinality(String), x Int64) ENGINE = KDB('$DIR/new', 't') PARTITION BY date;
    INSERT INTO new_table VALUES ('2024-01-01', 'good', 1), ('2024-01-02', 'bad\0symbol', 2); -- { serverError BAD_ARGUMENTS }
"
# Only the list of symbols, with the symbol of the row that could be written.
echo "what is left: $(files "$DIR/new" | tr '\n' ' ' | sed 's/ $//'), symbols: $(symbols "$DIR/new/sym")"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- The first INSERT into a new table: the second column cannot be written';
    INSERT INTO FUNCTION kdb('$DIR/first/t')
        SELECT toLowCardinality('a') AS s, ['x', 'y']::Array(FixedString(1)) AS bad; -- { serverError NOT_IMPLEMENTED }
    INSERT INTO FUNCTION kdb('$DIR/first_partitioned', 't') PARTITION BY date
        SELECT toDate32('2024-01-01') + number AS date, toLowCardinality('a') AS s, ['x', 'y']::Array(FixedString(1)) AS bad
        FROM numbers(2); -- { serverError NOT_IMPLEMENTED }
"
# The directories of the tables and of the partitions that the queries created are removed as well:
# a list of symbols is in the directory of its database.
echo "what is left: $(files "$DIR/first" | tr '\n' ' ' | sed 's/ $//') and $(files "$DIR/first_partitioned" | tr '\n' ' ' | sed 's/ $//')"
echo "of all three queries: $(files "$DIR" | tr '\n' ' ' | sed 's/ $//')"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A table with rows: a partition that exists, a new partition, and a partition whose rows cannot be written';
    CREATE TABLE existing (date Date32, s LowCardinality(String), l Array(LowCardinality(String)), x Int64)
        ENGINE = KDB('$DIR/existing', 't') PARTITION BY date;
    INSERT INTO existing VALUES ('2024-01-01', 'a', ['p'], 1), ('2024-01-02', 'b', [], 2);
"
files "$DIR/existing" > "$DIR/before.txt"
cat "$DIR/before.txt"
echo "symbols: $(symbols "$DIR/existing/sym")"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO existing VALUES
        ('2024-01-01', 'c', ['q'], 3), ('2024-01-03', 'd', ['r'], 4), ('2024-01-02', 'bad\0symbol', [], 5); -- { serverError BAD_ARGUMENTS }
    INSERT INTO existing VALUES
        ('2024-01-03', 'e', ['s'], 6), ('2024-01-02', 'f', ['bad\0symbol'], 7); -- { serverError BAD_ARGUMENTS }
    SELECT * FROM existing ORDER BY date, x;
"
# The names that the blocks added to the list of symbols of the database stay: a list of symbols only grows.
files "$DIR/existing" | grep -v -F './sym ' > "$DIR/after.txt"
grep -v -F './sym ' "$DIR/before.txt" | diff - "$DIR/after.txt" && echo "the files of the table are as they were"
echo "symbols: $(symbols "$DIR/existing/sym")"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- The table can be written to after that';
    INSERT INTO existing VALUES ('2024-01-01', 'c', ['q'], 3), ('2024-01-03', 'd', ['r'], 4);
    SELECT * FROM existing ORDER BY date, x;

    SELECT '--- The second block of an INSERT fails: the list of symbols that the first block created stays with its rows';
    CREATE TABLE blocks (s LowCardinality(String), x Int64) ENGINE = KDB('$DIR/blocks/t');
    INSERT INTO blocks SELECT if(number = 0, 'good', 'bad\0symbol'), number FROM numbers(2)
        SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1, max_threads = 1,
            max_insert_threads = 1; -- { serverError BAD_ARGUMENTS }
    SELECT * FROM blocks;
"
echo "symbols: $(symbols "$DIR/blocks/sym")"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE blocks;
    DROP TABLE existing;
    DROP TABLE new_table;
"

rm -rf "$DIR"
