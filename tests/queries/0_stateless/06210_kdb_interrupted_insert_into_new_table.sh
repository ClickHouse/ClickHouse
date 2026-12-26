#!/usr/bin/env bash

# A new kdb+ table, or a table in a new partition, is written in a directory next to its place, with another name,
# and the directory gets the name of the table when the table is complete. So what an `INSERT` that was interrupted
# leaves is not in the place of the table: the next `INSERT` creates the table and does not touch what was left.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

# The files and the directories of a directory. The directory where a table is written has a random number in its name.
function files()
{
    (cd "$1" && find . -mindepth 1 | sed -E 's/\.[0-9a-f]{16}\.tmp/.NUMBER.tmp/' | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $/\n/')
}

echo '--- An INSERT that is stopped in the middle of a new table'
# A database with a list of symbols.
$CLICKHOUSE_LOCAL --enable_kdb 1 -q "INSERT INTO FUNCTION kdb('$DIR/db', 'other') SELECT toLowCardinality('a') AS s"

# Something else holds the lock of the list of symbols, as kdb+ does while it appends to it.
mkfifo "$DIR/locked"
python3 -c "
import fcntl, sys, time
with open(sys.argv[1], 'ab') as f:
    fcntl.lockf(f, fcntl.LOCK_EX)
    with open(sys.argv[2], 'w') as ready:
        ready.write('locked\n')
    time.sleep(600)
" "$DIR/db/sym" "$DIR/locked" &
pid_of_lock=$!
read -r _ < "$DIR/locked"

# The INSERT has created the file of the first column, and it waits for the lock to append a symbol for the second one.
$CLICKHOUSE_LOCAL --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/db', 't') SELECT number::Int64 AS x, toLowCardinality('b') AS s FROM numbers(3)
" > /dev/null 2>&1 &
pid_of_insert=$!
while [ -z "$(find "$DIR/db" -path '*.tmp/x')" ] && kill -0 "$pid_of_insert" 2> /dev/null
do
    sleep 0.1
done

kill -KILL "$pid_of_insert" 2> /dev/null
wait "$pid_of_insert" 2> /dev/null
kill "$pid_of_lock"
wait "$pid_of_lock" 2> /dev/null
rm "$DIR/locked"

echo "What is left: $(files "$DIR/db")"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    -- There is no table, and the next INSERT creates it.
    SELECT * FROM kdb('$DIR/db', 't'); -- { serverError CANNOT_EXTRACT_TABLE_STRUCTURE }
    INSERT INTO FUNCTION kdb('$DIR/db', 't') SELECT number::Int64 AS x, toLowCardinality('b') AS s FROM numbers(3);
    INSERT INTO FUNCTION kdb('$DIR/db/t') SELECT 3::Int64 AS x, toLowCardinality('c') AS s;
    SELECT * FROM kdb('$DIR/db', 't') ORDER BY x;
"
echo "With the table: $(files "$DIR/db")"

echo '--- The same in a partition'
# What is left of a table in a partition: also with all files, if the INSERT was stopped at its very end.
mkdir -p "$DIR/hdb/2024.01.01/p.0123456789abcdef.tmp" "$DIR/hdb/2024.01.02/p.fedcba9876543210.tmp"
echo 'junk' > "$DIR/hdb/2024.01.01/p.0123456789abcdef.tmp/x"
cp "$DIR/db/t/.d" "$DIR/db/t/x" "$DIR/hdb/2024.01.02/p.fedcba9876543210.tmp/"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/hdb', 'p') PARTITION BY date
    SELECT toDate32('2024-01-01') + number AS date, number::Int64 AS x FROM numbers(3);
    SELECT * FROM kdb('$DIR/hdb', 'p') ORDER BY date;
"
files "$DIR/hdb"

echo '--- An INSERT that fails leaves nothing'
mkdir -p "$DIR/new/empty"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    -- The second column cannot be written, and the files of the first one are there by then.
    INSERT INTO FUNCTION kdb('$DIR/new/failed') SELECT 1::Int64 AS x, ['x', 'y']::Array(FixedString(1)) AS bad; -- { serverError NOT_IMPLEMENTED }
    INSERT INTO FUNCTION kdb('$DIR/new/empty') SELECT 1::Int64 AS x, ['x', 'y']::Array(FixedString(1)) AS bad; -- { serverError NOT_IMPLEMENTED }
    INSERT INTO FUNCTION kdb('$DIR/new', 'parted') PARTITION BY int
        SELECT number AS int, 1::Int64 AS x, ['x', 'y']::Array(FixedString(1)) AS bad FROM numbers(2); -- { serverError NOT_IMPLEMENTED }
"
files "$DIR/new"

echo '--- An empty directory in the place of the table, and a slash after the name'
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/new/empty') SELECT 1::Int64 AS x;
    INSERT INTO FUNCTION kdb('$DIR/new/slash/') SELECT 2::Int64 AS x;
    INSERT INTO FUNCTION kdb('$DIR/new/slash/') SELECT 3::Int64 AS x;
    SELECT * FROM kdb('$DIR/new/empty');
    SELECT * FROM kdb('$DIR/new/slash') ORDER BY x;
"
files "$DIR/new"

echo '--- A symbolic link is not a place for a new table, and a link on the way to it is followed'
mkdir -p "$DIR/target/empty"
ln -s "$DIR/target/empty" "$DIR/link_to_empty"
ln -s "$DIR/target" "$DIR/link"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/link_to_empty') SELECT 1::Int64 AS x; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (x Int64) ENGINE = KDB('$DIR/link_to_empty'); -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/link/t') SELECT 4::Int64 AS x;
    SELECT * FROM kdb('$DIR/link/t');
    -- A table that is there is written through a link to it.
    INSERT INTO FUNCTION kdb('$DIR/target/empty') SELECT 5::Int64 AS x;
    INSERT INTO FUNCTION kdb('$DIR/link_to_empty') SELECT 6::Int64 AS x;
    SELECT * FROM kdb('$DIR/link_to_empty') ORDER BY x;
"
files "$DIR/target"

rm -rf "$DIR"
