#!/usr/bin/env bash

# The file `.d` with the list of the columns of a kdb+ table: it tells that a directory is a table, so it appears
# as a whole when a table is created, and a file that is not complete is an error and not a table without columns.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR/db/2/t"

# What an INSERT that was interrupted when it was writing the list of the columns of a partition could leave.
echo -n "garbage" > "$DIR/db/2/t/.d.tmp"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/t') SELECT 1 AS a, 2 AS b;
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY int SELECT number AS int, 10 AS a FROM numbers(3);
"

echo "--- The files of the new tables"
ls -A "$DIR/t" | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $/\n/'
ls -A "$DIR/db/2/t" | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $/\n/'
[ -z "$(find "$DIR" -name '.d.tmp')" ] && echo "No file with the temporary name is left"

echo "--- The number of the names in the header is not looked at: kdb+ writes zero there for many tables"
printf '\xff\x01\x0b\x00\x00\x00\x00\x00a\x00b\x00' > "$DIR/t/.d"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT * FROM kdb('$DIR/t');
    INSERT INTO FUNCTION kdb('$DIR/t') SELECT 3 AS a, 4 AS b;
    SELECT * FROM kdb('$DIR/t') ORDER BY a;
"

function check_incomplete()
{
    cp "$DIR/t/.d" "$DIR/db/1/t/.d"
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "
        SELECT * FROM kdb('$DIR/t'); -- { serverError INCORRECT_DATA }
        DESCRIBE kdb('$DIR/t'); -- { serverError INCORRECT_DATA }
        INSERT INTO FUNCTION kdb('$DIR/t') SELECT 5 AS a, 6 AS b; -- { serverError INCORRECT_DATA }
        -- The other partitions are fine, but the rows of the table are not all there.
        SELECT count() FROM kdb('$DIR/db', 't'); -- { serverError INCORRECT_DATA }
        -- Not the rows themselves: the rows of the other partitions can be there before the error.
        SELECT sum(a) FROM kdb('$DIR/db', 't'); -- { serverError INCORRECT_DATA }
        INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY int SELECT 1 AS int, 11 AS a; -- { serverError INCORRECT_DATA }
    "
}

echo "--- An empty file"
: > "$DIR/t/.d"
check_incomplete

echo "--- A header that is cut"
printf '\xff\x01\x0b' > "$DIR/t/.d"
check_incomplete

echo "--- A list without names"
printf '\xff\x01\x0b\x00\x02\x00\x00\x00' > "$DIR/t/.d"
check_incomplete

echo "--- A name that is cut"
printf '\xff\x01\x0b\x00\x02\x00\x00\x00a\x00b' > "$DIR/t/.d"
check_incomplete

echo "--- The files are as they were"
ls -A "$DIR/t" | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $/\n/'
ls -A "$DIR/db/1/t" | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $/\n/'

echo "--- With the lists back"
printf '\xff\x01\x0b\x00\x02\x00\x00\x00a\x00b\x00' > "$DIR/t/.d"
cp "$DIR/db/2/t/.d" "$DIR/db/1/t/.d"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT * FROM kdb('$DIR/t') ORDER BY a;
    SELECT * FROM kdb('$DIR/db', 't') ORDER BY int;
"

rm -rf "$DIR"
