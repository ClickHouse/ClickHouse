#!/usr/bin/env bash

# A partition of a segmented kdb+ database can be in several segments: its rows are the rows of all of them.
# But if two paths lead to one directory (a segment has a symbolic link to a partition of another segment),
# the rows of the directory would be read twice, like the rows of a segment that `par.txt` lists twice. It is an error.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR/db" "$DIR/seg1" "$DIR/seg2"
printf '%s\n%s\n' "$DIR/seg1" "$DIR/seg2" > "$DIR/db/par.txt"

function read_table()
{
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "SELECT count(), sum(x) FROM kdb('$DIR/db', 't') ${1:-}" 2>&1 \
        | grep -o -E '^[0-9]+\s[0-9]+$|INCORRECT_DATA|The directories .* are one directory' | sed "s|$DIR/||g" | head -n 2
}

echo "--- A partition in two segments"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/seg1/2024.01.01/t') SELECT 1::Int64 AS x;
    INSERT INTO FUNCTION kdb('$DIR/seg2/2024.01.01/t') SELECT 2::Int64 AS x;
    INSERT INTO FUNCTION kdb('$DIR/seg1/2024.01.02/t') SELECT 4::Int64 AS x;
"
read_table

echo "--- A link to the partition of another segment"
ln -s "$DIR/seg1/2024.01.02" "$DIR/seg2/2024.01.02"
read_table
echo "--- It is so for every query to the table"
read_table "WHERE date = '2024-01-01'"
rm "$DIR/seg2/2024.01.02"

echo "--- A link that is not a full path"
ln -s ../seg1/2024.01.02 "$DIR/seg2/2024.01.02"
read_table
rm "$DIR/seg2/2024.01.02"

echo "--- A link to the directory of the table"
mkdir "$DIR/seg2/2024.01.02"
ln -s "$DIR/seg1/2024.01.02/t" "$DIR/seg2/2024.01.02/t"
read_table

echo "--- An INSERT does not write there either"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY date SELECT toDate32('2024-01-05') AS date, 100::Int64 AS x; -- { serverError INCORRECT_DATA }
"
rm "$DIR/seg2/2024.01.02/t"
rmdir "$DIR/seg2/2024.01.02"

echo "--- Without the links"
read_table

echo "--- A link under another name is another partition"
ln -s 2024.01.02 "$DIR/seg1/2024.01.03"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "SELECT date, x FROM kdb('$DIR/db', 't') ORDER BY date, x"

rm -rf "$DIR"
