#!/usr/bin/env bash

# A segment that the file `par.txt` of a segmented kdb+ database lists twice is an error, in whatever way it is written:
# the partitions of the segment would be found twice, and every row of their tables would be read twice.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR/db/first" "$DIR/db/second"
ln -s first "$DIR/db/link"

function read_table()
{
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "SELECT count(), sum(x) FROM kdb('$DIR/db', 't')" 2>&1 | grep -o -E '^[0-9]+\s[0-9]+$|INCORRECT_DATA|lists the segment .* more than once' | sed "s|$DIR/||g" | head -n 2
}

echo "--- Two segments"
printf 'first\nsecond\n' > "$DIR/db/par.txt"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY date
    SELECT toDate32('2024-01-01') + number % 4 AS date, number AS x FROM numbers(8);
"
read_table
echo "partitions: $(find "$DIR/db/first" "$DIR/db/second" -mindepth 1 -maxdepth 1 | wc -l | tr -d ' ')"

echo "--- The same line twice"
printf 'first\nsecond\nfirst\n' > "$DIR/db/par.txt"
read_table

echo "--- With a slash and a dot"
printf 'first\nsecond\n./first/\n' > "$DIR/db/par.txt"
read_table

echo "--- As a full path"
printf 'first\nsecond\n%s\n' "$DIR/db/first" > "$DIR/db/par.txt"
read_table

echo "--- Through a symbolic link"
printf 'first\nsecond\nlink\n' > "$DIR/db/par.txt"
read_table

echo "--- An INSERT does not write there either"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY date SELECT toDate32('2024-01-01') AS date, 100 AS x; -- { serverError INCORRECT_DATA }
"

echo "--- The list of two segments again"
printf 'first\nsecond\n' > "$DIR/db/par.txt"
read_table

rm -rf "$DIR"
