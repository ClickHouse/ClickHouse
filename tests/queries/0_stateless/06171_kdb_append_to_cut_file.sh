#!/usr/bin/env bash

# Rows are appended to the end of the file of a column. A file that does not end where its last row ends
# (it was cut in the middle of a row, or it has something after its rows) is not appended to:
# the new rows would be read from a wrong place. It is not read either: a part of the column is lost,
# and the rows before it are not the column.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/t') SELECT number AS a, toLowCardinality(toString(number)) AS s, [number] AS l FROM numbers(3);
"
cp -r "$DIR/t" "$DIR/good"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "CREATE TABLE cut (a UInt64, s LowCardinality(String), l Array(UInt64)) ENGINE = KDB('$DIR/t')"

function sizes()
{
    for file in a s l 'l#'
    do
        echo -n "$file: $(($(wc -c < "$DIR/t/$file"))) "
    done
    echo
}

# Adds bytes to the file of a column, tries to insert, and brings the file back.
function check()
{
    echo "--- $1"
    printf '%s' "$2" >> "$DIR/t/$1"
    sizes
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "
        INSERT INTO FUNCTION kdb('$DIR/t') VALUES (3, '3', [3]); -- { serverError INCORRECT_DATA }
        SELECT count(), sum(a), groupArray(s), groupArray(l) FROM (SELECT * FROM kdb('$DIR/t') ORDER BY a); -- { serverError INCORRECT_DATA }
        SELECT count() FROM cut WHERE NOT ignore($1); -- { serverError INCORRECT_DATA }
    "
    # The other columns are read, if the number of the rows of the table is known: it is the number of the rows of the first column.
    if [ "$1" != a ]
    then
        $CLICKHOUSE_CLIENT --enable_kdb 1 -q "SELECT count(), sum(a) FROM cut"
    fi
    sizes
    cp "$DIR/good/$1" "$DIR/t/$1"
}

sizes
check a 'xyz'
check s 'x'
check l 'xyzxyzx'

echo "--- The files as they were"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/t') VALUES (3, '3', [3]);
    SELECT count(), sum(a), groupArray(s), groupArray(l) FROM (SELECT * FROM kdb('$DIR/t') ORDER BY a);
"
sizes

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE cut;
"

rm -rf "$DIR"
