#!/usr/bin/env bash

# A column of lists of symbols has the names of its symbols in a file of its own, with `##` appended to the name
# of the column. The file is loaded as a whole by a query that takes the column, once for all threads of the query:
# a query that does not take the column, or that asks only for its type, does not load it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/db/t')
    SELECT number::Int64 AS x, [toString(number % 1000), 'k', toString(number)]::Array(LowCardinality(String)) AS a
    FROM numbers(20000);
"
echo '--- The files of the table'
ls "$DIR/db/t"

# The rows, the symbols, the distinct first and last symbols, and the rows where the symbols are what was inserted.
function summary()
{
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "
        SELECT count(), sum(length(a)), uniqExact(a[1]), uniqExact(a[-1]), countIf(a[-1] = toString(x)), countIf(a[1] = toString(x % 1000))
        FROM kdb('$DIR/db/$1') SETTINGS max_threads = $2, max_block_size = $3"
}

echo '--- Many threads read the lists'
summary t 1 65409
summary t 8 500
summary t 16 100

echo '--- The rows that are inserted later have other symbols'
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/db/t') SELECT number::Int64 AS x, ['new' || toString(number), toString(number)]::Array(LowCardinality(String)) AS a FROM numbers(20000, 1000);
    INSERT INTO FUNCTION kdb('$DIR/db/t') SELECT number::Int64 AS x, ['more' || toString(number), 'k', toString(number)]::Array(LowCardinality(String)) AS a FROM numbers(21000, 1000);
    INSERT INTO FUNCTION kdb('$DIR/db/t') SELECT number::Int64 AS x, []::Array(LowCardinality(String)) AS a FROM numbers(22000, 1000);
"
summary t 1 65409
summary t 8 500
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT x, a FROM kdb('$DIR/db/t') WHERE x IN (0, 19999, 20000, 21999, 22000) ORDER BY x SETTINGS max_threads = 8, max_block_size = 500;
"

echo '--- A file that is not a list of symbols'
cp -r "$DIR/db/t" "$DIR/db/broken"
printf 'garbage' > "$DIR/db/broken/a##"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    -- The type of the column is told by the lists, and the other columns do not need the file.
    DESCRIBE kdb('$DIR/db/broken') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT count(), sum(x) FROM kdb('$DIR/db/broken');
    SELECT a FROM kdb('$DIR/db/broken') FORMAT Null; -- { serverError INCORRECT_DATA }
    SELECT a FROM kdb('$DIR/db/broken') FORMAT Null SETTINGS max_threads = 8, max_block_size = 500; -- { serverError INCORRECT_DATA }
    -- It does not depend on the rows that a condition leaves, or on where the condition is calculated.
    SELECT a FROM kdb('$DIR/db/broken') WHERE x < 0 FORMAT Null SETTINGS optimize_move_to_prewhere = 1; -- { serverError INCORRECT_DATA }
    SELECT a FROM kdb('$DIR/db/broken') WHERE x < 0 FORMAT Null SETTINGS optimize_move_to_prewhere = 0; -- { serverError INCORRECT_DATA }
"
$CLICKHOUSE_CLIENT --enable_kdb 1 --max_threads 1 -q "SELECT a FROM kdb('$DIR/db/broken') FORMAT Null" 2>&1 \
    | grep -o -m 1 'is not a list of kdb+ symbols'

echo '--- A file that does not have the symbols of the rows'
# One symbol in place of all of them: a list of symbols as kdb+ serializes it.
printf '\xff\x01\x0b\x00\x01\x00\x00\x00zero\x00' > "$DIR/db/broken/a##"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    DESCRIBE kdb('$DIR/db/broken') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT count(), sum(x) FROM kdb('$DIR/db/broken');
    SELECT a FROM kdb('$DIR/db/broken') FORMAT Null; -- { serverError INCORRECT_DATA }
"
# The first row has the symbols 0 and 1.
$CLICKHOUSE_CLIENT --enable_kdb 1 --max_threads 1 -q "SELECT a FROM kdb('$DIR/db/broken') FORMAT Null" 2>&1 \
    | grep -o -m 1 'refers to the symbol 1, which the file'

echo '--- No file'
rm "$DIR/db/broken/a##"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    DESCRIBE kdb('$DIR/db/broken') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT count(), sum(x) FROM kdb('$DIR/db/broken');
    SELECT a FROM kdb('$DIR/db/broken') FORMAT Null; -- { serverError INCORRECT_DATA }
"

rm -rf "$DIR"
