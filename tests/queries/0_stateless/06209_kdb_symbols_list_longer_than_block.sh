#!/usr/bin/env bash

# A column of symbols of a kdb+ database is positions in the list of symbols of the database, and a query makes
# a dictionary of the symbols of every block. The position of a symbol in the dictionary is found in an array
# for the whole list if the list is not much longer than the block, and in a hash table of the symbols of the block
# otherwise: the list of a database can be much longer than what a query reads. The results are the same.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"

# A list of 50000 symbols, and a table of ten rows with a few of them and with nulls.
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/db', 't')
    SELECT number::Int64 AS x, toLowCardinality(toString(number)) AS s FROM numbers(50000);

    INSERT INTO FUNCTION kdb('$DIR/db', 'small')
    SELECT number::Int64 AS x, toLowCardinality(if(number % 3 = 0, '', toString(number % 4 * 10000))) AS s FROM numbers(10);
"

# The rows, the distinct symbols, the rows where the symbol is what was inserted, and the sum of the symbols.
function summary()
{
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "
        SELECT count(), uniqExact(s), countIf(s = toString(x)), sum(toUInt64OrZero(s)), countIf(s = '')
        FROM kdb('$DIR/db', '$1') SETTINGS max_threads = $2, max_block_size = $3"
}

echo '--- A block of all rows: the list is not longer than the block'
summary t 1 50000
echo '--- Blocks of 100 rows and of 10 rows: the list is much longer'
summary t 1 100
summary t 8 100
summary t 4 10
echo '--- Blocks of 5000 rows: the list is longer, and not much'
summary t 8 5000

echo '--- A table of a few rows'
summary small 1 65409
summary small 1 3
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT x, s, toTypeName(s) FROM kdb('$DIR/db', 'small') ORDER BY x FORMAT CSV;
    SELECT x, s FROM kdb('$DIR/db', 'small') ORDER BY x SETTINGS max_block_size = 1, max_threads = 1 FORMAT CSV;
"

echo '--- The symbols of the rows that a condition leaves'
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT x, s FROM kdb('$DIR/db', 't') WHERE s IN ('7', '77', '49999') ORDER BY x SETTINGS max_block_size = 100, max_threads = 8;
    SELECT x, s FROM kdb('$DIR/db', 't') WHERE x IN (7, 77, 49999) ORDER BY x SETTINGS max_block_size = 100, max_threads = 8;
    SELECT s, count() FROM kdb('$DIR/db', 't') WHERE x % 10000 = 1 GROUP BY s ORDER BY toUInt64(s) SETTINGS max_block_size = 50000;
"

echo '--- A longer list'
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/db', 't')
    SELECT number::Int64 AS x, toLowCardinality(toString(number)) AS s FROM numbers(50000, 20000);
"
summary t 1 50000
summary t 1 100
summary t 8 1000

rm -rf "$DIR"
