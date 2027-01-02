#!/usr/bin/env bash

# The rows of a table with a key of several columns are in the order of the whole key in the files, however they are inserted:
# - an INSERT that does not know the key (the table function, a table without the key) keeps the attribute `s#`
#   of a column only if every row that it appends has a greater value of the column than the row before it:
#   rows with equal values can be out of the order of the next columns of the key, which the attribute certifies;
# - the rows of a block are sorted by the values that the files get, and two values of a column can be written as one.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

# The attribute of a column: a byte of the header of its file. It is 1 for `s#`.
function attribute_of()
{
    echo "$1: attribute $(od -An -tu1 -j"$2" -N1 "$DIR/$1" | tr -d ' ')"
}

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    CREATE TABLE tied (a Int64, b Int64) ENGINE = KDB('$DIR/tied') ORDER BY (a, b);
    INSERT INTO tied VALUES (0, 10), (0, 20);
    CREATE TABLE equal (a Int64, b Int64) ENGINE = KDB('$DIR/equal') ORDER BY (a, b);
    INSERT INTO equal VALUES (0, 10);
    CREATE TABLE greater (a Int64, b Int64) ENGINE = KDB('$DIR/greater') ORDER BY (a, b);
    INSERT INTO greater VALUES (0, 10), (0, 20);
    CREATE TABLE names (s LowCardinality(String), b Int64) ENGINE = KDB('$DIR/names') ORDER BY (s, b);
    INSERT INTO names VALUES ('a', 10), ('b', 20);
"

echo "--- A row with the value of the last row, appended without the key"
attribute_of tied/a 3
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/tied') VALUES (0, 15);
    SELECT count() FROM tied WHERE b = 20 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM tied WHERE b = 20 SETTINGS use_kdb_sort_order = 0;
    SELECT count() FROM tied WHERE a = 0 AND b = 20;
"
attribute_of tied/a 3

echo "--- Rows with equal values among the new rows, appended without the key"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/equal') VALUES (1, 30), (1, 20);
    SELECT count() FROM equal WHERE b = 20 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM equal WHERE a = 1 AND b = 20;
"
attribute_of equal/a 3

echo "--- Rows with greater values, appended without the key: the order of the key cannot be broken, and the attribute stays"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/greater') VALUES (1, 5), (2, 1);
    SELECT count() FROM greater WHERE a = 1 AND b = 5;
    SELECT count() FROM greater WHERE b = 20;
"
attribute_of greater/a 3

echo "--- Rows with equal values, appended with the key: they are in the order of the key, and the attribute stays"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO greater VALUES (2, 3), (2, 2);
    SELECT a, b FROM greater ORDER BY a, b SETTINGS use_kdb_sort_order = 0;
    SELECT count() FROM greater WHERE a = 2 AND b = 3;
    INSERT INTO greater VALUES (2, 0); -- { serverError BAD_ARGUMENTS }
"
attribute_of greater/a 3

echo "--- A table without the key is as the table function"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    CREATE TABLE greater_without_key (a Int64, b Int64) ENGINE = KDB('$DIR/greater');
    INSERT INTO greater_without_key VALUES (2, 0);
    SELECT count() FROM greater WHERE a = 2 AND b = 0;
    SELECT count() FROM greater WHERE b = 3 SETTINGS use_kdb_sort_order = 1;
"
attribute_of greater/a 3

echo "--- Symbols"
attribute_of names/s 4083
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "INSERT INTO FUNCTION kdb('$DIR/names') VALUES ('c', 5)"
attribute_of names/s 4083
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/names') VALUES ('c', 1);
    SELECT count() FROM names WHERE b = 5 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM names WHERE s = 'c' AND b = 5;
"
attribute_of names/s 4083

echo "--- The rows of a block are sorted by the values that the files get"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    -- The smallest number is the null of the type in kdb+: it is written as the next one, and both are one value of the key.
    CREATE TABLE smallest (a Int64, b Int64) ENGINE = KDB('$DIR/smallest') ORDER BY (a, b);
    INSERT INTO smallest VALUES (-9223372036854775808, 10), (-9223372036854775808, 30), (-9223372036854775807, 20);
    SELECT a, b FROM smallest SETTINGS max_threads = 1, use_kdb_sort_order = 0;
    SELECT count() FROM smallest WHERE b = 30 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM smallest WHERE b = 30 SETTINGS use_kdb_sort_order = 0;
    -- The last row of the table is compared with the new rows in the same way.
    INSERT INTO smallest VALUES (-9223372036854775808, 40);
    INSERT INTO smallest VALUES (-9223372036854775808, 35); -- { serverError BAD_ARGUMENTS }
    SELECT count(), max(b) FROM smallest WHERE a = -9223372036854775807;

    -- A NULL and a NaN are the null of a float.
    CREATE TABLE floats (a Nullable(Float64), b Int64) ENGINE = KDB('$DIR/floats') ORDER BY (a, b);
    INSERT INTO floats VALUES (NULL, 30), (nan, 20), (NULL, 10), (1, 5), (-inf, 7);
    SELECT a, b FROM floats SETTINGS max_threads = 1, use_kdb_sort_order = 0;
    SELECT count() FROM floats WHERE b = 20 SETTINGS use_kdb_sort_order = 1;

    -- A NULL and an empty name are the null of a symbol.
    CREATE TABLE symbols (s LowCardinality(Nullable(String)), b Int64) ENGINE = KDB('$DIR/symbols') ORDER BY (s, b);
    INSERT INTO symbols VALUES (NULL, 30), ('', 20), (NULL, 10), ('x', 5);
    SELECT s, b FROM symbols SETTINGS max_threads = 1, use_kdb_sort_order = 0;
    SELECT count() FROM symbols WHERE b = 20 SETTINGS use_kdb_sort_order = 1;

    -- A NULL of a number without a null in kdb+ is a zero.
    CREATE TABLE bytes (a Nullable(UInt8), b Int64) ENGINE = KDB('$DIR/bytes') ORDER BY (a, b);
    INSERT INTO bytes VALUES (NULL, 30), (0, 20), (NULL, 10), (1, 5);
    SELECT a, b FROM bytes SETTINGS max_threads = 1, use_kdb_sort_order = 0;
"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE bytes;
    DROP TABLE equal;
    DROP TABLE floats;
    DROP TABLE greater;
    DROP TABLE greater_without_key;
    DROP TABLE names;
    DROP TABLE smallest;
    DROP TABLE symbols;
    DROP TABLE tied;
"

rm -rf "$DIR"
