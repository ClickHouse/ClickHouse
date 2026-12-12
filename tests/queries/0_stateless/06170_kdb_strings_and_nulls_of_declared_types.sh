#!/usr/bin/env bash

# The columns of a `KDB` table that are declared with other types than the kdb+ table has:
# a string that is not a value of the type of kdb+ is not written as a null,
# and a null that is read into a column that is not `Nullable` is the default value of the type of that column.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    CREATE TABLE typed (x Int64, n Int32, d Date32, l Array(Int64)) ENGINE = KDB('$DIR/t');
    INSERT INTO typed VALUES (1, 10, '2024-01-01', [1]);
    CREATE TABLE strings (x Int64, n String, d String, l Array(String)) ENGINE = KDB('$DIR/t');
    CREATE TABLE nullable_strings (x Int64, n Nullable(String), d Nullable(String), l Array(Nullable(String))) ENGINE = KDB('$DIR/t');

    SELECT '--- Strings that are values of the types of the columns';
    INSERT INTO strings VALUES (2, '12', '2024-01-02', ['5', '6']);
    INSERT INTO nullable_strings VALUES (3, '13', '2024-01-03', ['7']);
    SELECT * FROM kdb('$DIR/t') ORDER BY x;

    SELECT '--- Strings that are not';
    INSERT INTO strings VALUES (4, 'abc', '2024-01-04', []); -- { serverError CANNOT_PARSE_TEXT }
    INSERT INTO strings VALUES (4, '99999999999', '2024-01-04', []); -- { serverError CANNOT_PARSE_TEXT }
    INSERT INTO strings VALUES (4, '', '2024-01-04', []); -- { serverError CANNOT_PARSE_TEXT }
    INSERT INTO strings VALUES (4, '1.5', '2024-01-04', []); -- { serverError CANNOT_PARSE_TEXT }
    INSERT INTO strings VALUES (4, '14', '2024-01-04', ['8', 'x']); -- { serverError CANNOT_PARSE_TEXT }
    INSERT INTO nullable_strings VALUES (4, 'abc', NULL, []); -- { serverError CANNOT_PARSE_TEXT }
    INSERT INTO nullable_strings VALUES (4, NULL, NULL, [NULL, 'x']); -- { serverError CANNOT_PARSE_TEXT }
    -- The row of the block that is fine is not written either.
    INSERT INTO strings VALUES (4, '14', '2024-01-04', []), (5, 'x', '2024-01-05', []); -- { serverError CANNOT_PARSE_TEXT }
    SELECT count() FROM kdb('$DIR/t');

    SELECT '--- A null is written with NULL';
    INSERT INTO nullable_strings VALUES (4, NULL, NULL, [NULL, '9']);
    SELECT * FROM kdb('$DIR/t') ORDER BY x;

    SELECT '--- A null in a column of another type that is not Nullable: the default value of that type';
    SELECT *, n = '' AS n_is_default, d = '' AS d_is_default FROM strings ORDER BY x;
    CREATE TABLE other (x Int64, n Float64, d Date, l Array(LowCardinality(String))) ENGINE = KDB('$DIR/t');
    SELECT * FROM other ORDER BY x;
    CREATE TABLE more (x Int64, n LowCardinality(String), d DateTime('UTC'), l Array(Float64)) ENGINE = KDB('$DIR/t');
    SELECT * FROM more ORDER BY x;

    SELECT '--- In a column of the type of the table: the default value of this type, as before';
    SELECT * FROM typed ORDER BY x;

    SELECT '--- In a column of a type that holds NULL: NULL';
    SELECT * FROM nullable_strings ORDER BY x;
    CREATE TABLE variants (x Int64, n Variant(Int32, String), d Variant(Date32, String), l Array(Variant(Int64, String))) ENGINE = KDB('$DIR/t');
    SELECT x, n, n IS NULL, variantType(n), d, d IS NULL, variantType(d), l FROM variants ORDER BY x;

    DROP TABLE typed;
    DROP TABLE strings;
    DROP TABLE nullable_strings;
    DROP TABLE other;
    DROP TABLE more;
    DROP TABLE variants;
"

rm -rf "$DIR"
