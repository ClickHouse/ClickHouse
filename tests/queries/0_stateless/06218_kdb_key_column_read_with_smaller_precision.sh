#!/usr/bin/env bash

# A column of the key of a kdb+ table can be declared with a type that has one value for many values of the file:
# a `DateTime64` of a smaller precision. The rows are in the order of such a column, but the rows that are read with one
# value of it are rows with different values in the file, so they are not in the order of the next column of the key:
# the conditions on the next column leave only the rows that have one value of the first column in the file.
# The rows that a query finds are the same with and without the order.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- Three rows with different nanoseconds of one second';
    CREATE TABLE fine (a DateTime64(9, 'UTC'), b Nullable(Int64)) ENGINE = KDB('$DIR/small') ORDER BY (a, b);
    INSERT INTO fine VALUES ('2024-01-01 00:00:00.000000001', 10), ('2024-01-01 00:00:00.000000002', 30), ('2024-01-01 00:00:00.000000003', 20);
    CREATE TABLE coarse (a DateTime64(0, 'UTC'), b Nullable(Int64)) ENGINE = KDB('$DIR/small') ORDER BY (a, b);
    SELECT count() FROM coarse WHERE b = 30 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM coarse WHERE b = 30 SETTINGS use_kdb_sort_order = 0;
    SELECT count() FROM coarse WHERE a = '2024-01-01 00:00:00' AND b >= 20 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM fine WHERE b = 30 SETTINGS use_kdb_sort_order = 1;
    SELECT a, b FROM coarse ORDER BY b;

    SELECT '--- Five groups of rows, each with one value of the first column in the file, in one second';
    CREATE TABLE fine_groups (a DateTime64(9, 'UTC'), b Int64, c Int64) ENGINE = KDB('$DIR/groups') ORDER BY (a, b);
    INSERT INTO fine_groups SELECT toDateTime64('2024-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(intDiv(number, 80000)), number % 80000, number
        FROM numbers(400000) ORDER BY number;
    CREATE TABLE coarse_groups (a DateTime64(0, 'UTC'), b Int64, c Int64) ENGINE = KDB('$DIR/groups') ORDER BY (a, b);
    CREATE TABLE millis_groups (a DateTime64(3, 'UTC'), b Int64, c Int64) ENGINE = KDB('$DIR/groups') ORDER BY (a, b);

    SELECT count(), sum(c) FROM coarse_groups WHERE b = 12345 SETTINGS use_kdb_sort_order = 0;
    -- With the order, the rows of the value are searched for in every group: far from all rows are read.
    SELECT count(), sum(c) FROM coarse_groups WHERE b = 12345 SETTINGS use_kdb_sort_order = 1, max_rows_to_read = 100000;
    SELECT count(), sum(c) FROM millis_groups WHERE b = 12345 SETTINGS use_kdb_sort_order = 1, max_rows_to_read = 100000;
    SELECT count(), sum(c) FROM fine_groups WHERE b = 12345 SETTINGS use_kdb_sort_order = 1, max_rows_to_read = 100000;
    SELECT count() FROM coarse_groups WHERE b = 12345 SETTINGS use_kdb_sort_order = 0, max_rows_to_read = 100000; -- { serverError TOO_MANY_ROWS }

    -- The conditions on the first column are about what it is read with.
    SELECT count() FROM coarse_groups WHERE a = '2024-01-01 00:00:00' AND b < 3;
    SELECT count() FROM coarse_groups WHERE a > '2024-01-01 00:00:00';
    SELECT count(), min(c), max(c) FROM fine_groups WHERE a = '2024-01-01 00:00:00.000000003' AND b BETWEEN 100 AND 109
        SETTINGS max_rows_to_read = 20000;

    SELECT '--- The nulls of the first column, read as zeros, are not in the order of the zeros either';
    CREATE TABLE with_nulls (a Nullable(Int64), b Int64) ENGINE = KDB('$DIR/nulls') ORDER BY (a, b);
    INSERT INTO with_nulls VALUES (NULL, 30), (NULL, 40), (0, 10), (0, 20), (1, 5);
    CREATE TABLE without_nulls (a Int64, b Int64) ENGINE = KDB('$DIR/nulls') ORDER BY (a, b);
    SELECT a, b FROM without_nulls SETTINGS max_threads = 1, use_kdb_sort_order = 0;
    SELECT count() FROM without_nulls WHERE b = 5 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM without_nulls WHERE b = 10 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM without_nulls WHERE b = 20 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM without_nulls WHERE b = 30 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM without_nulls WHERE b = 40 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM without_nulls WHERE a = 0 AND b = 30 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM without_nulls WHERE a = 0 AND b = 10 SETTINGS use_kdb_sort_order = 1;
"

rm -rf "$DIR"
