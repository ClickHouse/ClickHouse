#!/usr/bin/env bash
# Tags: no-parallel
# Tag no-parallel: relies on the entries of the instance-wide query condition cache, which other tests clear.

# A query to a kdb+ table remembers in the query condition cache the granules (of 1024 rows) where no row satisfies
# its PREWHERE condition, and a later query with the same condition does not read them. The entries are about
# the content of the files: they are not used when rows are appended to the table, or when the list of symbols changes.
# What a query reads is told by `max_rows_to_read`: the rows of the granules that are skipped are not read.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

CLIENT="$CLICKHOUSE_CLIENT --enable_kdb 1 --use_query_condition_cache 1 --optimize_move_to_prewhere 1"

# A local file that was changed in the last seconds is not trusted to keep its content, so the cache is not used for it.
# The files get a time in the past instead of waiting.
function make_files_old()
{
    find "$DIR" -type f -exec touch -t 202001010000.00 {} +
}

$CLIENT -q "
    -- Ten groups of 10000 rows. The rows of a group are next to each other, so most granules have rows of one group.
    CREATE TABLE t (k Int64, g Int64, s LowCardinality(String), name String, visible UInt8) ENGINE = KDB('$DIR/db/t');
    INSERT INTO t SELECT number, intDiv(number, 10000), 'symbol' || toString(intDiv(number, 10000)),
        'name' || toString(intDiv(number, 10000)), number % 2 FROM numbers(100000);

    -- The same rows in the order of a key.
    CREATE TABLE sorted (g Int64, v Int64) ENGINE = KDB('$DIR/db/sorted') ORDER BY g;
    INSERT INTO sorted SELECT intDiv(number, 10000), number % 10000 FROM numbers(100000);

    -- Three partitions of 20000 rows.
    CREATE TABLE days (date Date32, x Int64) ENGINE = KDB('$DIR/hdb', 'days') PARTITION BY date;
    INSERT INTO days SELECT toDate32('2024-01-01') + intDiv(number, 20000), number FROM numbers(60000);
"
make_files_old

$CLIENT -q "
    SELECT '--- The second query with a condition reads the granules that have rows for it';
    SELECT count() FROM t PREWHERE g = 3;
    SELECT count() FROM t PREWHERE g = 3 SETTINGS max_rows_to_read = 13000;
    SELECT count() FROM t PREWHERE g = 3 SETTINGS max_rows_to_read = 13000, use_query_condition_cache = 0; -- { serverError TOO_MANY_ROWS }
    -- Another condition is another entry.
    SELECT count() FROM t PREWHERE g = 4 SETTINGS max_rows_to_read = 13000, max_threads = 1; -- { serverError TOO_MANY_ROWS }

    SELECT '--- The conditions of WHERE are moved to PREWHERE';
    SELECT count(), sum(k) FROM t WHERE g = 5 AND k % 2 = 0;
    SELECT count(), sum(k) FROM t WHERE g = 5 AND k % 2 = 0 SETTINGS max_rows_to_read = 13000;
    SELECT count(), sum(k) FROM t WHERE g = 5 AND k % 2 = 0 SETTINGS use_query_condition_cache = 0;

    SELECT '--- A column of strings';
    SELECT count() FROM t PREWHERE name LIKE '%me7';
    SELECT count() FROM t PREWHERE name LIKE '%me7' SETTINGS max_rows_to_read = 13000;

    SELECT '--- The table function';
    SELECT count() FROM kdb('$DIR/db/t') PREWHERE g = 8;
    SELECT count() FROM kdb('$DIR/db/t') PREWHERE g = 8 SETTINGS max_rows_to_read = 13000;

    SELECT '--- A partition without rows for the condition is not read';
    SELECT count(), min(date), max(date) FROM days PREWHERE x BETWEEN 30000 AND 30009;
    SELECT count(), min(date), max(date) FROM days PREWHERE x BETWEEN 30000 AND 30009 SETTINGS max_rows_to_read = 2000;

    SELECT '--- A granule that the order of the rows leaves only a part of is not remembered';
    -- The key leaves the rows from 25000 to 43750 (the search stops at 6250 rows), and PREWHERE is calculated for them only:
    -- nothing is known about the other rows, and about the other rows of the granules at the ends.
    SELECT count() FROM sorted PREWHERE v < 100 WHERE g = 3 SETTINGS optimize_move_to_prewhere = 0;
    -- Now the granules at the ends and the two granules with the rows of PREWHERE are read: 3390 rows of 18750.
    SELECT count() FROM sorted PREWHERE v < 100 WHERE g = 3 SETTINGS optimize_move_to_prewhere = 0, max_rows_to_read = 4000;
    SELECT count() FROM sorted PREWHERE v < 100 WHERE g = 3 SETTINGS optimize_move_to_prewhere = 0, max_rows_to_read = 4000, use_query_condition_cache = 0; -- { serverError TOO_MANY_ROWS }
    -- The rows that the key did not leave are found by the same condition of PREWHERE.
    SELECT count() FROM sorted PREWHERE v < 100;
    SELECT count() FROM sorted PREWHERE v < 100 SETTINGS use_query_condition_cache = 0;

    SELECT '--- A query with a row policy does not remember, and it uses what is remembered';
    CREATE ROW POLICY visible ON t USING visible = 1 TO ALL;
    SELECT count() FROM t PREWHERE g = 6;
    SELECT count() FROM t PREWHERE g = 6 SETTINGS max_rows_to_read = 13000; -- { serverError TOO_MANY_ROWS }
    SELECT count() FROM t PREWHERE g = 3 SETTINGS max_rows_to_read = 13000;
    DROP ROW POLICY visible ON t;
    -- The rows that the policy hid are found by the same condition.
    SELECT count() FROM t PREWHERE g = 6;

    SELECT '--- A column of symbols';
    SELECT count() FROM t PREWHERE s = 'symbol7';
    SELECT count() FROM t PREWHERE s = 'symbol7' SETTINGS max_rows_to_read = 13000;
"

# A new symbol in the list of symbols of the database: the entries of the conditions on the symbols are for another list.
$CLIENT -q "
    CREATE TABLE other (s LowCardinality(String)) ENGINE = KDB('$DIR/db/other');
    INSERT INTO other VALUES ('another symbol');
"
make_files_old

$CLIENT -q "
    SELECT '--- The list of symbols has changed';
    SELECT count() FROM t PREWHERE s = 'symbol7' SETTINGS max_rows_to_read = 13000; -- { serverError TOO_MANY_ROWS }
    SELECT count() FROM t PREWHERE s = 'symbol7';
    SELECT count() FROM t PREWHERE s = 'symbol7' SETTINGS max_rows_to_read = 13000;
    -- The conditions on the other columns do not depend on it.
    SELECT count() FROM t PREWHERE g = 3 SETTINGS max_rows_to_read = 13000;
"

$CLIENT -q "INSERT INTO t SELECT number, 3, 'symbol3', 'name3', 1 FROM numbers(100000, 5)"

$CLIENT -q "
    SELECT '--- Rows are appended to the table';
    SELECT count() FROM t PREWHERE g = 3 SETTINGS max_rows_to_read = 13000; -- { serverError TOO_MANY_ROWS }
    SELECT count() FROM t PREWHERE g = 3;
"
make_files_old
$CLIENT -q "
    SELECT count() FROM t PREWHERE g = 3;
    SELECT count() FROM t PREWHERE g = 3 SETTINGS max_rows_to_read = 13000;
"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE days;
    DROP TABLE other;
    DROP TABLE sorted;
    DROP TABLE t;
"

rm -rf "$DIR"
