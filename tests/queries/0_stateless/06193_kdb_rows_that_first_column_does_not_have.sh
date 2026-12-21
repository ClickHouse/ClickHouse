#!/usr/bin/env bash

# The number of the rows of a table is the number of the rows of its first column, and an INSERT appends to the first column last.
# So the columns after the first one have more rows than it while an INSERT is being done, and after one that was stopped
# in the middle. What they have after the rows of the first column is not rows of the table: every query gives the same rows,
# whatever columns it reads and whatever rows the order of the table lets it skip, and the next INSERT is refused.
# A column with less rows than the first one cannot be read.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR/before" "$DIR/after"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    CREATE TABLE t (a UInt64, b Int64, s LowCardinality(String), str String, l Array(UInt64)) ENGINE = KDB('$DIR/t');
    INSERT INTO t SELECT number, number * 10, 's' || toString(number % 3), 'str' || toString(number), [number, number + 1] FROM numbers(5);
"
cp "$DIR/t/a" "$DIR/t/b" "$DIR/before/"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO t SELECT number, number * 10, 's' || toString(number % 3), 'str' || toString(number), [number, number + 1] FROM numbers(5, 3);
"
cp "$DIR/t/a" "$DIR/t/b" "$DIR/after/"

echo "--- The first column did not get the rows of the last INSERT: the other columns have 8 rows, and the table has 5"
cp "$DIR/before/a" "$DIR/t/a"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT 'count', count() FROM t;
    SELECT * FROM t ORDER BY a;
    SELECT 'b', count(), sum(b) FROM t;
    SELECT 's', count(), arraySort(groupArray(s)) FROM t;
    SELECT 'str', count(), arraySort(groupArray(str)) FROM t;
    SELECT 'l', count(), sum(arraySum(l)) FROM t;
    SELECT 'WHERE', count(), sum(a) FROM t WHERE b >= 30;
    SELECT 'WHERE, not moved', count(), sum(a) FROM t WHERE b >= 30 SETTINGS optimize_move_to_prewhere = 0;
    SELECT 'PREWHERE', count(), sum(b) FROM t PREWHERE b >= 30;
    SELECT 'small blocks', count(), sum(b), sum(arraySum(l)) FROM t SETTINGS max_block_size = 2, max_threads = 1;
    SELECT 'table function', count(), sum(b) FROM kdb('$DIR/t');
    INSERT INTO t VALUES (8, 80, 's', 'str', [8]); -- { serverError INCORRECT_DATA }
    SELECT 'after the INSERT that was refused', count(), sum(b) FROM t;
"

echo "--- The first column has 8 rows, and the column b has 5"
cp "$DIR/after/a" "$DIR/t/a"
cp "$DIR/before/b" "$DIR/t/b"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT 'count', count() FROM t;
    SELECT 'a', count(), sum(a) FROM t;
    SELECT 's', count(), arraySort(groupArray(s)) FROM t;
    SELECT count(), sum(b) FROM t; -- { serverError INCORRECT_DATA }
    SELECT count() FROM t WHERE b >= 30; -- { serverError INCORRECT_DATA }
    SELECT count() FROM t PREWHERE a > 100 WHERE b >= 30; -- { serverError INCORRECT_DATA }
    INSERT INTO t VALUES (8, 80, 's', 'str', [8]); -- { serverError INCORRECT_DATA }
"

echo "--- All columns have 8 rows"
cp "$DIR/after/b" "$DIR/t/b"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO t VALUES (8, 80, 's', 'str', [8]);
    SELECT count(), sum(a), sum(b), arraySort(groupUniqArray(s)), sum(length(str)), sum(arraySum(l)) FROM t;
"

echo "--- A table with a key: the rows that the first column does not have are not found by the order of the key"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    CREATE TABLE sorted (id UInt64, k Int64) ENGINE = KDB('$DIR/sorted') ORDER BY k;
    INSERT INTO sorted SELECT number, number FROM numbers(20000);
"
cp "$DIR/sorted/id" "$DIR/before/id"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO sorted SELECT number, number FROM numbers(20000, 20000);
    SELECT 'all columns', count(), max(k) FROM sorted WHERE k >= 19990;
"
cp "$DIR/before/id" "$DIR/sorted/id"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT 'count', count() FROM sorted;
    SELECT 'k', count(), max(k) FROM sorted;
    SELECT 'k >= 19990', count(), sum(id), max(k) FROM sorted WHERE k >= 19990;
    SELECT 'k >= 19990, only k', count(), max(k) FROM sorted WHERE k >= 19990;
    SELECT 'k = 30000', count() FROM sorted WHERE k = 30000;
    SELECT 'k = 30000, id', count(), sum(id) FROM sorted WHERE k = 30000;
    SELECT 'k BETWEEN', count(), min(k), max(k) FROM sorted WHERE k BETWEEN 19995 AND 20005;
    SELECT 'k > 100000', count() FROM sorted WHERE k > 100000;
    SELECT 'k IN', count(), sum(id) FROM sorted WHERE k IN (5, 19999, 20000, 39999);
"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE sorted;
    DROP TABLE t;
"

rm -rf "$DIR"
