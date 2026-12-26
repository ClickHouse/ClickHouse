#!/usr/bin/env bash

# `PREWHERE` for the tables of kdb+ with partitions and with a key: the conditions of `PREWHERE` choose the partitions
# and the rows as the conditions of `WHERE` do, and `PREWHERE` is calculated for the rows that are chosen.
# What a query looks at is seen with `max_rows_to_read`: the query fails if it looks at more rows.
# The results over a table with a key are compared with the same queries to a table in memory with the same rows.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

conditions=(
    "k = 3"
    "id BETWEEN 5000 AND 5099"
    "id % 1000 = 7"
    "sym = 's3'"
    "n IS NULL"
    "n = 4"
    "has(arr, 2)"
    "str LIKE '%99'"
    "k = 3 AND sym = 's3' AND str LIKE '%7'"
    "k = 3 OR id < 10"
    "k IN (2, 5) AND NOT has(arr, 1)"
    "id IN (SELECT number * 1000 FROM numbers(5))"
    "k"
    "n"
    "1"
    "0"
    "id < 0"
)

# One query for all conditions over a table: the number of a condition, and what it leaves:
# the number of the rows, the sum of a column, and the sum of the hashes of the rows.
# Usage: all_conditions <table> <PREWHERE or WHERE>
function all_conditions()
{
    local result="(count(), sum(id), sum(cityHash64(id, k, sym, ifNull(n, -1), str, arr)))"
    local query=""
    local i
    for i in "${!conditions[@]}"
    do
        [ -n "$query" ] && query+=" UNION ALL "
        query+="SELECT $i AS c, $result AS res FROM $1 $2 ${conditions[$i]}"
    done
    echo "$query"
}

# The query that tells how many of the conditions give what the table in memory gives.
# Usage: count_equal <table> <PREWHERE or WHERE> [settings of the query]
function count_equal()
{
    echo "SELECT countIf(got.res = expected.res), 'of', count(), '$1 $2${3:+, $3}' FROM ($(all_conditions "$1" "$2")) AS got INNER JOIN expected USING (c)${3:+ SETTINGS $3};"
}

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    CREATE TABLE trade (date Date32, id Int64, sym LowCardinality(String), price Float64) ENGINE = KDB('$DIR/db', 'trade') PARTITION BY date;
    INSERT INTO trade SELECT toDate32('2024-01-01') + intDiv(number, 10000), number, 's' || toString(number % 3), number / 10 FROM numbers(30000) ORDER BY number;
    CREATE TABLE sorted (id Int64, v Int64, str String) ENGINE = KDB('$DIR/sorted') ORDER BY id;
    INSERT INTO sorted SELECT number, number % 7, toString(number) FROM numbers(100000) ORDER BY number;

    SELECT '--- A partitioned table: the conditions of PREWHERE choose the partitions';
    SELECT count(), sum(id) FROM trade PREWHERE date = '2024-01-02' SETTINGS max_rows_to_read = 10000;
    SELECT count(), sum(id) FROM trade PREWHERE date >= '2024-01-02' AND sym = 's1' SETTINGS max_rows_to_read = 20000;
    SELECT count(), sum(id) FROM trade PREWHERE date >= '2024-01-02' AND sym = 's1' SETTINGS max_rows_to_read = 19999; -- { serverError TOO_MANY_ROWS }
    SELECT date, count(), sum(id) FROM trade PREWHERE id % 3 = 0 AND date != '2024-01-02' GROUP BY date ORDER BY date;
    SELECT date, sym, price FROM trade PREWHERE id = 20001;
    SELECT date, count() FROM trade PREWHERE toDayOfMonth(date) + id % 2 = 3 WHERE sym != 's0' GROUP BY date ORDER BY date;

    SELECT '--- A table with a key: the conditions of PREWHERE choose the rows, and PREWHERE is calculated for the rows that are chosen';
    SELECT count(), sum(v), sum(length(str)) FROM sorted PREWHERE id BETWEEN 50000 AND 50099 SETTINGS max_rows_to_read = 10000, max_threads = 1;
    SELECT count(), sum(v), sum(length(str)) FROM sorted PREWHERE id BETWEEN 50000 AND 50099 AND v = 3 SETTINGS max_rows_to_read = 10000, max_threads = 1;
    SELECT count(), sum(id), sum(length(str)) FROM sorted PREWHERE id IN (100, 30000, 70000) AND v != 0 SETTINGS max_rows_to_read = 30000, max_threads = 1;
    SELECT count(), sum(id), sum(length(str)) FROM sorted PREWHERE id IN (100, 30000, 70000) WHERE v != 0 SETTINGS max_rows_to_read = 30000, max_threads = 1;
    SELECT count() FROM sorted PREWHERE id BETWEEN 50000 AND 50099 SETTINGS max_rows_to_read = 10000, max_threads = 1, use_kdb_sort_order = 0; -- { serverError TOO_MANY_ROWS }

    SELECT '--- Conditions of many kinds over a table with a key: how many of them give what a table in memory with the same rows gives';
    CREATE TABLE src (id Int64, k Int64, sym LowCardinality(String), n Nullable(Int64), str String, arr Array(Int64)) ENGINE = Memory;
    INSERT INTO src SELECT number, intDiv(number, 2000), 's' || toString(number % 7), if(number % 5 = 0, NULL, number % 11), toString(number * 7), range(number % 4)
        FROM numbers(20000);
    CREATE TABLE expected ENGINE = Memory AS $(all_conditions src WHERE);
    CREATE TABLE ts (id Int64, k Int64, sym LowCardinality(String), n Nullable(Int64), str String, arr Array(Int64)) ENGINE = KDB('$DIR/ts') ORDER BY (k, id);
    INSERT INTO ts SELECT * FROM src ORDER BY k, id;
    $(count_equal ts PREWHERE)
    $(count_equal ts PREWHERE "max_block_size = 1000, max_threads = 1, enable_multiple_prewhere_read_steps = 1")
    $(count_equal ts WHERE "optimize_move_to_prewhere = 1")
    $(count_equal ts PREWHERE "use_kdb_sort_order = 0")
"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE expected;
    DROP TABLE sorted;
    DROP TABLE src;
    DROP TABLE trade;
    DROP TABLE ts;
"

rm -rf "$DIR"
