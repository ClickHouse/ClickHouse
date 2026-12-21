#!/usr/bin/env bash

# `PREWHERE` for the tables of kdb+: the columns of the condition are read first, and the other columns are read only
# for the rows that the condition leaves. This test is about the results: conditions of many kinds, with the settings
# that change how they are calculated, give what the same queries to a table in memory with the same rows give.
# What is read, row policies and wrong files are in `06195_kdb_prewhere_what_is_read`,
# and the tables with partitions and with a key are in `06194_kdb_prewhere_key_and_partitions`.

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

# One query for all conditions over a table: the number of a condition, the condition, and what it leaves:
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
        query+="SELECT $i AS c, \$\$${conditions[$i]}\$\$ AS condition, $result AS res FROM $1 $2 ${conditions[$i]}"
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
    CREATE TABLE src (id Int64, k Int64, sym LowCardinality(String), n Nullable(Int64), str String, arr Array(Int64)) ENGINE = Memory;
    INSERT INTO src SELECT number, intDiv(number, 2000), 's' || toString(number % 7), if(number % 5 = 0, NULL, number % 11), toString(number * 7), range(number % 4)
        FROM numbers(20000);
    -- What a table in memory gives for every condition is calculated once.
    CREATE TABLE expected ENGINE = Memory AS $(all_conditions src WHERE);
    CREATE TABLE t (id Int64, k Int64, sym LowCardinality(String), n Nullable(Int64), str String, arr Array(Int64)) ENGINE = KDB('$DIR/t');
    INSERT INTO t SELECT * FROM src ORDER BY id;

    SELECT '--- The conditions in PREWHERE: the number of the rows, the sum of a column, the sum of the hashes of the rows, and if it is what a table in memory gives';
    SELECT got.condition, got.res, got.res = expected.res FROM ($(all_conditions t PREWHERE)) AS got INNER JOIN expected USING (c) ORDER BY c;

    SELECT '--- The same with other settings, and with the conditions in WHERE that are moved to PREWHERE or not';
    $(count_equal t PREWHERE "enable_multiple_prewhere_read_steps = 0")
    $(count_equal t PREWHERE "enable_multiple_prewhere_read_steps = 1, max_block_size = 1000, max_threads = 1")
    $(count_equal t PREWHERE "max_block_size = 100, max_threads = 4")
    $(count_equal t WHERE "optimize_move_to_prewhere = 1")
    $(count_equal t WHERE "optimize_move_to_prewhere = 0")

    SELECT '--- PREWHERE and WHERE together, a column of the condition in the result, a limit';
    SELECT k, count(), sum(length(str)) FROM t PREWHERE k IN (2, 5) WHERE sym = 's1' GROUP BY k ORDER BY k;
    SELECT id, sym, n, str, arr FROM t PREWHERE id % 1000 = 7 WHERE n IS NOT NULL ORDER BY id LIMIT 3;
    SELECT * FROM t PREWHERE str = '70007';
    SELECT count() FROM t PREWHERE k = 3 WHERE k = 4;

    SELECT '--- The table function';
    SELECT count(), sum(id), sum(length(str)) FROM kdb('$DIR/t') PREWHERE k = 3 AND sym = 's3';
    SELECT count(), sum(id), sum(length(str)) FROM kdb('$DIR/t') WHERE k = 3 AND sym = 's3' SETTINGS optimize_move_to_prewhere = 1;
"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE expected;
    DROP TABLE src;
    DROP TABLE t;
"

rm -rf "$DIR"
