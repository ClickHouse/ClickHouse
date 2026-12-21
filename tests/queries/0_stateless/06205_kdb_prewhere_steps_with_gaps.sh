#!/usr/bin/env bash

# A step of `PREWHERE`, or the filter of a row policy before it, leaves some of the rows of a block, with gaps between them.
# The next step is calculated for the rows that are left, and what it leaves is told about these rows, not about all rows
# of the block. Without the evaluation of the functions in a short circuit, one step calculates every condition
# for every row, so `throwIf` tells if a condition was calculated for a row that the step before it did not leave.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"

$CLICKHOUSE_CLIENT --enable_kdb 1 --short_circuit_function_evaluation disable -q "
    CREATE TABLE t (k UInt8, id UInt64) ENGINE = KDB('$DIR/t');
    INSERT INTO t SELECT number % 2 AS k, number AS id FROM numbers(5);

    SELECT '--- Two steps';
    SELECT arraySort(groupArray(id)) FROM t PREWHERE k = 0 AND id = 4 SETTINGS enable_multiple_prewhere_read_steps = 1;
    SELECT arraySort(groupArray(id)) FROM t PREWHERE k = 0 AND id = 4 SETTINGS enable_multiple_prewhere_read_steps = 0;
    SELECT arraySort(groupArray(id)) FROM t PREWHERE k = 0 AND id >= 2 SETTINGS enable_multiple_prewhere_read_steps = 1;

    SELECT '--- The second step is not calculated for the rows that the first one did not leave';
    SELECT arraySort(groupArray(id)) FROM t PREWHERE k = 0 AND throwIf(id % 2 = 1) = 0 AND id >= 2
        SETTINGS enable_multiple_prewhere_read_steps = 1;
    SELECT arraySort(groupArray(id)) FROM t PREWHERE k = 0 AND throwIf(id % 2 = 1) = 0 AND id >= 2
        SETTINGS enable_multiple_prewhere_read_steps = 0; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

    SELECT '--- A row policy, and then the steps';
    CREATE ROW POLICY even ON t USING k = 0 TO ALL;
    SELECT arraySort(groupArray(id)) FROM t;
    SELECT arraySort(groupArray(id)) FROM t PREWHERE throwIf(id % 2 = 1) = 0 AND id >= 2 SETTINGS enable_multiple_prewhere_read_steps = 1;
    SELECT arraySort(groupArray(id)) FROM t PREWHERE throwIf(id % 2 = 1) = 0 AND id >= 2 SETTINGS enable_multiple_prewhere_read_steps = 0;
    SELECT arraySort(groupArray(id)) FROM t PREWHERE id != 2 AND throwIf(id = 2 OR id % 2 = 1) = 0 SETTINGS enable_multiple_prewhere_read_steps = 1;
    DROP ROW POLICY even ON t;

    SELECT '--- Many rows: few of them are left by every step, in blocks of several sizes';
    CREATE TABLE big (k UInt8, m UInt16, id UInt64, s String) ENGINE = KDB('$DIR/big');
    INSERT INTO big SELECT cityHash64(number) % 3, cityHash64(number, 1) % 1000, number, toString(number) FROM numbers(100000);
"

# What a query gives, and the same from the numbers that the table was made of.
function check()
{
    local expected
    expected=$($CLICKHOUSE_CLIENT -q "
        SELECT count(), sum(id), sum(cityHash64(s))
        FROM (SELECT cityHash64(number) % 3 AS k, cityHash64(number, 1) % 1000 AS m, number AS id, toString(number) AS s FROM numbers(100000))
        WHERE $1")
    for steps in 0 1
    do
        for block_size in 1000 65409
        do
            local result
            result=$($CLICKHOUSE_CLIENT --enable_kdb 1 -q "
                SELECT count(), sum(id), sum(cityHash64(s)) FROM big PREWHERE $1
                SETTINGS enable_multiple_prewhere_read_steps = $steps, max_block_size = $block_size, max_threads = 1")
            [ "$result" = "$expected" ] || echo "Differs for '$1' with steps = $steps, block size = $block_size: '$result' and '$expected'"
        done
    done
    echo "$1: $(echo "$expected" | cut -f1) rows"
}

check "k = 0 AND m < 500 AND id % 7 = 4"
check "k = 1 AND m % 97 = 3 AND s LIKE '%7'"
check "k != 2 AND id % 1000 = 999 AND m > 10"
check "m = 5 AND k = 0"
check "k = 0 AND m = 999 AND id > 50000"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE big;
    DROP TABLE t;
"

rm -rf "$DIR"
