#!/usr/bin/env bash

# The choices that the aggregation makes by the properties of the blocks (narrow ranges of the keys, runs of equal keys),
# found in the blocks themselves or taken from the statistics of the data parts, must not change the results.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

modes=(
    "--use_block_hints_for_aggregation_key_ranges=1"
    "--use_block_hints_for_aggregation_key_runs=1"
    "--use_block_hints_for_aggregation_key_ranges=1 --use_block_hints_for_aggregation_key_runs=1 --use_statistics_for_block_hints=1"
)

# Prints the results without the hints, and whether the results with them are the same.
function run_in_all_modes()
{
    local expected
    expected=$($CLICKHOUSE_CLIENT --use_block_hints_for_aggregation_key_ranges=0 --use_block_hints_for_aggregation_key_runs=0 --use_statistics_for_block_hints=0 -q "$1")
    echo "$expected"

    local mode
    for mode in "${modes[@]}"
    do
        local actual
        # shellcheck disable=SC2086
        actual=$($CLICKHOUSE_CLIENT $mode -q "$1")
        if [ "$actual" == "$expected" ]
        then
            echo "same with $mode"
        else
            echo "different with $mode"
            echo "$actual"
        fi
    done
}

# Every query is wrapped to print one line: the number of groups and the sums over the groups.
run_in_all_modes "
SET max_block_size = 8192;

-- One key with a narrow range in a wide type; at the bounds of the types; negative.
SELECT 1, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(2000 + number % 27) AS k, count() AS c, sum(number) AS s FROM numbers(100000) GROUP BY k);
SELECT 2, count(), sum(c), sum(s), min(k), max(k) FROM (SELECT toUInt64(18446744073709551000 + number % 600) AS k, count() AS c, sum(number) AS s FROM numbers(100000) GROUP BY k);
SELECT 3, count(), sum(c), sum(s), min(k), max(k) FROM (SELECT toInt64(-9223372036854775808 + number % 300) AS k, count() AS c, sum(number) AS s FROM numbers(100000) GROUP BY k);
SELECT 4, count(), sum(k), sum(c), sum(s), sum(m) FROM (SELECT toInt32(number % 200 - 100) AS k, count() AS c, sum(number) AS s, max(number) AS m FROM numbers(100000) GROUP BY k);
SELECT 5, count(), sum(k), sum(c) FROM (SELECT toInt8(-128 + number % 256) AS k, count() AS c FROM numbers(100000) GROUP BY k);
SELECT 6, count(), sum(toUInt32(k)), sum(c), sum(s) FROM (SELECT toDate('2020-01-01') + number % 400 AS k, count() AS c, sum(number) AS s FROM numbers(100000) GROUP BY k);

-- Several keys.
SELECT 7, count(), sum(a), sum(b), sum(c), sum(n), sum(s) FROM (SELECT toInt64(number % 10) AS a, toInt64(100 + number % 20) AS b, toInt64(-5 + number % 10) AS c, count() AS n, sum(number) AS s FROM numbers(100000) GROUP BY a, b, c);
SELECT 8, count(), sum(a), sum(b), sum(n), sum(mi), sum(ma) FROM (SELECT toUInt8(number % 10) AS a, toUInt8(number % 20) AS b, count() AS n, min(number) AS mi, max(number) AS ma FROM numbers(100000) GROUP BY a, b);
SELECT 9, count(), sum(a), sum(toUInt32(d)), sum(n), sum(u) FROM (SELECT toUInt16(number % 300) AS a, toDate('2020-01-01') + number % 7 AS d, count() AS n, uniqExact(number % 1000) AS u FROM numbers(100000) GROUP BY a, d);
SELECT 10, count(), sum(n), sum(s) FROM (SELECT toInt64(-9223372036854775808 + number % 3) AS a, toUInt64(18446744073709551615 - number % 4) AS b, count() AS n, sum(number) AS s FROM numbers(100000) GROUP BY a, b);
SELECT 11, count(), sum(a), sum(n) FROM (SELECT toInt64(number % 5) AS a, toInt64(7) AS b, count() AS n FROM numbers(100000) GROUP BY a, b);

-- The range grows from block to block: the packed keys get more bits, and then do not fit.
SELECT 12, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(intDiv(number, 100)) AS k, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k);
SELECT 13, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(intDiv(number, 3)) AS k, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k);
SELECT 14, count(), sum(k), sum(m), sum(s) FROM (SELECT toInt64(if(number < 250000, number % 100, number)) AS k, toInt64(number % 3) AS m, sum(number) AS s FROM numbers(300000) GROUP BY k, m);

-- Keys that are not packed.
SELECT 15, count(), sum(c), sum(s) FROM (SELECT toNullable(toInt32(number % 10)) AS k, count() AS c, sum(number) AS s FROM numbers(100000) GROUP BY k);
SELECT 16, count(), sum(c), sum(s) FROM (SELECT toLowCardinality(toInt32(number % 10)) AS k, toInt64(number % 3) AS m, count() AS c, sum(number) AS s FROM numbers(100000) GROUP BY k, m);
SELECT 17, count(), sum(c), sum(s) FROM (SELECT toInt64(number % 10) AS k, toString(number % 3) AS m, count() AS c, sum(number) AS s FROM numbers(100000) GROUP BY k, m);
SELECT 18, count(), sum(c), sum(s) FROM (SELECT toFloat64(number % 10) AS k, count() AS c, sum(number) AS s FROM numbers(100000) GROUP BY k);

-- Runs of equal keys: numbers, strings, several keys, a lone count, short runs, runs only in a part of the data.
SELECT 19, count(), sum(k), sum(s), sum(m) FROM (SELECT intDiv(number, 1000) AS k, sum(number) AS s, max(number) AS m FROM numbers(300000) GROUP BY k);
SELECT 20, count(), sum(c), sum(s) FROM (SELECT toString(intDiv(number, 500)) AS k, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k);
SELECT 21, count(), sum(c), sum(s), sum(u) FROM (SELECT toString(intDiv(number, 500)) AS k, toInt64(intDiv(number, 1000)) AS m, count() AS c, sum(number) AS s, uniqExact(number % 100) AS u FROM numbers(300000) GROUP BY k, m);
SELECT 22, count(), sum(k), sum(c) FROM (SELECT intDiv(number, 1000) AS k, count() AS c FROM numbers(300000) GROUP BY k);
SELECT 23, count(), sum(k), sum(s) FROM (SELECT intDiv(number, 3) AS k, sum(number) AS s FROM numbers(300000) GROUP BY k);
SELECT 24, count(), sum(k), sum(s) FROM (SELECT if(number % 20000 < 10000, intDiv(number, 1000), number) AS k, sum(number) AS s FROM numbers(300000) GROUP BY k);
SELECT 25, count(), sum(c), sum(s) FROM (SELECT toNullable(intDiv(number, 1000)) AS k, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k);
SELECT 26, count(), sum(c), sum(length(a)) FROM (SELECT toInt64(intDiv(number, 1000) % 50) AS k, count() AS c, arraySort(groupArray(number % 3)) AS a FROM numbers(300000) GROUP BY k);

-- The table of the packed keys gives way when the aggregation writes to disk or converts to the two-level tables.
SELECT 27, count(), sum(k), sum(m), sum(c), sum(s) FROM (SELECT toInt64(number % 50) AS k, toInt64(intDiv(number, 30000)) AS m, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k, m SETTINGS max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0);
SELECT 28, count(), sum(k), sum(m), sum(c), sum(s) FROM (SELECT toInt64(number % 50) AS k, toInt64(intDiv(number, 30000)) AS m, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k, m SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1);
SELECT 29, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(number % 50) AS k, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k WITH TOTALS);
SELECT 30, count(), sum(k), sum(c) FROM (SELECT toInt64(number % 50) AS k, count() AS c FROM numbers(0) GROUP BY k);
"

$CLICKHOUSE_CLIENT -q "
DROP TABLE IF EXISTS t_block_hints;
CREATE TABLE t_block_hints (id UInt64, year Int64, month UInt8, code Int32, d Date, s String, v Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_block_hints SELECT number, 2000 + number % 10, number % 12, number % 7 - 3, toDate('2020-01-01') + number % 30, toString(intDiv(number, 500)), number FROM numbers(50000);
INSERT INTO t_block_hints SELECT 50000 + number, 2010 + number % 10, number % 12, number % 7 - 3, toDate('2021-01-01') + number % 30, toString(intDiv(number, 500)), number FROM numbers(50000);
INSERT INTO t_block_hints SELECT 100000 + number, 1900 + number % 131, number % 12, number % 1000 - 500, toDate('2000-01-01') + number % 3000, toString(intDiv(number, 500)), number FROM numbers(50000);
"

# The bounds of the keys come from the statistics of the data parts, which differ between the parts.
run_in_all_modes "
SELECT 31, count(), sum(year), sum(c), sum(s) FROM (SELECT year, count() AS c, sum(v) AS s FROM t_block_hints GROUP BY year);
SELECT 32, count(), sum(year), sum(month), sum(code), sum(c), sum(s) FROM (SELECT year, month, code, count() AS c, sum(v) AS s FROM t_block_hints GROUP BY year, month, code);
SELECT 33, count(), sum(toUInt32(d)), sum(code), sum(c) FROM (SELECT d, code, count() AS c FROM t_block_hints GROUP BY d, code);
SELECT 34, count(), sum(c), sum(sv) FROM (SELECT s, year, count() AS c, sum(v) AS sv FROM t_block_hints GROUP BY s, year);
SELECT 35, count(), sum(year), sum(c) FROM (SELECT year, count() AS c FROM t_block_hints PREWHERE code > 0 WHERE v % 2 = 0 GROUP BY year);
SELECT 36, count(), sum(y), sum(c) FROM (SELECT year + 1 AS y, month AS m, count() AS c FROM t_block_hints GROUP BY y, m);
SELECT 37, count(), sum(year), sum(c) FROM (SELECT year, count() AS c FROM (SELECT month AS year, v FROM t_block_hints) GROUP BY year);
"

# The values and the types of the columns change.
$CLICKHOUSE_CLIENT -q "
ALTER TABLE t_block_hints UPDATE year = year + 100000 WHERE id % 3 = 0 SETTINGS mutations_sync = 2;
ALTER TABLE t_block_hints MODIFY COLUMN code Int64 SETTINGS mutations_sync = 2;
ALTER TABLE t_block_hints RENAME COLUMN month TO m SETTINGS mutations_sync = 2;
DELETE FROM t_block_hints WHERE id % 5 = 0;
ALTER TABLE t_block_hints ADD COLUMN z Int64 DEFAULT year * 1000;
"

run_in_all_modes "
SELECT 38, count(), sum(year), sum(c), sum(s) FROM (SELECT year, count() AS c, sum(v) AS s FROM t_block_hints GROUP BY year);
SELECT 39, count(), sum(year), sum(m), sum(code), sum(c), sum(s) FROM (SELECT year, m, code, count() AS c, sum(v) AS s FROM t_block_hints GROUP BY year, m, code);
SELECT 40, count(), sum(z), sum(c) FROM (SELECT z, m, count() AS c FROM t_block_hints GROUP BY z, m);
"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_block_hints"
