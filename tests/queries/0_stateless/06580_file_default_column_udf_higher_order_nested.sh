#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The inputs of the default of a requested column are read from the data even when they are reached through a
# user-defined SQL function passed by name to a higher-order function, through a function in the other dependency
# walkers (map one-side reads, formats without column projection, Hive partition columns, lazy reading), or through
# a `Nested` structure read as a whole. A user-defined function is global, so its name is unique to the test database.

F="f_06580_${CLICKHOUSE_DATABASE}"
P="${CLICKHOUSE_DATABASE}_06580"

$CLICKHOUSE_CLIENT -q "CREATE FUNCTION ${F}_higher AS (x) -> id + x"
$CLICKHOUSE_CLIENT -q "CREATE FUNCTION ${F}_map AS () -> arraySum(m.values)"
$CLICKHOUSE_CLIENT -q "CREATE FUNCTION ${F}_id AS () -> id + 1"
$CLICKHOUSE_CLIENT -q "CREATE FUNCTION ${F}_k AS () -> k"

echo "higher-order"
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION file('${P}_higher.jsonl', JSONEachRow, 'other UInt32') SETTINGS engine_file_truncate_on_insert = 1 VALUES (100)"
STRUCTURE="id UInt32 DEFAULT 5, d UInt32 DEFAULT arraySum(arrayMap(${F}_higher, [toUInt32(1)])), other UInt32 DEFAULT id + 2"
$CLICKHOUSE_CLIENT -q "SELECT d, other FROM file('${P}_higher.jsonl', JSONEachRow, '${STRUCTURE}')"
$CLICKHOUSE_CLIENT -q "SELECT d FROM file('${P}_higher.jsonl', JSONEachRow, '${STRUCTURE}')"

echo "map"
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION file('${P}_map.parquet', Parquet, 'm Map(String, UInt32)') SETTINGS engine_file_truncate_on_insert = 1 VALUES (map('a', 5))"
$CLICKHOUSE_CLIENT -q "SELECT m.keys, d FROM file('${P}_map.parquet', Parquet, 'm Map(String, UInt32), d UInt32 DEFAULT ${F}_map()')"

echo "csv"
$CLICKHOUSE_CLIENT -q "SELECT d FROM format(CSV, 'id UInt32 DEFAULT 5, d UInt32 DEFAULT ${F}_id(), other UInt32', ',,100')"

echo "lazy"
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION file('${P}_lazy.parquet', Parquet, 'k UInt32, id UInt32') SETTINGS engine_file_truncate_on_insert = 1 VALUES (1, 7), (2, 9)"
for lazy in 0 1; do
    $CLICKHOUSE_CLIENT -q "SELECT d FROM file('${P}_lazy.parquet', Parquet, 'k UInt32, id UInt32 DEFAULT 5, d UInt32 DEFAULT ${F}_id()') ORDER BY k LIMIT 1 SETTINGS query_plan_optimize_lazy_materialization = ${lazy}"
done

echo "hive"
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION file('${P}_hive/k=abc/f.jsonl', JSONEachRow, 'c0 UInt32') SETTINGS engine_file_truncate_on_insert = 1 VALUES (1)"
$CLICKHOUSE_CLIENT -q "SELECT d FROM file('${P}_hive/k=abc/f.jsonl', JSONEachRow, 'c0 UInt32, k String, d String DEFAULT ${F}_k()') SETTINGS use_hive_partitioning = 1"

echo "tuple subcolumn next to a dotted column"
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION file('${P}_tuple.jsonl', JSONEachRow, 't Tuple(x UInt32)') SETTINGS engine_file_truncate_on_insert = 1 VALUES (tuple(5))"
$CLICKHOUSE_CLIENT -q "SELECT d FROM file('${P}_tuple.jsonl', JSONEachRow, 't Tuple(x UInt32), \`t.x.y\` Array(UInt32), d UInt32 DEFAULT t.x + 1')"

echo "nested"
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION file('${P}_nested.jsonl', JSONEachRow, '\`n.a\` Array(UInt32), other UInt32, \`n.b\` Array(UInt32)') SETTINGS engine_file_truncate_on_insert = 1 VALUES ([1, 2], 3, [4, 5])"
$CLICKHOUSE_CLIENT -q "SELECT d FROM file('${P}_nested.jsonl', JSONEachRow, '\`n.a\` Array(UInt32), \`n.bad\` UInt32 DEFAULT throwIf(1), other UInt32, \`n.b\` Array(UInt32), d String DEFAULT toString(n)')"

for suffix in higher map id k; do
    $CLICKHOUSE_CLIENT -q "DROP FUNCTION ${F}_${suffix}"
done
