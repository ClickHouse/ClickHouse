#!/usr/bin/env bash

# The settings of EXPLAIN WHATIF are parsed as those of the other EXPLAIN kinds, with the same errors

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY a"

for explain in "PLAN header" "WHATIF empirical"; do
    $CLICKHOUSE_CLIENT -q "EXPLAIN ${explain} = 2 SELECT a FROM t" 2>&1 | grep -m1 -oE 'Invalid value 2 for setting "[a-z]+"\. Expected boolean type|INVALID_SETTING_VALUE'
done

for setting in index_scan_budget_rows projection_scan_budget_rows; do
    $CLICKHOUSE_CLIENT -q "EXPLAIN WHATIF ${setting} = -1 SELECT a FROM t" 2>&1 | grep -m1 -oE 'Invalid type Int64 for setting "[a-z_]+" only integer settings are supported|INVALID_SETTING_VALUE'
    for value in 0 18446744073709551615; do
        $CLICKHOUSE_CLIENT -q "EXPLAIN WHATIF ${setting} = ${value} SELECT a FROM t" > /dev/null && echo "${setting} = ${value}: ok"
    done
done

$CLICKHOUSE_CLIENT -q "EXPLAIN WHATIF empircal = 0 SELECT a FROM t" 2>&1 | grep -m1 -oE 'Unknown setting "empircal" for EXPLAIN WHATIF query\. Supported settings: |UNKNOWN_SETTING'

$CLICKHOUSE_CLIENT -q "DROP TABLE t"
