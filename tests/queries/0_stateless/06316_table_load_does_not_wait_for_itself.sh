#!/usr/bin/env bash

# A projection whose scalar subquery reads the table being loaded (directly or through `system.parts`) is evaluated
# at table load. The load must not wait for the startup of that table, which can only start after the load: the
# projection is skipped with `ASYNC_LOAD_CYCLE` instead of a `LOGICAL_ERROR`, and the table stays readable.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

dir=${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}

function cleanup()
{
    rm -rf "$dir"
}
trap cleanup EXIT

rm -rf "$dir"
mkdir -p "$dir/system_parts" "$dir/own_table" "$dir/two_tables"

errors="SELECT name, value FROM system.errors WHERE name IN ('LOGICAL_ERROR', 'ASYNC_LOAD_CYCLE') ORDER BY name"

echo "--- a projection subquery reads system.parts"
$CLICKHOUSE_LOCAL --path "$dir/system_parts" -q "
    CREATE DATABASE d1;
    CREATE TABLE d1.t (d Date, p UInt64) ENGINE = MergeTree ORDER BY d;
    ALTER TABLE d1.t ADD PROJECTION test (SELECT (SELECT toInt64(count()) FROM system.parts WHERE database = 'd1') GROUP BY p, d);
    INSERT INTO d1.t VALUES ('2026-01-01', 1);
"
timeout 120 $CLICKHOUSE_LOCAL --path "$dir/system_parts" -q "SELECT count() FROM d1.t; $errors"

echo "--- a projection subquery reads the table itself"
$CLICKHOUSE_LOCAL --path "$dir/own_table" -q "
    CREATE DATABASE d1;
    CREATE TABLE d1.s (x UInt64) ENGINE = MergeTree ORDER BY x;
    ALTER TABLE d1.s ADD PROJECTION p (SELECT x, (SELECT count() FROM d1.s) AS c ORDER BY x);
    INSERT INTO d1.s VALUES (1);
"
timeout 120 $CLICKHOUSE_LOCAL --path "$dir/own_table" -q "SELECT count() FROM d1.s; $errors"

echo "--- two tables with such a projection"
$CLICKHOUSE_LOCAL --path "$dir/two_tables" -q "
    CREATE DATABASE d1;
    CREATE TABLE d1.t1 (d Date, p UInt64) ENGINE = MergeTree ORDER BY d;
    ALTER TABLE d1.t1 ADD PROJECTION test (SELECT (SELECT toInt64(count()) FROM system.parts WHERE database = 'd1') GROUP BY p, d);
    INSERT INTO d1.t1 VALUES ('2026-01-01', 1);
    CREATE TABLE d1.t2 (d Date, p UInt64) ENGINE = MergeTree ORDER BY d;
    ALTER TABLE d1.t2 ADD PROJECTION test (SELECT (SELECT toInt64(count()) FROM system.parts WHERE database = 'd1') GROUP BY p, d);
    INSERT INTO d1.t2 VALUES ('2026-01-01', 1);
"
timeout 120 $CLICKHOUSE_LOCAL --path "$dir/two_tables" -q "SELECT count() FROM d1.t1; SELECT count() FROM d1.t2; $errors"
