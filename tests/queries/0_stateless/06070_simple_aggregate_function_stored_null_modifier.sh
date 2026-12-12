#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A stored definition with `SimpleAggregateFunction(f, T) NULL` (a trailing `NULL` modifier) is read like a stored
# `Nullable(SimpleAggregateFunction(f, T))`: as `SimpleAggregateFunction(f, Nullable(T))`, so that it keeps loading,
# while a fresh `CREATE` with it is rejected.

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"

$CLICKHOUSE_LOCAL --path "$dir" --allow_deprecated_database_ordinary 1 -q "CREATE DATABASE o ENGINE = Ordinary"
$CLICKHOUSE_LOCAL --path "$dir" -q "
    CREATE TABLE o.t (k UInt32, m SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
    INSERT INTO o.t VALUES (1, 10);
    INSERT INTO o.t VALUES (1, 20);
    CREATE TABLE o.u (k UInt32, v UInt64) ENGINE = MergeTree ORDER BY k;
    INSERT INTO o.u VALUES (1, 30);"

# An ordinary type with a trailing `NULL` keeps being read as `Nullable`.
sed -i -e 's/`m` SimpleAggregateFunction(sum, UInt64)$/`m` SimpleAggregateFunction(sum, UInt64) NULL/' "$dir/metadata/o/t.sql"
sed -i -e 's/`v` UInt64$/`v` UInt64 NULL/' "$dir/metadata/o/u.sql"
cat "$dir/metadata/o/t.sql" "$dir/metadata/o/u.sql" | grep -c ' NULL$'

$CLICKHOUSE_LOCAL --path "$dir" -q "
    SELECT table, name, type FROM system.columns WHERE database = 'o' ORDER BY table, name;
    OPTIMIZE TABLE o.t FINAL;
    SELECT * FROM o.t;
    SELECT * FROM o.u;"

$CLICKHOUSE_LOCAL --path "$dir" -q "CREATE TABLE o.t2 (k UInt32, m SimpleAggregateFunction(sum, UInt64) NULL) ENGINE = AggregatingMergeTree ORDER BY k" 2>&1 | grep -o -m1 'ILLEGAL_TYPE_OF_ARGUMENT'

rm -rf "$dir"
