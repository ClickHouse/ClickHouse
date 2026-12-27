#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A stored definition that an older version wrote with `Nullable(SimpleAggregateFunction(f, T))`, `LowCardinality(...)` or
# `SimpleAggregateFunction(f, T) NULL` is read as `SimpleAggregateFunction(f, Nullable(T))`. Its create query (`SHOW CREATE`,
# `system.tables`, the refresh of a refreshable materialized view) spells the type that way too, so that a `CREATE` from it
# succeeds and gets the same types.

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"

$CLICKHOUSE_LOCAL --path "$dir" -q "
    CREATE DATABASE a ENGINE = Atomic;
    CREATE TABLE a.t
    (
        k UInt64,
        v SimpleAggregateFunction(min, Nullable(DateTime64(3))),
        s SimpleAggregateFunction(max, Nullable(String)),
        l SimpleAggregateFunction(any, LowCardinality(String)),
        n SimpleAggregateFunction(sum, Nullable(UInt64)),
        tn Nullable(Tuple(x SimpleAggregateFunction(min, Nullable(UInt64))))
    ) ENGINE = MergeTree ORDER BY k;
    INSERT INTO a.t VALUES (1, '2026-01-01 00:00:00.000', 'a', 'b', 7, tuple(8));
    CREATE TABLE a.src (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
    INSERT INTO a.src VALUES (1, 5), (2, 3);
    CREATE TABLE a.target (k UInt64, v SimpleAggregateFunction(min, Nullable(UInt64))) ENGINE = MergeTree ORDER BY k;
    CREATE MATERIALIZED VIEW a.mv REFRESH EVERY 1 YEAR TO a.target EMPTY AS SELECT k, v FROM a.src;
    CREATE DICTIONARY a.d (k UInt64, v SimpleAggregateFunction(min, Nullable(UInt64)))
        PRIMARY KEY k SOURCE(CLICKHOUSE(DB 'a' TABLE 'src')) LAYOUT(FLAT()) LIFETIME(0);"

# The spellings that an older version writes.
sed -i \
    -e 's/`v` SimpleAggregateFunction(min, Nullable(DateTime64(3)))/`v` Nullable(SimpleAggregateFunction(min, DateTime64(3)))/' \
    -e 's/`s` SimpleAggregateFunction(max, Nullable(String))/`s` Nullable(SimpleAggregateFunction(max, String))/' \
    -e 's/`l` SimpleAggregateFunction(any, LowCardinality(String))/`l` LowCardinality(SimpleAggregateFunction(any, String))/' \
    -e 's/`n` SimpleAggregateFunction(sum, Nullable(UInt64))/`n` SimpleAggregateFunction(sum, UInt64) NULL/' \
    -e 's/`tn` Nullable(Tuple(x SimpleAggregateFunction(min, Nullable(UInt64))))/`tn` Tuple(x Nullable(SimpleAggregateFunction(min, UInt64))) NULL/' \
    "$dir/metadata/a/t.sql"
sed -i -e 's/`v` SimpleAggregateFunction(min, Nullable(UInt64))/`v` Nullable(SimpleAggregateFunction(min, UInt64))/' \
    "$dir/metadata/a/target.sql" "$dir/metadata/a/d.sql"

old_spellings='Nullable(SimpleAggregateFunction\|LowCardinality(SimpleAggregateFunction\|SimpleAggregateFunction(sum, UInt64) NULL'
for f in t target d; do grep -c "$old_spellings" "$dir/metadata/a/$f.sql"; done

$CLICKHOUSE_LOCAL --path "$dir" --format TSVRaw -q "SHOW CREATE TABLE a.t" | grep -c "$old_spellings"
tables=$($CLICKHOUSE_LOCAL --path "$dir" --format TSVRaw -q "SELECT create_table_query FROM system.tables WHERE database = 'a' AND name IN ('t', 'target', 'd')")
echo "$tables" | grep -c 'SimpleAggregateFunction'
echo "$tables" | grep -c "$old_spellings"

# The printed definitions create the same types.
create_t=$($CLICKHOUSE_LOCAL --path "$dir" --format TSVRaw -q "SHOW CREATE TABLE a.t" | sed '1s/^CREATE TABLE a\.t$/CREATE TABLE a.t_copy/')
create_d=$($CLICKHOUSE_LOCAL --path "$dir" --format TSVRaw -q "SHOW CREATE DICTIONARY a.d" | sed '1s/^CREATE DICTIONARY a\.d$/CREATE DICTIONARY a.d_copy/')
$CLICKHOUSE_LOCAL --path "$dir" -q "$create_t"
$CLICKHOUSE_LOCAL --path "$dir" -q "$create_d"
$CLICKHOUSE_LOCAL --path "$dir" -q "
    SELECT table, name, type FROM system.columns WHERE database = 'a' AND table IN ('t', 't_copy', 'd', 'd_copy') ORDER BY table, position;
    SELECT * FROM a.t;"

# A refresh replaces the target by a table created from its definition.
$CLICKHOUSE_LOCAL --path "$dir" -q "
    SYSTEM REFRESH VIEW a.mv;
    SYSTEM WAIT VIEW a.mv;
    SELECT * FROM a.target ORDER BY k;"

# The stored definition itself is not rewritten.
grep -c "$old_spellings" "$dir/metadata/a/t.sql"

rm -rf "$dir"
