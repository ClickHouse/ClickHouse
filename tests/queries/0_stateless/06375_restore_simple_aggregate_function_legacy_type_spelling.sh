#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A backup of a table whose stored definition has a legacy spelling of a SimpleAggregateFunction type
# (`Nullable(SimpleAggregateFunction(f, T))`, `LowCardinality(SimpleAggregateFunction(f, T))`, a trailing `NULL`)
# keeps that spelling. RESTORE with allow_different_table_def reads it as a stored definition, so the same function
# restores and another one is refused.

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"

$CLICKHOUSE_LOCAL --path "$dir" --allow_deprecated_database_ordinary 1 -q "CREATE DATABASE o ENGINE = Ordinary"
$CLICKHOUSE_LOCAL --path "$dir" -q "
    CREATE TABLE o.n (k UInt8, s SimpleAggregateFunction(sum, Nullable(UInt64))) ENGINE = AggregatingMergeTree ORDER BY k;
    INSERT INTO o.n VALUES (1, 10), (1, 20);
    CREATE TABLE o.lc (k UInt8, s SimpleAggregateFunction(any, LowCardinality(String))) ENGINE = AggregatingMergeTree ORDER BY k;
    INSERT INTO o.lc VALUES (1, 'a');
    CREATE TABLE o.m (k UInt8, s SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
    INSERT INTO o.m VALUES (1, 10), (1, 20);"

sed -i -e 's/`s` SimpleAggregateFunction(sum, Nullable(UInt64))$/`s` Nullable(SimpleAggregateFunction(sum, UInt64))/' "$dir/metadata/o/n.sql"
sed -i -e 's/`s` SimpleAggregateFunction(any, LowCardinality(String))$/`s` LowCardinality(SimpleAggregateFunction(any, String))/' "$dir/metadata/o/lc.sql"
sed -i -e 's/`s` SimpleAggregateFunction(sum, UInt64)$/`s` SimpleAggregateFunction(sum, UInt64) NULL/' "$dir/metadata/o/m.sql"
grep -h '`s`' "$dir/metadata/o/n.sql" "$dir/metadata/o/lc.sql" "$dir/metadata/o/m.sql"

$CLICKHOUSE_LOCAL --path "$dir" -q "
    BACKUP TABLE o.n, TABLE o.lc, TABLE o.m TO Memory('b') FORMAT Null;

    CREATE TABLE n_sum (k UInt8, s SimpleAggregateFunction(sum, Nullable(UInt64))) ENGINE = AggregatingMergeTree ORDER BY k;
    CREATE TABLE n_max (k UInt8, s SimpleAggregateFunction(max, Nullable(UInt64))) ENGINE = AggregatingMergeTree ORDER BY k;
    CREATE TABLE lc_any (k UInt8, s SimpleAggregateFunction(any, LowCardinality(String))) ENGINE = AggregatingMergeTree ORDER BY k;
    CREATE TABLE lc_any_last (k UInt8, s SimpleAggregateFunction(anyLast, LowCardinality(String))) ENGINE = AggregatingMergeTree ORDER BY k;
    CREATE TABLE m_sum (k UInt8, s SimpleAggregateFunction(sum, Nullable(UInt64))) ENGINE = AggregatingMergeTree ORDER BY k;
    CREATE TABLE m_max (k UInt8, s SimpleAggregateFunction(max, Nullable(UInt64))) ENGINE = AggregatingMergeTree ORDER BY k;

    RESTORE TABLE o.n AS n_sum FROM Memory('b') SETTINGS allow_different_table_def = 1 FORMAT Null;
    RESTORE TABLE o.n AS n_max FROM Memory('b') SETTINGS allow_different_table_def = 1 FORMAT Null; -- { serverError CANNOT_RESTORE_TABLE }
    RESTORE TABLE o.lc AS lc_any FROM Memory('b') SETTINGS allow_different_table_def = 1 FORMAT Null;
    RESTORE TABLE o.lc AS lc_any_last FROM Memory('b') SETTINGS allow_different_table_def = 1 FORMAT Null; -- { serverError CANNOT_RESTORE_TABLE }
    RESTORE TABLE o.m AS m_sum FROM Memory('b') SETTINGS allow_different_table_def = 1 FORMAT Null;
    RESTORE TABLE o.m AS m_max FROM Memory('b') SETTINGS allow_different_table_def = 1 FORMAT Null; -- { serverError CANNOT_RESTORE_TABLE }

    INSERT INTO n_sum VALUES (1, 25);
    OPTIMIZE TABLE n_sum FINAL;
    SELECT 'n_sum', * FROM n_sum;
    SELECT 'lc_any', * FROM lc_any;
    INSERT INTO m_sum VALUES (1, 25);
    OPTIMIZE TABLE m_sum FINAL;
    SELECT 'm_sum', * FROM m_sum;
    SELECT 'refused', count() FROM merge(currentDatabase(), '^(n_max|lc_any_last|m_max)$');"

rm -rf "$dir"
