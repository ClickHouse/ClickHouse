#!/usr/bin/env bash
# Tags: no-ordinary-database, no-replicated-database
# no-ordinary-database: a refreshable view that is not `APPEND` needs an `Atomic` database.
# no-replicated-database: a refreshable view with a non-replicated target is refused in a Replicated database.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Every non-`APPEND` refresh copies the stored definition of its target into a temporary table, which must be accepted
# as it is, like any replay of a stored definition, even where a fresh definition would be refused now. Each target
# below is created while a check of a fresh definition allows it, and then the check applies: a table setting is
# turned off with `ALTER`, or the setting of the query is turned off in the view's query, which the refresh runs with.

# A target ordered by an expression named like one of its columns, as an earlier version stored it.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS rmv;
    DROP TABLE IF EXISTS tgt;
    DROP TABLE IF EXISTS src;
    CREATE TABLE src (s String) ENGINE = MergeTree ORDER BY s;
    INSERT INTO src VALUES ('HeLLo'), ('WoRLD');
"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE tgt (s String, \`lower(s)\` String) ENGINE = MergeTree ORDER BY lower(s) SETTINGS allow_suspicious_indices = 1;
    ALTER TABLE tgt MODIFY SETTING allow_suspicious_indices = 0;
"

# A fresh definition is still refused.
$CLICKHOUSE_CLIENT -q "CREATE TABLE tgt_fresh (s String, \`lower(s)\` String) ENGINE = MergeTree ORDER BY lower(s)" 2>&1 | grep -o -m1 "BAD_ARGUMENTS"

$CLICKHOUSE_CLIENT -q "
    CREATE MATERIALIZED VIEW rmv REFRESH EVERY 1 YEAR TO tgt EMPTY AS SELECT s, lower(s) FROM src;
    SYSTEM REFRESH VIEW rmv;
    SYSTEM WAIT VIEW rmv;
"
$CLICKHOUSE_CLIENT -q "SELECT * FROM tgt ORDER BY s"
$CLICKHOUSE_CLIENT -q "SELECT exception FROM system.view_refreshes WHERE database = currentDatabase() AND view = 'rmv'"

# The same for other checks of a fresh definition that depend on a setting of the query, not of the table:
# a `SimpleAggregateFunction` in the sorting key (`allow_suspicious_primary_key`) and the old `MergeTree`
# syntax (`allow_deprecated_syntax_for_merge_tree`).
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS src_kv;
    CREATE TABLE src_kv (d Date, key Int32, value UInt64) ENGINE = MergeTree ORDER BY key;
    INSERT INTO src_kv VALUES ('2024-01-01', 1, 10), ('2024-01-02', 2, 20);
"
$CLICKHOUSE_CLIENT --allow_suspicious_primary_key=1 -q "CREATE TABLE tgt_saf (key Int32, value SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY (value, key)"
$CLICKHOUSE_CLIENT --allow_deprecated_syntax_for_merge_tree=1 -q "CREATE TABLE tgt_old (d Date, key Int32, value UInt64) ENGINE = MergeTree(d, key, 8192)"
$CLICKHOUSE_CLIENT -q "
    CREATE MATERIALIZED VIEW rmv_saf REFRESH EVERY 1 YEAR TO tgt_saf EMPTY AS SELECT key, value FROM src_kv SETTINGS allow_suspicious_primary_key = 0;
    CREATE MATERIALIZED VIEW rmv_old REFRESH EVERY 1 YEAR TO tgt_old EMPTY AS SELECT d, key, value FROM src_kv SETTINGS allow_deprecated_syntax_for_merge_tree = 0;
"
$CLICKHOUSE_CLIENT -q "SYSTEM REFRESH VIEW rmv_saf; SYSTEM WAIT VIEW rmv_saf;"
$CLICKHOUSE_CLIENT -q "SYSTEM REFRESH VIEW rmv_old; SYSTEM WAIT VIEW rmv_old;"
$CLICKHOUSE_CLIENT -q "SELECT * FROM tgt_saf ORDER BY key"
$CLICKHOUSE_CLIENT -q "SELECT * FROM tgt_old ORDER BY key"
$CLICKHOUSE_CLIENT -q "SELECT view, exception FROM system.view_refreshes WHERE database = currentDatabase() AND view IN ('rmv_saf', 'rmv_old') ORDER BY view"

# A TTL that a fresh definition refuses without `allow_suspicious_ttl_expressions`.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE tgt_ttl (d Date, key Int32, value UInt64) ENGINE = MergeTree ORDER BY tuple()
        TTL d + INTERVAL 1 DAY RECOMPRESS CODEC(ZSTD(1), LZ4)
        SETTINGS allow_suspicious_ttl_expressions = 1;
    CREATE MATERIALIZED VIEW rmv_ttl REFRESH EVERY 1 YEAR TO tgt_ttl EMPTY AS SELECT d, key, value FROM src_kv;
"
$CLICKHOUSE_CLIENT -q "SYSTEM REFRESH VIEW rmv_ttl; SYSTEM WAIT VIEW rmv_ttl;"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM tgt_ttl"
$CLICKHOUSE_CLIENT -q "SELECT exception FROM system.view_refreshes WHERE database = currentDatabase() AND view = 'rmv_ttl'"

# Checks of a fresh definition elsewhere in `MergeTree` and in the column list, each of which a stored target can
# fail: a floating-point partition key, a projection of a `ReplacingMergeTree` (`deduplicate_merge_projection_mode`),
# a suspicious codec combination and statistics under `allow_statistics = 0` in the view's query.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS src_fv;
    CREATE TABLE src_fv (x Float32, k UInt64, v UInt64) ENGINE = MergeTree ORDER BY v;
    INSERT INTO src_fv VALUES (1.5, 1, 7), (2.5, 2, 8);
"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE tgt_float (x Float32, v UInt64) ENGINE = MergeTree PARTITION BY x ORDER BY v SETTINGS allow_floating_point_partition_key = 1;
    ALTER TABLE tgt_float MODIFY SETTING allow_floating_point_partition_key = 0;
    CREATE TABLE tgt_proj (k UInt64, v UInt64, PROJECTION p (SELECT k, v ORDER BY v)) ENGINE = ReplacingMergeTree ORDER BY k
        SETTINGS deduplicate_merge_projection_mode = 'drop';
    ALTER TABLE tgt_proj MODIFY SETTING deduplicate_merge_projection_mode = 'throw';
"
$CLICKHOUSE_CLIENT --allow_suspicious_codecs=1 -q "CREATE TABLE tgt_codec (v UInt64 CODEC(ZSTD(1), LZ4)) ENGINE = MergeTree ORDER BY v"
$CLICKHOUSE_CLIENT --allow_statistics=1 -q "CREATE TABLE tgt_stat (v UInt64 STATISTICS(tdigest)) ENGINE = MergeTree ORDER BY v"
$CLICKHOUSE_CLIENT -q "
    CREATE MATERIALIZED VIEW rmv_float REFRESH EVERY 1 YEAR TO tgt_float EMPTY AS SELECT x, v FROM src_fv;
    CREATE MATERIALIZED VIEW rmv_proj REFRESH EVERY 1 YEAR TO tgt_proj EMPTY AS SELECT k, v FROM src_fv;
    CREATE MATERIALIZED VIEW rmv_codec REFRESH EVERY 1 YEAR TO tgt_codec EMPTY AS SELECT v FROM src_fv SETTINGS allow_suspicious_codecs = 0;
    CREATE MATERIALIZED VIEW rmv_stat REFRESH EVERY 1 YEAR TO tgt_stat EMPTY AS SELECT v FROM src_fv SETTINGS allow_statistics = 0;
"
for name in float proj codec stat; do
    $CLICKHOUSE_CLIENT -q "SYSTEM REFRESH VIEW rmv_$name; SYSTEM WAIT VIEW rmv_$name;"
    $CLICKHOUSE_CLIENT -q "SELECT '$name', count() FROM tgt_$name"
done
$CLICKHOUSE_CLIENT -q "SELECT view, exception FROM system.view_refreshes WHERE database = currentDatabase() AND view IN ('rmv_float', 'rmv_proj', 'rmv_codec', 'rmv_stat') ORDER BY view"

# Checks that run after the factory: the types of the columns (`allow_suspicious_low_cardinality_types` in the view's
# query) and the sanity checks of the storage itself, a nullable sorting key without `allow_nullable_key`.
$CLICKHOUSE_CLIENT --allow_suspicious_low_cardinality_types=1 -q "CREATE TABLE tgt_lc (v LowCardinality(UInt64)) ENGINE = MergeTree ORDER BY tuple()"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE tgt_nk (v Nullable(UInt64)) ENGINE = MergeTree ORDER BY v SETTINGS allow_nullable_key = 1;
    ALTER TABLE tgt_nk MODIFY SETTING allow_nullable_key = 0;
    CREATE MATERIALIZED VIEW rmv_lc REFRESH EVERY 1 YEAR TO tgt_lc EMPTY AS SELECT v FROM src_fv SETTINGS allow_suspicious_low_cardinality_types = 0;
    CREATE MATERIALIZED VIEW rmv_nk REFRESH EVERY 1 YEAR TO tgt_nk EMPTY AS SELECT toNullable(v) AS v FROM src_fv;
"
for name in lc nk; do
    $CLICKHOUSE_CLIENT -q "SYSTEM REFRESH VIEW rmv_$name; SYSTEM WAIT VIEW rmv_$name;"
    $CLICKHOUSE_CLIENT -q "SELECT '$name', count() FROM tgt_$name"
done
$CLICKHOUSE_CLIENT -q "SELECT view, exception FROM system.view_refreshes WHERE database = currentDatabase() AND view IN ('rmv_lc', 'rmv_nk') ORDER BY view"

# The recreated target keeps its stored columns: `flatten_nested` of the refresh does not flatten a stored `Nested`,
# and `data_type_default_nullable` in the view's query does not make its columns `Nullable`.
$CLICKHOUSE_CLIENT --flatten_nested=0 -q "CREATE TABLE tgt_nested (k UInt32, n Nested(a UInt32, b String)) ENGINE = MergeTree ORDER BY k"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE tgt_nn (k UInt32, s String) ENGINE = MergeTree ORDER BY k;
    CREATE MATERIALIZED VIEW rmv_nested REFRESH EVERY 1 YEAR TO tgt_nested EMPTY
        AS SELECT toUInt32(1) AS k, [(toUInt32(2), 'x')]::Nested(a UInt32, b String) AS n;
    CREATE MATERIALIZED VIEW rmv_nn REFRESH EVERY 1 YEAR TO tgt_nn EMPTY
        AS SELECT toUInt32(1) AS k, 'v' AS s SETTINGS data_type_default_nullable = 1;
"
for name in nested nn; do
    $CLICKHOUSE_CLIENT -q "SYSTEM REFRESH VIEW rmv_$name; SYSTEM WAIT VIEW rmv_$name;"
    $CLICKHOUSE_CLIENT -q "SELECT '$name', count() FROM tgt_$name"
done
$CLICKHOUSE_CLIENT -q "SELECT table, name, type FROM system.columns WHERE database = currentDatabase() AND table IN ('tgt_nested', 'tgt_nn') ORDER BY table, position"
$CLICKHOUSE_CLIENT -q "SELECT view, exception FROM system.view_refreshes WHERE database = currentDatabase() AND view IN ('rmv_nested', 'rmv_nn') ORDER BY view"

# `use_legacy_to_time` in the view's query does not rewrite the stored `toTime` of the recreated target into `toTimeWithFixedDate`.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE tgt_tt (k UInt32, tm Time DEFAULT toTime(toDateTime('2024-01-01 01:02:03', 'UTC'))) ENGINE = MergeTree ORDER BY k;
    CREATE MATERIALIZED VIEW rmv_tt REFRESH EVERY 1 YEAR TO tgt_tt EMPTY AS SELECT toUInt32(1) AS k SETTINGS use_legacy_to_time = 1;
"
$CLICKHOUSE_CLIENT -q "SYSTEM REFRESH VIEW rmv_tt; SYSTEM WAIT VIEW rmv_tt;"
$CLICKHOUSE_CLIENT -q "SELECT 'tt', count() FROM tgt_tt"
$CLICKHOUSE_CLIENT -q "SELECT default_expression FROM system.columns WHERE database = currentDatabase() AND table = 'tgt_tt' AND name = 'tm'"

# Checks of the column list and the indices against the view's settings: a default that needs
# `allow_nonconst_timezone_arguments`, and a text index under `enable_full_text_index = 0`.
$CLICKHOUSE_CLIENT --allow_nonconst_timezone_arguments=1 -q "CREATE TABLE tgt_def (tz String, val DateTime DEFAULT now(tz)) ENGINE = MergeTree ORDER BY tuple()"
$CLICKHOUSE_CLIENT --enable_full_text_index=1 -q "CREATE TABLE tgt_text (k UInt32, s String, INDEX ix s TYPE text(tokenizer = 'splitByNonAlpha')) ENGINE = MergeTree ORDER BY k"
$CLICKHOUSE_CLIENT -q "
    CREATE MATERIALIZED VIEW rmv_def REFRESH EVERY 1 YEAR TO tgt_def EMPTY AS
        SELECT 'UTC' AS tz, toDateTime('2024-01-02 00:00:00', 'UTC') AS val SETTINGS allow_nonconst_timezone_arguments = 0;
    CREATE MATERIALIZED VIEW rmv_text REFRESH EVERY 1 YEAR TO tgt_text EMPTY AS
        SELECT toUInt32(7) AS k, 'next' AS s SETTINGS enable_full_text_index = 0;
"
for name in def text; do
    $CLICKHOUSE_CLIENT -q "SYSTEM REFRESH VIEW rmv_$name; SYSTEM WAIT VIEW rmv_$name;"
    $CLICKHOUSE_CLIENT -q "SELECT '$name', count() FROM tgt_$name"
done
$CLICKHOUSE_CLIENT -q "SELECT view, exception FROM system.view_refreshes WHERE database = currentDatabase() AND view IN ('rmv_def', 'rmv_text') ORDER BY view"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE rmv;
    DROP TABLE tgt;
    DROP TABLE rmv_saf;
    DROP TABLE tgt_saf;
    DROP TABLE rmv_old;
    DROP TABLE tgt_old;
    DROP TABLE rmv_ttl;
    DROP TABLE tgt_ttl;
    DROP TABLE rmv_float;
    DROP TABLE tgt_float;
    DROP TABLE rmv_proj;
    DROP TABLE tgt_proj;
    DROP TABLE rmv_codec;
    DROP TABLE tgt_codec;
    DROP TABLE rmv_stat;
    DROP TABLE tgt_stat;
    DROP TABLE rmv_lc;
    DROP TABLE tgt_lc;
    DROP TABLE rmv_nk;
    DROP TABLE tgt_nk;
    DROP TABLE rmv_def;
    DROP TABLE tgt_def;
    DROP TABLE rmv_text;
    DROP TABLE tgt_text;
    DROP TABLE rmv_nested;
    DROP TABLE tgt_nested;
    DROP TABLE rmv_nn;
    DROP TABLE tgt_nn;
    DROP TABLE rmv_tt;
    DROP TABLE tgt_tt;
    DROP TABLE src_fv;
    DROP TABLE src;
    DROP TABLE src_kv;
"
