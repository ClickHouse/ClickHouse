-- Tags: distributed, no-parallel

-- Uses `shard_0` / `shard_1` databases via `test_cluster_two_shards_different_databases`
-- to verify genuine co-located sharding (distinct data per shard, inserted via `Distributed`
-- tables) produces identical results for `optimize_intersect_by_sharding_key = 0` and `1`:
-- - `INTERSECT` (`INTERSECT DISTINCT`) and `INTERSECT ALL`
-- - same-table `INTERSECT` with different `WHERE` filters
-- - multi-column `INTERSECT` (sharding key at position 0 and position 1)
-- - duplicate column projection (`SELECT k, k`)
-- - three-way `INTERSECT` (`INTERSECT DISTINCT` and `INTERSECT ALL`)
-- - `SELECT DISTINCT` on branches
-- - outer `WHERE` filter pushdown over subquery `INTERSECT`
-- - `additional_result_filter` on top-level and nested `INTERSECT`
-- - `cityHash64` `String` sharding key
-- - declared `Distributed` type conversion (`UInt16 -> UInt8`, `DateTime64(3) -> String`
--   context-independent `__castColumn`, and `INCOMPATIBLE_COLUMNS` agreement for `DISTINCT`)

SET distributed_foreground_insert = 1;
SET prefer_localhost_replica = 0;
SET serialize_query_plan = 0;
SET max_rows_in_join = 0, max_bytes_in_join = 0, max_rows_in_distinct = 0, max_bytes_in_distinct = 0;

CREATE DATABASE IF NOT EXISTS shard_0;
CREATE DATABASE IF NOT EXISTS shard_1;

DROP VIEW IF EXISTS v_06187;
DROP TABLE IF EXISTS l_dist_06187;
DROP TABLE IF EXISTS r_dist_06187;
DROP TABLE IF EXISTS t_dist_06187;
DROP TABLE IF EXISTS l_dist_hash_06187;
DROP TABLE IF EXISTS r_dist_hash_06187;
DROP TABLE IF EXISTS l_dist_cast_06187;
DROP TABLE IF EXISTS r_dist_cast_06187;
DROP TABLE IF EXISTS dyn_write_06187;
DROP TABLE IF EXISTS dyn_read_06187;
DROP TABLE IF EXISTS dyn_expected_06187;
DROP TABLE IF EXISTS shard_0.dyn_local_06187;
DROP TABLE IF EXISTS shard_1.dyn_local_06187;
DROP TABLE IF EXISTS shard_0.dyn_expected_local_06187;
DROP TABLE IF EXISTS shard_1.dyn_expected_local_06187;
DROP TABLE IF EXISTS l_dist_dt_06187;
DROP TABLE IF EXISTS r_dist_dt_06187;
DROP TABLE IF EXISTS shard_0.l_local_06187;
DROP TABLE IF EXISTS shard_1.l_local_06187;
DROP TABLE IF EXISTS shard_0.r_local_06187;
DROP TABLE IF EXISTS shard_1.r_local_06187;
DROP TABLE IF EXISTS shard_0.t_local_06187;
DROP TABLE IF EXISTS shard_1.t_local_06187;
DROP TABLE IF EXISTS shard_0.l_local_hash_06187;
DROP TABLE IF EXISTS shard_1.l_local_hash_06187;
DROP TABLE IF EXISTS shard_0.r_local_hash_06187;
DROP TABLE IF EXISTS shard_1.r_local_hash_06187;
DROP TABLE IF EXISTS shard_0.l_local_cast_06187;
DROP TABLE IF EXISTS shard_1.l_local_cast_06187;
DROP TABLE IF EXISTS shard_0.r_local_cast_06187;
DROP TABLE IF EXISTS shard_1.r_local_cast_06187;
DROP TABLE IF EXISTS shard_0.l_local_dt_06187;
DROP TABLE IF EXISTS shard_1.l_local_dt_06187;
DROP TABLE IF EXISTS shard_0.r_local_dt_06187;
DROP TABLE IF EXISTS shard_1.r_local_dt_06187;

CREATE TABLE shard_0.l_local_06187 (k UInt64, v UInt64, lv UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_1.l_local_06187 (k UInt64, v UInt64, lv UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_0.r_local_06187 (rk UInt64, rv UInt64, raw_v UInt64) ENGINE = MergeTree ORDER BY rk;
CREATE TABLE shard_1.r_local_06187 (rk UInt64, rv UInt64, raw_v UInt64) ENGINE = MergeTree ORDER BY rk;
CREATE TABLE shard_0.t_local_06187 (tk UInt64, tv UInt64) ENGINE = MergeTree ORDER BY tk;
CREATE TABLE shard_1.t_local_06187 (tk UInt64, tv UInt64) ENGINE = MergeTree ORDER BY tk;

CREATE TABLE l_dist_06187 (k UInt64, v UInt64, lv UInt64)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'l_local_06187', k);
CREATE TABLE r_dist_06187 (rk UInt64, rv UInt64, raw_v UInt64)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'r_local_06187', rk);
CREATE TABLE t_dist_06187 (tk UInt64, tv UInt64)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 't_local_06187', tk);

INSERT INTO l_dist_06187 SELECT number % 100, number % 2, number FROM numbers(300);
INSERT INTO r_dist_06187 SELECT number % 80, number % 2, number * 10 FROM numbers(160);
INSERT INTO t_dist_06187 SELECT number % 60, number % 2 FROM numbers(120);

SELECT 'shards_populated',
    (SELECT count() > 0 FROM shard_0.l_local_06187),
    (SELECT count() > 0 FROM shard_1.l_local_06187),
    (SELECT count() > 0 FROM shard_0.r_local_06187),
    (SELECT count() > 0 FROM shard_1.r_local_06187),
    (SELECT count() > 0 FROM shard_0.t_local_06187),
    (SELECT count() > 0 FROM shard_1.t_local_06187);

SELECT 'intersect_distinct_equivalence';
SELECT count(), sum(k) FROM (
    SELECT k FROM l_dist_06187
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_06187
) SETTINGS optimize_intersect_by_sharding_key = 0;

SELECT count(), sum(k) FROM (
    SELECT k FROM l_dist_06187
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_06187
) SETTINGS optimize_intersect_by_sharding_key = 1;

SELECT 'intersect_all_equivalence';
SELECT count(), sum(k) FROM (
    SELECT k FROM l_dist_06187
    INTERSECT ALL
    SELECT rk FROM r_dist_06187
) SETTINGS optimize_intersect_by_sharding_key = 0;

SELECT count(), sum(k) FROM (
    SELECT k FROM l_dist_06187
    INTERSECT ALL
    SELECT rk FROM r_dist_06187
) SETTINGS optimize_intersect_by_sharding_key = 1;

SELECT 'subquery_and_view_arms';
-- A remote read inside a table expression is not a direct arm of `INTERSECT`.
SELECT countIf(explain LIKE '%ReadFromRemote%') FROM (
    EXPLAIN
    SELECT k FROM (SELECT k FROM l_dist_06187)
    INTERSECT ALL
    SELECT k FROM (SELECT k FROM l_dist_06187)
    SETTINGS optimize_intersect_by_sharding_key = 1
);
SELECT count(), sum(k) FROM (
    SELECT k FROM (SELECT k FROM l_dist_06187)
    INTERSECT ALL
    SELECT k FROM (SELECT k FROM l_dist_06187)
) SETTINGS optimize_intersect_by_sharding_key = 0;
SELECT count(), sum(k) FROM (
    SELECT k FROM (SELECT k FROM l_dist_06187)
    INTERSECT ALL
    SELECT k FROM (SELECT k FROM l_dist_06187)
) SETTINGS optimize_intersect_by_sharding_key = 1;
SELECT count(), sum(k) FROM (
    SELECT k FROM (SELECT k FROM l_dist_06187) AS a
    INTERSECT DISTINCT
    SELECT k FROM (SELECT k FROM l_dist_06187) AS b
) SETTINGS optimize_intersect_by_sharding_key = 0;
SELECT count(), sum(k) FROM (
    SELECT k FROM (SELECT k FROM l_dist_06187) AS a
    INTERSECT DISTINCT
    SELECT k FROM (SELECT k FROM l_dist_06187) AS b
) SETTINGS optimize_intersect_by_sharding_key = 1;

-- The conversion declared by the view has to run before intersecting the rows.
CREATE VIEW v_06187 (k UInt64, lv UInt8) AS SELECT k, lv FROM l_dist_06187;
SELECT count(), sum(lv) FROM (
    SELECT k, lv FROM v_06187
    INTERSECT ALL
    SELECT k, lv FROM l_dist_06187
) SETTINGS optimize_intersect_by_sharding_key = 0;
SELECT count(), sum(lv) FROM (
    SELECT k, lv FROM v_06187
    INTERSECT ALL
    SELECT k, lv FROM l_dist_06187
) SETTINGS optimize_intersect_by_sharding_key = 1;
DROP VIEW v_06187;

SELECT 'same_table_where_equivalence';
SELECT count(), sum(k) FROM (
    SELECT k FROM l_dist_06187 WHERE lv < 150
    INTERSECT DISTINCT
    SELECT k FROM l_dist_06187 WHERE lv >= 100
) SETTINGS optimize_intersect_by_sharding_key = 0;

SELECT count(), sum(k) FROM (
    SELECT k FROM l_dist_06187 WHERE lv < 150
    INTERSECT DISTINCT
    SELECT k FROM l_dist_06187 WHERE lv >= 100
) SETTINGS optimize_intersect_by_sharding_key = 1;

SELECT count(), sum(k) FROM (
    SELECT k FROM l_dist_06187 WHERE lv < 150
    INTERSECT ALL
    SELECT k FROM l_dist_06187 WHERE lv >= 100
) SETTINGS optimize_intersect_by_sharding_key = 0;

SELECT count(), sum(k) FROM (
    SELECT k FROM l_dist_06187 WHERE lv < 150
    INTERSECT ALL
    SELECT k FROM l_dist_06187 WHERE lv >= 100
) SETTINGS optimize_intersect_by_sharding_key = 1;

SELECT 'multi_column_equivalence';
SELECT count(), sum(k), sum(v) FROM (
    SELECT k, v FROM l_dist_06187
    INTERSECT DISTINCT
    SELECT rk, rv FROM r_dist_06187
) SETTINGS optimize_intersect_by_sharding_key = 0;

SELECT count(), sum(k), sum(v) FROM (
    SELECT k, v FROM l_dist_06187
    INTERSECT DISTINCT
    SELECT rk, rv FROM r_dist_06187
) SETTINGS optimize_intersect_by_sharding_key = 1;

SELECT count(), sum(k), sum(v) FROM (
    SELECT v, k FROM l_dist_06187
    INTERSECT ALL
    SELECT rv, rk FROM r_dist_06187
) SETTINGS optimize_intersect_by_sharding_key = 0;

SELECT count(), sum(k), sum(v) FROM (
    SELECT v, k FROM l_dist_06187
    INTERSECT ALL
    SELECT rv, rk FROM r_dist_06187
) SETTINGS optimize_intersect_by_sharding_key = 1;

SELECT 'duplicate_column_projection';
SELECT count(), sum(a), sum(b) FROM (
    SELECT k AS a, k AS b FROM l_dist_06187
    INTERSECT DISTINCT
    SELECT rk, rk FROM r_dist_06187
) SETTINGS optimize_intersect_by_sharding_key = 0;

SELECT count(), sum(a), sum(b) FROM (
    SELECT k AS a, k AS b FROM l_dist_06187
    INTERSECT DISTINCT
    SELECT rk, rk FROM r_dist_06187
) SETTINGS optimize_intersect_by_sharding_key = 1;

SELECT 'three_way_intersect_equivalence';
SELECT count(), sum(k) FROM (
    SELECT k FROM l_dist_06187
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_06187
    INTERSECT DISTINCT
    SELECT tk FROM t_dist_06187
) SETTINGS optimize_intersect_by_sharding_key = 0;

SELECT count(), sum(k) FROM (
    SELECT k FROM l_dist_06187
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_06187
    INTERSECT DISTINCT
    SELECT tk FROM t_dist_06187
) SETTINGS optimize_intersect_by_sharding_key = 1;

SELECT count(), sum(k) FROM (
    SELECT k FROM l_dist_06187
    INTERSECT ALL
    SELECT rk FROM r_dist_06187
    INTERSECT ALL
    SELECT tk FROM t_dist_06187
) SETTINGS optimize_intersect_by_sharding_key = 0;

SELECT count(), sum(k) FROM (
    SELECT k FROM l_dist_06187
    INTERSECT ALL
    SELECT rk FROM r_dist_06187
    INTERSECT ALL
    SELECT tk FROM t_dist_06187
) SETTINGS optimize_intersect_by_sharding_key = 1;

SELECT 'distinct_branches_and_outer_filter';
SELECT count(), sum(k) FROM (
    SELECT DISTINCT k FROM l_dist_06187
    INTERSECT DISTINCT
    SELECT DISTINCT rk FROM r_dist_06187
) SETTINGS optimize_intersect_by_sharding_key = 0;

SELECT count(), sum(k) FROM (
    SELECT DISTINCT k FROM l_dist_06187
    INTERSECT DISTINCT
    SELECT DISTINCT rk FROM r_dist_06187
) SETTINGS optimize_intersect_by_sharding_key = 1;

SELECT k FROM (
    SELECT k FROM l_dist_06187
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_06187
) WHERE k < 10 ORDER BY k
SETTINGS optimize_intersect_by_sharding_key = 0;

SELECT k FROM (
    SELECT k FROM l_dist_06187
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_06187
) WHERE k < 10 ORDER BY k
SETTINGS optimize_intersect_by_sharding_key = 1;

SELECT 'additional_result_filter_top_level';
-- Each top-level branch applies the filter to its own projection, so both expose `k`.
SELECT k FROM l_dist_06187
INTERSECT DISTINCT
SELECT rk AS k FROM r_dist_06187
SETTINGS optimize_intersect_by_sharding_key = 0, additional_result_filter = '0';

SELECT k FROM l_dist_06187
INTERSECT DISTINCT
SELECT rk AS k FROM r_dist_06187
SETTINGS optimize_intersect_by_sharding_key = 1, additional_result_filter = '0';

SELECT k FROM l_dist_06187
INTERSECT DISTINCT
SELECT rk AS k FROM r_dist_06187
SETTINGS optimize_intersect_by_sharding_key = 0, additional_result_filter = 'k = 0';

SELECT k FROM l_dist_06187
INTERSECT DISTINCT
SELECT rk AS k FROM r_dist_06187
SETTINGS optimize_intersect_by_sharding_key = 1, additional_result_filter = 'k = 0';

SELECT 'additional_result_filter_outer_select';
-- Only the outer `SELECT` applies the filter, so `0` suppresses even the aggregate row.
SELECT count() FROM (
    SELECT k FROM l_dist_06187
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_06187
) SETTINGS optimize_intersect_by_sharding_key = 0, additional_result_filter = '0';

SELECT count() FROM (
    SELECT k FROM l_dist_06187
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_06187
) SETTINGS optimize_intersect_by_sharding_key = 1, additional_result_filter = '0';

SELECT k FROM (
    SELECT k FROM l_dist_06187
    INTERSECT DISTINCT
    SELECT rk AS k FROM r_dist_06187
) ORDER BY k
SETTINGS optimize_intersect_by_sharding_key = 0, additional_result_filter = 'k < 5';

SELECT k FROM (
    SELECT k FROM l_dist_06187
    INTERSECT DISTINCT
    SELECT rk AS k FROM r_dist_06187
) ORDER BY k
SETTINGS optimize_intersect_by_sharding_key = 1, additional_result_filter = 'k < 5';

SELECT 'explicit_alias_list_and_cte_and_shard_pruning';
SELECT count(), sum(x) FROM (
    SELECT k FROM l_dist_06187
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_06187
) AS t(x)
SETTINGS optimize_intersect_by_sharding_key = 0;

SELECT count(), sum(x) FROM (
    SELECT k FROM l_dist_06187
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_06187
) AS t(x)
SETTINGS optimize_intersect_by_sharding_key = 1;

WITH t(x) AS (
    SELECT k FROM l_dist_06187
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_06187
)
SELECT count(), sum(x) FROM t
SETTINGS optimize_intersect_by_sharding_key = 0;

WITH t(x) AS (
    SELECT k FROM l_dist_06187
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_06187
)
SELECT count(), sum(x) FROM t
SETTINGS optimize_intersect_by_sharding_key = 1;

SELECT k FROM (
    SELECT k FROM l_dist_06187 WHERE k = 5
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_06187 WHERE rk = 5
)
SETTINGS optimize_intersect_by_sharding_key = 0, optimize_skip_unused_shards = 1;

SELECT k FROM (
    SELECT k FROM l_dist_06187 WHERE k = 5
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_06187 WHERE rk = 5
)
SETTINGS optimize_intersect_by_sharding_key = 1, optimize_skip_unused_shards = 1;

SELECT k FROM (
    SELECT k FROM l_dist_06187 WHERE k IN (5, 7)
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_06187 WHERE rk IN (5, 7)
) ORDER BY k
SETTINGS optimize_intersect_by_sharding_key = 0, optimize_skip_unused_shards = 1;

SELECT k FROM (
    SELECT k FROM l_dist_06187 WHERE k IN (5, 7)
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_06187 WHERE rk IN (5, 7)
) ORDER BY k
SETTINGS optimize_intersect_by_sharding_key = 1, optimize_skip_unused_shards = 1;

SELECT count() FROM (
    SELECT k FROM l_dist_06187 WHERE k = 0
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_06187 WHERE rk = 1
)
SETTINGS optimize_intersect_by_sharding_key = 0, optimize_skip_unused_shards = 1;

SELECT count() FROM (
    SELECT k FROM l_dist_06187 WHERE k = 0
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_06187 WHERE rk = 1
)
SETTINGS optimize_intersect_by_sharding_key = 1, optimize_skip_unused_shards = 1;

SELECT 'hash_string_sharding_equivalence';
CREATE TABLE shard_0.l_local_hash_06187 (s String, lv UInt64) ENGINE = MergeTree ORDER BY s;
CREATE TABLE shard_1.l_local_hash_06187 (s String, lv UInt64) ENGINE = MergeTree ORDER BY s;
CREATE TABLE shard_0.r_local_hash_06187 (rs String, rv UInt64) ENGINE = MergeTree ORDER BY rs;
CREATE TABLE shard_1.r_local_hash_06187 (rs String, rv UInt64) ENGINE = MergeTree ORDER BY rs;

CREATE TABLE l_dist_hash_06187 (s String, lv UInt64)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'l_local_hash_06187', cityHash64(s));
CREATE TABLE r_dist_hash_06187 (rs String, rv UInt64)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'r_local_hash_06187', cityHash64(rs));

INSERT INTO l_dist_hash_06187 SELECT concat('u_', toString(number % 100)), number FROM numbers(200);
INSERT INTO r_dist_hash_06187 SELECT concat('u_', toString(number % 50)), number * 3 FROM numbers(150);

SELECT count() FROM (
    SELECT s FROM l_dist_hash_06187
    INTERSECT DISTINCT
    SELECT rs FROM r_dist_hash_06187
) SETTINGS optimize_intersect_by_sharding_key = 0;

SELECT count() FROM (
    SELECT s FROM l_dist_hash_06187
    INTERSECT DISTINCT
    SELECT rs FROM r_dist_hash_06187
) SETTINGS optimize_intersect_by_sharding_key = 1;

SELECT count() FROM (
    SELECT s FROM l_dist_hash_06187
    INTERSECT ALL
    SELECT rs FROM r_dist_hash_06187
) SETTINGS optimize_intersect_by_sharding_key = 0;

SELECT count() FROM (
    SELECT s FROM l_dist_hash_06187
    INTERSECT ALL
    SELECT rs FROM r_dist_hash_06187
) SETTINGS optimize_intersect_by_sharding_key = 1;

SELECT 'declared_type_conversion_and_context_independent_cast';
-- Physical rk is UInt16(256, 257), declared UInt8 -> wraps to 0, 1 matching k = 0, 1 on the same shard.
CREATE TABLE shard_0.l_local_cast_06187 (k UInt8) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_1.l_local_cast_06187 (k UInt8) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_0.r_local_cast_06187 (rk UInt16) ENGINE = MergeTree ORDER BY rk;
CREATE TABLE shard_1.r_local_cast_06187 (rk UInt16) ENGINE = MergeTree ORDER BY rk;

INSERT INTO shard_0.l_local_cast_06187 VALUES (0), (2);
INSERT INTO shard_1.l_local_cast_06187 VALUES (1), (3);
INSERT INTO shard_0.r_local_cast_06187 VALUES (256);
INSERT INTO shard_1.r_local_cast_06187 VALUES (257);

CREATE TABLE l_dist_cast_06187 (k UInt8)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'l_local_cast_06187', k);
CREATE TABLE r_dist_cast_06187 (rk UInt8)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'r_local_cast_06187', rk);

SELECT k FROM (
    SELECT k FROM l_dist_cast_06187
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_cast_06187
) ORDER BY k
SETTINGS optimize_intersect_by_sharding_key = 0;

SELECT k FROM (
    SELECT k FROM l_dist_cast_06187
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_cast_06187
) ORDER BY k
SETTINGS optimize_intersect_by_sharding_key = 1;

SELECT 'dynamic_time_zone';
-- `Dynamic` only exposes the stored time zones at execution. Force `shared_v` into shared storage.
SET session_timezone = 'UTC';
CREATE TABLE shard_0.dyn_local_06187 (k UInt64, v Dynamic, shared_v Dynamic(max_types=0), explicit_v Dynamic) ENGINE = Memory;
CREATE TABLE shard_1.dyn_local_06187 AS shard_0.dyn_local_06187;
CREATE TABLE shard_0.dyn_expected_local_06187 (k UInt64, v String, shared_v String, explicit_v String) ENGINE = Memory;
CREATE TABLE shard_1.dyn_expected_local_06187 AS shard_0.dyn_expected_local_06187;
CREATE TABLE dyn_write_06187 AS shard_0.dyn_local_06187
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'dyn_local_06187', k);
CREATE TABLE dyn_read_06187 AS shard_0.dyn_expected_local_06187
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'dyn_local_06187', k);
CREATE TABLE dyn_expected_06187 AS shard_0.dyn_expected_local_06187
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'dyn_expected_local_06187', k);

INSERT INTO dyn_write_06187 SELECT 0,
    toDateTime('2020-01-01 00:00:00')::Dynamic,
    CAST(toDateTime64('2020-01-01 00:00:00.123', 3), 'Dynamic(max_types=0)'),
    toDateTime('2020-01-01 00:00:00', 'UTC')::Dynamic;
INSERT INTO dyn_expected_06187 VALUES (0, '2020-01-01 09:00:00', '2020-01-01 09:00:00.123', '2020-01-01 00:00:00');

SET session_timezone = 'Asia/Tokyo';
SELECT countIf(explain LIKE '%ReadFromRemote%') FROM (
    EXPLAIN
    SELECT k, v, shared_v, explicit_v FROM dyn_read_06187
    INTERSECT ALL
    SELECT k, v, shared_v, explicit_v FROM dyn_expected_06187
    SETTINGS optimize_intersect_by_sharding_key = 1
);
SELECT count() FROM (
    SELECT k, v, shared_v, explicit_v FROM dyn_read_06187
    INTERSECT ALL
    SELECT k, v, shared_v, explicit_v FROM dyn_expected_06187
) SETTINGS optimize_intersect_by_sharding_key = 0;
SELECT count() FROM (
    SELECT k, v, shared_v, explicit_v FROM dyn_read_06187
    INTERSECT ALL
    SELECT k, v, shared_v, explicit_v FROM dyn_expected_06187
) SETTINGS optimize_intersect_by_sharding_key = 1;
SELECT count() FROM (
    SELECT k, v, shared_v, explicit_v FROM dyn_read_06187
    INTERSECT DISTINCT
    SELECT k, v, shared_v, explicit_v FROM dyn_expected_06187
) SETTINGS optimize_intersect_by_sharding_key = 0;
SELECT count() FROM (
    SELECT k, v, shared_v, explicit_v FROM dyn_read_06187
    INTERSECT DISTINCT
    SELECT k, v, shared_v, explicit_v FROM dyn_expected_06187
) SETTINGS optimize_intersect_by_sharding_key = 1;

-- The implicit time zone must come from the initiator at query time, not from the shard table at creation.
-- An explicit `UTC` and the session's `date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands` must be preserved.
SET session_timezone = 'UTC', allow_suspicious_low_cardinality_types = 1;
CREATE TABLE shard_0.l_local_dt_06187
(
    k UInt64, s String, dt String, dt64 String, n String, lc String, arr Array(String)
) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_1.l_local_dt_06187 AS shard_0.l_local_dt_06187;
CREATE TABLE shard_0.r_local_dt_06187
(
    rk UInt64, rs DateTime64(3, 'UTC'), dt DateTime, dt64 DateTime64(3), n Nullable(DateTime), lc LowCardinality(DateTime), arr Array(DateTime)
) ENGINE = MergeTree ORDER BY rk;
CREATE TABLE shard_1.r_local_dt_06187 AS shard_0.r_local_dt_06187;

INSERT INTO shard_0.l_local_dt_06187 VALUES
    (0, '2020-01-01 00:00:00.100', '2020-01-01 09:00:00', '2020-01-01 09:00:00.100',
        '2020-01-01 09:00:00', '2020-01-01 09:00:00', ['2020-01-01 09:00:00']);
INSERT INTO shard_0.r_local_dt_06187 VALUES
    (0, '2020-01-01 00:00:00.100', '2020-01-01 00:00:00', '2020-01-01 00:00:00.100',
        '2020-01-01 00:00:00', '2020-01-01 00:00:00', ['2020-01-01 00:00:00']);

CREATE TABLE l_dist_dt_06187 AS shard_0.l_local_dt_06187
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'l_local_dt_06187', k);
CREATE TABLE r_dist_dt_06187 (rk UInt64, rs String, dt String, dt64 String, n String, lc String, arr Array(String))
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'r_local_dt_06187', rk);

SET session_timezone = 'Asia/Tokyo', date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands = 1;
SELECT countIf(explain LIKE '%ReadFromRemote%') FROM (
    EXPLAIN
    SELECT k, s, dt, dt64, n, lc, arr FROM l_dist_dt_06187
    INTERSECT ALL
    SELECT rk, rs, dt, dt64, n, lc, arr FROM r_dist_dt_06187
    SETTINGS optimize_intersect_by_sharding_key = 1
);

SELECT k, s, dt, dt64, n, lc, arr FROM l_dist_dt_06187
INTERSECT ALL
SELECT rk, rs, dt, dt64, n, lc, arr FROM r_dist_dt_06187
SETTINGS optimize_intersect_by_sharding_key = 0;

SELECT k, s, dt, dt64, n, lc, arr FROM l_dist_dt_06187
INTERSECT ALL
SELECT rk, rs, dt, dt64, n, lc, arr FROM r_dist_dt_06187
SETTINGS optimize_intersect_by_sharding_key = 1;

SELECT k, s, dt, dt64, n, lc, arr FROM l_dist_dt_06187
INTERSECT DISTINCT
SELECT rk, rs, dt, dt64, n, lc, arr FROM r_dist_dt_06187
SETTINGS optimize_intersect_by_sharding_key = 0;

SELECT k, s, dt, dt64, n, lc, arr FROM l_dist_dt_06187
INTERSECT DISTINCT
SELECT rk, rs, dt, dt64, n, lc, arr FROM r_dist_dt_06187
SETTINGS optimize_intersect_by_sharding_key = 1;

-- The implicit target time zone is not in the declared type name. Keep the two original reads.
SELECT countIf(explain LIKE '%ReadFromRemote%') FROM (
    EXPLAIN
    SELECT k, toDateTime(dt) FROM l_dist_dt_06187
    INTERSECT ALL
    SELECT rk, toDateTime(dt) FROM r_dist_dt_06187
    SETTINGS optimize_intersect_by_sharding_key = 1
);
SET session_timezone = DEFAULT, allow_suspicious_low_cardinality_types = DEFAULT;
SET date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands = DEFAULT;

-- Context-aware conversion settings must match `RemoteQueryExecutor::adaptBlockStructure`.
-- Here `cast_string_to_dynamic_use_inference = 1` parses physical `String` ('1') as `Int64(1)` inside
-- `Dynamic`, so it matches an `Int64(1)` `Dynamic` value in the other arm.
SELECT 'dynamic_string_inference';
CREATE TABLE shard_0.dyn_str_local_06187 (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_1.dyn_str_local_06187 AS shard_0.dyn_str_local_06187;
CREATE TABLE shard_0.dyn_int_local_06187 (k UInt64, v Dynamic) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_1.dyn_int_local_06187 AS shard_0.dyn_int_local_06187;

INSERT INTO shard_0.dyn_str_local_06187 VALUES (0, '1'), (2, 'not_a_number');
INSERT INTO shard_1.dyn_str_local_06187 VALUES (1, '1');
INSERT INTO shard_0.dyn_int_local_06187 VALUES (0, toInt64(1)::Dynamic), (2, toInt64(2)::Dynamic);
INSERT INTO shard_1.dyn_int_local_06187 VALUES (1, toInt64(1)::Dynamic);

CREATE TABLE dyn_str_dist_06187 (k UInt64, v Dynamic)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'dyn_str_local_06187', k);
CREATE TABLE dyn_int_dist_06187 (k UInt64, v Dynamic)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'dyn_int_local_06187', k);

SET cast_string_to_dynamic_use_inference = 1;
SELECT countIf(explain LIKE '%ReadFromRemote%') FROM (
    EXPLAIN
    SELECT k, v FROM dyn_str_dist_06187
    INTERSECT ALL
    SELECT k, v FROM dyn_int_dist_06187
    SETTINGS optimize_intersect_by_sharding_key = 1
);
SELECT k, v, dynamicType(v) FROM (
    SELECT k, v FROM dyn_str_dist_06187
    INTERSECT ALL
    SELECT k, v FROM dyn_int_dist_06187
) ORDER BY k
SETTINGS optimize_intersect_by_sharding_key = 0;
SELECT k, v, dynamicType(v) FROM (
    SELECT k, v FROM dyn_str_dist_06187
    INTERSECT ALL
    SELECT k, v FROM dyn_int_dist_06187
) ORDER BY k
SETTINGS optimize_intersect_by_sharding_key = 1;
SELECT k, v, dynamicType(v) FROM (
    SELECT k, v FROM dyn_str_dist_06187
    INTERSECT DISTINCT
    SELECT k, v FROM dyn_int_dist_06187
) ORDER BY k
SETTINGS optimize_intersect_by_sharding_key = 0;
SELECT k, v, dynamicType(v) FROM (
    SELECT k, v FROM dyn_str_dist_06187
    INTERSECT DISTINCT
    SELECT k, v FROM dyn_int_dist_06187
) ORDER BY k
SETTINGS optimize_intersect_by_sharding_key = 1;
SET cast_string_to_dynamic_use_inference = DEFAULT;

DROP TABLE dyn_str_dist_06187;
DROP TABLE dyn_int_dist_06187;
DROP TABLE shard_0.dyn_str_local_06187;
DROP TABLE shard_1.dyn_str_local_06187;
DROP TABLE shard_0.dyn_int_local_06187;
DROP TABLE shard_1.dyn_int_local_06187;

DROP TABLE l_dist_06187;
DROP TABLE r_dist_06187;
DROP TABLE t_dist_06187;
DROP TABLE l_dist_hash_06187;
DROP TABLE r_dist_hash_06187;
DROP TABLE l_dist_cast_06187;
DROP TABLE r_dist_cast_06187;
DROP TABLE dyn_write_06187;
DROP TABLE dyn_read_06187;
DROP TABLE dyn_expected_06187;
DROP TABLE shard_0.dyn_local_06187;
DROP TABLE shard_1.dyn_local_06187;
DROP TABLE shard_0.dyn_expected_local_06187;
DROP TABLE shard_1.dyn_expected_local_06187;
DROP TABLE l_dist_dt_06187;
DROP TABLE r_dist_dt_06187;
DROP TABLE shard_0.l_local_06187;
DROP TABLE shard_1.l_local_06187;
DROP TABLE shard_0.r_local_06187;
DROP TABLE shard_1.r_local_06187;
DROP TABLE shard_0.t_local_06187;
DROP TABLE shard_1.t_local_06187;
DROP TABLE shard_0.l_local_hash_06187;
DROP TABLE shard_1.l_local_hash_06187;
DROP TABLE shard_0.r_local_hash_06187;
DROP TABLE shard_1.r_local_hash_06187;
DROP TABLE shard_0.l_local_cast_06187;
DROP TABLE shard_1.l_local_cast_06187;
DROP TABLE shard_0.r_local_cast_06187;
DROP TABLE shard_1.r_local_cast_06187;
DROP TABLE shard_0.l_local_dt_06187;
DROP TABLE shard_1.l_local_dt_06187;
DROP TABLE shard_0.r_local_dt_06187;
DROP TABLE shard_1.r_local_dt_06187;
