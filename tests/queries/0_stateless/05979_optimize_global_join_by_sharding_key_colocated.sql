-- Tags: distributed, no-parallel
-- Uses shared `shard_0` / `shard_1` databases via `test_cluster_two_shards_different_databases`
-- to verify genuine co-located sharding (distinct data per shard, inserted via Distributed tables)
-- produces identical results with `optimize_global_join_by_sharding_key = 0` and `1`, while eliminating
-- temporary table broadcast and enforcing row policies safely.

SET distributed_foreground_insert = 1;
SET prefer_localhost_replica = 0;
SET prefer_global_in_and_join = 0;
SET distributed_product_mode = 'deny';
SET serialize_query_plan = 0;

CREATE DATABASE IF NOT EXISTS shard_0;
CREATE DATABASE IF NOT EXISTS shard_1;

DROP TABLE IF EXISTS l_dist_05979;
DROP TABLE IF EXISTS r_dist_05979;
DROP TABLE IF EXISTS l_dist_hash_05979;
DROP TABLE IF EXISTS r_dist_hash_05979;
DROP TABLE IF EXISTS shard_0.l_local_05979;
DROP TABLE IF EXISTS shard_1.l_local_05979;
DROP TABLE IF EXISTS shard_0.r_local_05979;
DROP TABLE IF EXISTS shard_1.r_local_05979;
DROP TABLE IF EXISTS shard_0.l_local_hash_05979;
DROP TABLE IF EXISTS shard_1.l_local_hash_05979;
DROP TABLE IF EXISTS shard_0.r_local_hash_05979;
DROP TABLE IF EXISTS shard_1.r_local_hash_05979;
DROP TABLE IF EXISTS l_dist_tz_05979;
DROP TABLE IF EXISTS r_dist_tz_05979;
DROP TABLE IF EXISTS shard_0.l_local_tz_05979;
DROP TABLE IF EXISTS shard_1.l_local_tz_05979;
DROP TABLE IF EXISTS shard_0.r_local_tz_05979;
DROP TABLE IF EXISTS shard_1.r_local_tz_05979;
DROP TABLE IF EXISTS l_dist_tz_src_05979;
DROP TABLE IF EXISTS r_dist_tz_src_05979;
DROP TABLE IF EXISTS shard_0.l_local_tz_src_05979;
DROP TABLE IF EXISTS shard_1.l_local_tz_src_05979;
DROP TABLE IF EXISTS shard_0.r_local_tz_src_05979;
DROP TABLE IF EXISTS shard_1.r_local_tz_src_05979;
DROP TABLE IF EXISTS l_dist_tz_dyn_05979;
DROP TABLE IF EXISTS r_dist_tz_dyn_05979;
DROP TABLE IF EXISTS shard_0.l_local_tz_dyn_05979;
DROP TABLE IF EXISTS shard_1.l_local_tz_dyn_05979;
DROP TABLE IF EXISTS shard_0.r_local_tz_dyn_05979;
DROP TABLE IF EXISTS shard_1.r_local_tz_dyn_05979;
DROP ROW POLICY IF EXISTS rp_r_05979 ON r_dist_05979;
DROP ROW POLICY IF EXISTS rp_l_05979 ON l_dist_05979;
DROP USER IF EXISTS u_05979;

CREATE TABLE shard_0.l_local_05979 (k UInt64, lv UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_1.l_local_05979 (k UInt64, lv UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_0.r_local_05979 (rk UInt64, rv UInt64) ENGINE = MergeTree ORDER BY rk;
CREATE TABLE shard_1.r_local_05979 (rk UInt64, rv UInt64) ENGINE = MergeTree ORDER BY rk;

CREATE TABLE l_dist_05979 (k UInt64, lv UInt64)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'l_local_05979', k);
CREATE TABLE r_dist_05979 (rk UInt64, rv UInt64)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'r_local_05979', rk);

-- Insert through Distributed tables so rows are truly co-located by sharding key,
-- including duplicate keys on both sides to verify INNER ALL multiplicity.
INSERT INTO l_dist_05979 SELECT number % 100, number FROM numbers(300);
INSERT INTO r_dist_05979 SELECT number % 80, number * 10 FROM numbers(160);

-- Confirm data is actually split across both shards.
SELECT 'shards_populated',
    (SELECT count() > 0 FROM shard_0.l_local_05979),
    (SELECT count() > 0 FROM shard_1.l_local_05979),
    (SELECT count() > 0 FROM shard_0.r_local_05979),
    (SELECT count() > 0 FROM shard_1.r_local_05979);

SELECT 'direct_sharding_exact_equivalence';
SELECT count(), sum(l.lv), sum(r.rv), sum(l.k * 1000 + l.lv + r.rv)
FROM l_dist_05979 AS l GLOBAL INNER ALL JOIN r_dist_05979 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 0;

SELECT count(), sum(l.lv), sum(r.rv), sum(l.k * 1000 + l.lv + r.rv)
FROM l_dist_05979 AS l GLOBAL INNER ALL JOIN r_dist_05979 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10;

-- Hash sharding key (`cityHash64`) with String keys across real shards.
CREATE TABLE shard_0.l_local_hash_05979 (s String, lv UInt64) ENGINE = MergeTree ORDER BY s;
CREATE TABLE shard_1.l_local_hash_05979 (s String, lv UInt64) ENGINE = MergeTree ORDER BY s;
CREATE TABLE shard_0.r_local_hash_05979 (rs String, rv UInt64) ENGINE = MergeTree ORDER BY rs;
CREATE TABLE shard_1.r_local_hash_05979 (rs String, rv UInt64) ENGINE = MergeTree ORDER BY rs;

CREATE TABLE l_dist_hash_05979 (s String, lv UInt64)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'l_local_hash_05979', cityHash64(s));
CREATE TABLE r_dist_hash_05979 (rs String, rv UInt64)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'r_local_hash_05979', cityHash64(rs));

INSERT INTO l_dist_hash_05979 SELECT concat('u_', toString(number % 100)), number FROM numbers(200);
INSERT INTO r_dist_hash_05979 SELECT concat('u_', toString(number % 50)), number * 3 FROM numbers(150);

SELECT 'hash_sharding_exact_equivalence';
SELECT count(), sum(l.lv), sum(r.rv)
FROM l_dist_hash_05979 AS l GLOBAL INNER ALL JOIN r_dist_hash_05979 AS r ON l.s = r.rs
SETTINGS optimize_global_join_by_sharding_key = 0;

SELECT count(), sum(l.lv), sum(r.rv)
FROM l_dist_hash_05979 AS l GLOBAL INNER ALL JOIN r_dist_hash_05979 AS r ON l.s = r.rs
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10;

-- Implicit-timezone DateTime column on right Distributed table: must preserve the declared type's
-- captured timezone instead of re-parsing under session_timezone.
-- Pin `session_timezone = 'UTC'` at CREATE TABLE time so the reference output is deterministic even
-- when the test runner randomizes session_timezone (e.g. Europe/Amsterdam).
CREATE TABLE shard_0.l_local_tz_05979 (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_1.l_local_tz_05979 (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_0.r_local_tz_05979 (k UInt64, ts String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_1.r_local_tz_05979 (k UInt64, ts String) ENGINE = MergeTree ORDER BY k;

SET session_timezone = 'UTC';
CREATE TABLE l_dist_tz_05979 (k UInt64)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'l_local_tz_05979', k);
CREATE TABLE r_dist_tz_05979 (k UInt64, ts DateTime)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'r_local_tz_05979', k);

INSERT INTO l_dist_tz_05979 VALUES (1);
INSERT INTO r_dist_tz_05979 VALUES (1, '2026-12-01 12:00:00');

SELECT 'implicit_timezone_datetime_preserved';
SELECT toUnixTimestamp(r.ts)
FROM l_dist_tz_05979 AS l GLOBAL INNER ALL JOIN r_dist_tz_05979 AS r ON l.k = r.k
SETTINGS optimize_global_join_by_sharding_key = 0, session_timezone = 'Asia/Tokyo';

SELECT toUnixTimestamp(r.ts)
FROM l_dist_tz_05979 AS l GLOBAL INNER ALL JOIN r_dist_tz_05979 AS r ON l.k = r.k
SETTINGS optimize_global_join_by_sharding_key = 1, session_timezone = 'Asia/Tokyo';

-- Physical implicit-timezone DateTime / DateTime64 columns converted to declared Date and String
-- under a non-UTC session_timezone: localized `__castColumn` must reconstruct implicit-timezone
-- source types under `session_timezone` just like `NativeReader::getTypeByName` on remote reads.
CREATE TABLE shard_0.l_local_tz_src_05979 (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_1.l_local_tz_src_05979 (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_0.r_local_tz_src_05979 (k UInt64, d DateTime, s DateTime64(3)) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_1.r_local_tz_src_05979 (k UInt64, d DateTime, s DateTime64(3)) ENGINE = MergeTree ORDER BY k;

CREATE TABLE l_dist_tz_src_05979 (k UInt64)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'l_local_tz_src_05979', k);
CREATE TABLE r_dist_tz_src_05979 (k UInt64, d Date, s String)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'r_local_tz_src_05979', k);

INSERT INTO l_dist_tz_src_05979 VALUES (1), (2);
INSERT INTO r_dist_tz_src_05979 VALUES (1, '2026-12-01', '2026-12-01 00:00:00.123'), (2, '2026-12-01', '2026-12-01 00:00:00.123');

SELECT 'implicit_timezone_source_to_date_and_string';
SELECT r.d, toUInt16(r.d), r.s
FROM l_dist_tz_src_05979 AS l GLOBAL INNER ALL JOIN r_dist_tz_src_05979 AS r ON l.k = r.k
ORDER BY l.k
SETTINGS optimize_global_join_by_sharding_key = 0, session_timezone = 'America/Los_Angeles';

SELECT r.d, toUInt16(r.d), r.s
FROM l_dist_tz_src_05979 AS l GLOBAL INNER ALL JOIN r_dist_tz_src_05979 AS r ON l.k = r.k
ORDER BY l.k
SETTINGS optimize_global_join_by_sharding_key = 1, session_timezone = 'America/Los_Angeles', max_rows_to_transfer = 1;

-- Physical Dynamic column holding implicit-timezone DateTime values converted to declared Date
-- under a different session_timezone: runtime variant types must also refresh to initiator's timezone.
CREATE TABLE shard_0.l_local_tz_dyn_05979 (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_1.l_local_tz_dyn_05979 (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_0.r_local_tz_dyn_05979 (k UInt64, d Dynamic) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_1.r_local_tz_dyn_05979 (k UInt64, d Dynamic) ENGINE = MergeTree ORDER BY k;

CREATE TABLE l_dist_tz_dyn_05979 (k UInt64)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'l_local_tz_dyn_05979', k);
CREATE TABLE r_dist_tz_dyn_05979 (k UInt64, d Dynamic)
ENGINE = Distributed('test_cluster_two_shards_different_databases', '', 'r_local_tz_dyn_05979', k);

INSERT INTO l_dist_tz_dyn_05979 VALUES (1), (2);
INSERT INTO r_dist_tz_dyn_05979 SELECT number, toDateTime('2026-12-01 00:00:00') FROM numbers(1, 2);
ALTER TABLE r_dist_tz_dyn_05979 MODIFY COLUMN d Date;

SELECT 'dynamic_implicit_timezone_to_date';
SELECT l.k, r.d
FROM l_dist_tz_dyn_05979 AS l GLOBAL INNER ALL JOIN r_dist_tz_dyn_05979 AS r ON l.k = r.k
ORDER BY l.k
SETTINGS optimize_global_join_by_sharding_key = 0, session_timezone = 'America/Los_Angeles';

SELECT l.k, r.d
FROM l_dist_tz_dyn_05979 AS l GLOBAL INNER ALL JOIN r_dist_tz_dyn_05979 AS r ON l.k = r.k
ORDER BY l.k
SETTINGS optimize_global_join_by_sharding_key = 1, session_timezone = 'America/Los_Angeles', max_rows_to_transfer = 1;

-- Verify explicit 3rd-argument timezone override on `__castColumn` (simulates initiator vs shard
-- having different server default timezones when `session_timezone` is empty), including nested
-- Dynamic values inside shared variants (`Array(Dynamic)` inside `Dynamic(max_types=0)`).
SELECT 'cast_column_explicit_initiator_timezone';
SELECT
    __castColumn(toDateTime('2026-12-01 00:00:00'), 'Date', 'America/Los_Angeles'),
    __castColumn(toDateTime64('2026-12-01 00:00:00.123', 3), 'String', 'Asia/Tokyo'),
    __castColumn(CAST(toDateTime('2026-12-01 00:00:00') AS Dynamic(max_types=0)), 'Date', 'America/Los_Angeles'),
    __castColumn(CAST([CAST(toDateTime('2026-12-01 00:00:00') AS Dynamic)] AS Dynamic(max_types=0)), 'Array(Date)', 'America/Los_Angeles');

-- Declared `Dynamic` right-side columns must skip localization so runtime `DateTime` / customized
-- `SimpleAggregateFunction(any, DateTime)` variants retain exact remote-boundary semantics (type names,
-- `dynamicElement` lookup, and shard-side timezone reconstruction). Also verify `__castColumn` directly
-- preserves customized implicit `DateTime` names.
SELECT 'dynamic_identity_preserves_implicit_datetime_type_name';
DROP TABLE IF EXISTS shard_0.r_local_dyn_id_05979;
DROP TABLE IF EXISTS shard_1.r_local_dyn_id_05979;
DROP TABLE IF EXISTS r_dist_dyn_id_05979;
CREATE TABLE shard_0.r_local_dyn_id_05979 (k UInt64, d Dynamic) ENGINE = Memory;
CREATE TABLE shard_1.r_local_dyn_id_05979 AS shard_0.r_local_dyn_id_05979 ENGINE = Memory;
CREATE TABLE r_dist_dyn_id_05979 (k UInt64, d Dynamic)
ENGINE = Distributed(test_cluster_two_shards_different_databases, '', r_local_dyn_id_05979, k);
INSERT INTO r_dist_dyn_id_05979
SELECT number, CAST(anySimpleState(toDateTime('2026-12-01 00:00:00')) AS Dynamic)
FROM numbers(1, 3) GROUP BY number;

SELECT l.k, dynamicType(r.d), dynamicElement(r.d, 'SimpleAggregateFunction(any, DateTime)')
FROM r_dist_dyn_id_05979 AS l GLOBAL INNER ALL JOIN r_dist_dyn_id_05979 AS r ON l.k = r.k
WHERE l.k <= 2
ORDER BY l.k
SETTINGS optimize_global_join_by_sharding_key = 0, session_timezone = 'UTC';

SELECT l.k, dynamicType(r.d), dynamicElement(r.d, 'SimpleAggregateFunction(any, DateTime)')
FROM r_dist_dyn_id_05979 AS l GLOBAL INNER ALL JOIN r_dist_dyn_id_05979 AS r ON l.k = r.k
WHERE l.k <= 2
ORDER BY l.k
SETTINGS optimize_global_join_by_sharding_key = 1, session_timezone = 'UTC';

-- Declared Dynamic column skips localization when referenced, so max_rows_to_transfer = 1 still fires.
SELECT count(), any(dynamicType(r.d))
FROM r_dist_dyn_id_05979 AS l GLOBAL INNER ALL JOIN r_dist_dyn_id_05979 AS r ON l.k = r.k
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 1; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Direct `__castColumn` on Dynamic with customized `SimpleAggregateFunction(any, DateTime)` preserves name.
SELECT dynamicType(c), dynamicElement(c, 'SimpleAggregateFunction(any, DateTime)')
FROM (
    SELECT __castColumn(CAST(anySimpleState(toDateTime('2026-12-01 00:00:00')) AS Dynamic), 'Dynamic', 'UTC') AS c
);

DROP TABLE r_dist_dyn_id_05979;
DROP TABLE shard_0.r_local_dyn_id_05979;
DROP TABLE shard_1.r_local_dyn_id_05979;

-- Authorization and row-policy guardrails on Distributed wrappers.
SELECT 'access_and_row_policy_guards';
CREATE USER u_05979 IDENTIFIED WITH no_password;
GRANT SELECT ON l_dist_05979 TO u_05979;

-- Missing right-table SELECT grant must be rejected identically for optimize = 0 and 1.
EXECUTE AS u_05979 SELECT count()
FROM l_dist_05979 AS l GLOBAL INNER ALL JOIN r_dist_05979 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 0; -- { serverError ACCESS_DENIED }

EXECUTE AS u_05979 SELECT count()
FROM l_dist_05979 AS l GLOBAL INNER ALL JOIN r_dist_05979 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1; -- { serverError ACCESS_DENIED }

GRANT SELECT ON r_dist_05979 TO u_05979;

-- Once granted, both modes succeed and return identical results (and optimize = 1 localizes).
EXECUTE AS u_05979 SELECT count()
FROM l_dist_05979 AS l GLOBAL INNER ALL JOIN r_dist_05979 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 0;

EXECUTE AS u_05979 SELECT count()
FROM l_dist_05979 AS l GLOBAL INNER ALL JOIN r_dist_05979 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10;

-- Row policy on the right Distributed wrapper must not be bypassed by localization.
CREATE ROW POLICY rp_r_05979 ON r_dist_05979 FOR SELECT USING rk != 1 TO u_05979;

EXECUTE AS u_05979 SELECT count()
FROM l_dist_05979 AS l GLOBAL INNER ALL JOIN r_dist_05979 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 0; -- { serverError ILLEGAL_PREWHERE }

EXECUTE AS u_05979 SELECT count()
FROM l_dist_05979 AS l GLOBAL INNER ALL JOIN r_dist_05979 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1; -- { serverError ILLEGAL_PREWHERE }

DROP ROW POLICY rp_r_05979 ON r_dist_05979;

-- Row policy on the left Distributed wrapper must also reject identically.
CREATE ROW POLICY rp_l_05979 ON l_dist_05979 FOR SELECT USING k != 1 TO u_05979;

EXECUTE AS u_05979 SELECT count()
FROM l_dist_05979 AS l GLOBAL INNER ALL JOIN r_dist_05979 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 0; -- { serverError ILLEGAL_PREWHERE }

EXECUTE AS u_05979 SELECT count()
FROM l_dist_05979 AS l GLOBAL INNER ALL JOIN r_dist_05979 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1; -- { serverError ILLEGAL_PREWHERE }

DROP ROW POLICY rp_l_05979 ON l_dist_05979;
DROP USER u_05979;

-- Cleanup
DROP TABLE l_dist_05979;
DROP TABLE r_dist_05979;
DROP TABLE l_dist_hash_05979;
DROP TABLE r_dist_hash_05979;
DROP TABLE l_dist_tz_05979;
DROP TABLE r_dist_tz_05979;
DROP TABLE l_dist_tz_src_05979;
DROP TABLE r_dist_tz_src_05979;
DROP TABLE l_dist_tz_dyn_05979;
DROP TABLE r_dist_tz_dyn_05979;
DROP TABLE shard_0.l_local_05979;
DROP TABLE shard_1.l_local_05979;
DROP TABLE shard_0.r_local_05979;
DROP TABLE shard_1.r_local_05979;
DROP TABLE shard_0.l_local_hash_05979;
DROP TABLE shard_1.l_local_hash_05979;
DROP TABLE shard_0.r_local_hash_05979;
DROP TABLE shard_1.r_local_hash_05979;
DROP TABLE shard_0.l_local_tz_05979;
DROP TABLE shard_1.l_local_tz_05979;
DROP TABLE shard_0.r_local_tz_05979;
DROP TABLE shard_1.r_local_tz_05979;
DROP TABLE shard_0.l_local_tz_src_05979;
DROP TABLE shard_1.l_local_tz_src_05979;
DROP TABLE shard_0.r_local_tz_src_05979;
DROP TABLE shard_1.r_local_tz_src_05979;
DROP TABLE shard_0.l_local_tz_dyn_05979;
DROP TABLE shard_1.l_local_tz_dyn_05979;
DROP TABLE shard_0.r_local_tz_dyn_05979;
DROP TABLE shard_1.r_local_tz_dyn_05979;
