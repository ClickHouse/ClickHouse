-- Tags: distributed, no-parallel

-- Verify `optimize_global_in_by_sharding_key`:
-- - Avoids materializing a global temporary table (`max_rows_to_transfer` does not fire) when both
--   `Distributed` tables share the exact same single-replica-per-shard cluster and compatible
--   sharding keys for `GLOBAL IN` / `GLOBAL NOT IN` in `WHERE` (subquery, `DISTINCT`, direct
--   1-column table operand, `transform_null_in = 1`, compound boolean predicates).
-- - Preserves `GLOBAL` materialization (and still enforces `max_rows_to_transfer`) for unsupported
--   shapes: default setting off, `PREWHERE`, mismatched/non-sharding keys, subqueries with
--   `WHERE`/`LIMIT`/etc., multi-column tables, `prefer_global_in_and_join = 1`,
--   `additional_table_filters`, distinct cluster instances, multi-replica shards,
--   `skip_unavailable_shards`, strict staleness checks, `serialize_query_plan = 1`, and local
--   shards with `prefer_localhost_replica = 1`.

SET distributed_foreground_insert = 1;
SET prefer_localhost_replica = 0;
SET prefer_global_in_and_join = 0;
SET distributed_product_mode = 'deny';
SET serialize_query_plan = 0;

DROP TABLE IF EXISTS l_local_05995;
DROP TABLE IF EXISTS r_local_05995;
DROP TABLE IF EXISTS r_local_1col_05995;
DROP TABLE IF EXISTS l_dist_direct_05995;
DROP TABLE IF EXISTS r_dist_direct_05995;
DROP TABLE IF EXISTS r_dist_1col_05995;
DROP TABLE IF EXISTS l_dist_hash_05995;
DROP TABLE IF EXISTS r_dist_hash_05995;
DROP TABLE IF EXISTS r_dist_other_hash_05995;
DROP TABLE IF EXISTS l_local_str_05995;
DROP TABLE IF EXISTS r_local_str_05995;
DROP TABLE IF EXISTS l_dist_str_05995;
DROP TABLE IF EXISTS r_dist_str_05995;
DROP TABLE IF EXISTS r_dist_rand_05995;
DROP TABLE IF EXISTS r_dist_other_cluster_05995;
DROP TABLE IF EXISTS l_local_def_05995;
DROP TABLE IF EXISTS r_local_def_05995;
DROP TABLE IF EXISTS l_dist_def_05995;
DROP TABLE IF EXISTS r_dist_def_05995;
DROP TABLE IF EXISTS r_dist_secret_cluster_05995;
DROP TABLE IF EXISTS r_dist_ir_cluster_05995;
DROP TABLE IF EXISTS l_dist_multi_rep_05995;
DROP TABLE IF EXISTS r_dist_multi_rep_05995;
DROP TABLE IF EXISTS l_dist_skip_05995;
DROP TABLE IF EXISTS r_dist_skip_05995;
DROP TABLE IF EXISTS l_local_cast_05995;
DROP TABLE IF EXISTS r_local_cast_05995;
DROP TABLE IF EXISTS l_dist_cast_05995;
DROP TABLE IF EXISTS r_dist_cast_05995;
DROP TABLE IF EXISTS l_local_float_05995;
DROP TABLE IF EXISTS r_local_float_05995;
DROP TABLE IF EXISTS l_dist_float_05995;
DROP TABLE IF EXISTS r_dist_float_05995;
DROP TABLE IF EXISTS l_local_cast_loc_05995;
DROP TABLE IF EXISTS r_local_cast_loc_05995;
DROP TABLE IF EXISTS shard_1.l_local_cast_loc_05995;
DROP TABLE IF EXISTS shard_1.r_local_cast_loc_05995;
DROP TABLE IF EXISTS l_dist_cast_loc_05995;
DROP TABLE IF EXISTS r_dist_cast_loc_05995;
DROP TABLE IF EXISTS default.r_local_empty_db_05995;
DROP TABLE IF EXISTS r_local_empty_db_05995;
DROP TABLE IF EXISTS l_local_empty_db_05995;
DROP TABLE IF EXISTS l_dist_empty_db_05995;
DROP TABLE IF EXISTS r_dist_empty_db_05995;

CREATE TABLE l_local_05995 (k UInt64, lv UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE r_local_05995 (rk UInt64, rv UInt64) ENGINE = MergeTree ORDER BY rk;
CREATE TABLE r_local_1col_05995 (rk UInt64) ENGINE = MergeTree ORDER BY rk;

INSERT INTO l_local_05995 SELECT number, number * 10 FROM numbers(200);
INSERT INTO r_local_05995 SELECT number, number * 100 FROM numbers(150);
INSERT INTO r_local_1col_05995 SELECT number FROM numbers(150);

CREATE TABLE l_dist_direct_05995 AS l_local_05995
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_05995, k);
CREATE TABLE r_dist_direct_05995 AS r_local_05995
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_05995, rk);
CREATE TABLE r_dist_1col_05995 AS r_local_1col_05995
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_1col_05995, rk);

CREATE TABLE l_dist_hash_05995 AS l_local_05995
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_05995, cityHash64(k));
CREATE TABLE r_dist_hash_05995 AS r_local_05995
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_05995, cityHash64(rk));

CREATE TABLE r_dist_other_hash_05995 AS r_local_05995
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_05995, sipHash64(rk));

CREATE TABLE r_dist_rand_05995 AS r_local_05995
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_05995, rand());

CREATE TABLE r_dist_other_cluster_05995 AS r_local_05995
ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), r_local_05995, rk);

-- String key sharded by cityHash64
CREATE TABLE l_local_str_05995 (s String, lv UInt64) ENGINE = MergeTree ORDER BY s;
CREATE TABLE r_local_str_05995 (rs String, rv UInt64) ENGINE = MergeTree ORDER BY rs;
INSERT INTO l_local_str_05995 SELECT toString(number), number FROM numbers(100);
INSERT INTO r_local_str_05995 SELECT toString(number), number * 2 FROM numbers(80);

CREATE TABLE l_dist_str_05995 AS l_local_str_05995
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_str_05995, cityHash64(s));
CREATE TABLE r_dist_str_05995 AS r_local_str_05995
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_str_05995, cityHash64(rs));

-- Key column with DEFAULT expression must not be optimized.
CREATE TABLE l_local_def_05995 (k UInt64 DEFAULT 1, lv UInt64) ENGINE = MergeTree ORDER BY lv;
CREATE TABLE r_local_def_05995 (rk UInt64 DEFAULT 1, rv UInt64) ENGINE = MergeTree ORDER BY rv;
INSERT INTO l_local_def_05995 SELECT number, number FROM numbers(60);
INSERT INTO r_local_def_05995 SELECT number, number FROM numbers(60);
CREATE TABLE l_dist_def_05995 AS l_local_def_05995
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_def_05995, k);
CREATE TABLE r_dist_def_05995 AS r_local_def_05995
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_def_05995, rk);

-- Same shard addresses as `test_cluster_two_shards`, different Cluster instance (interserver secret).
CREATE TABLE r_dist_secret_cluster_05995 AS r_local_05995
ENGINE = Distributed('test_cluster_interserver_secret', currentDatabase(), r_local_05995, rk);

-- Same shard addresses as `test_cluster_two_shards`, different Cluster instance (no secret).
CREATE TABLE r_dist_ir_cluster_05995 AS r_local_05995
ENGINE = Distributed('test_cluster_two_shards_internal_replication', currentDatabase(), r_local_05995, rk);

-- Multi-replica shards must not be localized (replica freshness is checked only for left table).
CREATE TABLE l_dist_multi_rep_05995 AS l_local_05995
ENGINE = Distributed('test_cluster_two_shard_three_replicas_localhost', currentDatabase(), l_local_05995, k);
CREATE TABLE r_dist_multi_rep_05995 AS r_local_05995
ENGINE = Distributed('test_cluster_two_shard_three_replicas_localhost', currentDatabase(), r_local_05995, rk);

-- Effective `skip_unavailable_shards = 1` on either table must not be localized.
CREATE TABLE l_dist_skip_05995 AS l_local_05995
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_05995, k)
SETTINGS skip_unavailable_shards = 1;
CREATE TABLE r_dist_skip_05995 AS r_local_05995
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_05995, rk)
SETTINGS skip_unavailable_shards = 1;

-- Physical UInt16 -> declared UInt8 conversion on right key column:
-- `__castColumn` wraps 256, 257, 258 to 0, 1, 2, matching the original GLOBAL IN path.
CREATE TABLE l_local_cast_05995 (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE r_local_cast_05995 (rk UInt16) ENGINE = MergeTree ORDER BY rk;
INSERT INTO l_local_cast_05995 SELECT number FROM numbers(50);
INSERT INTO r_local_cast_05995 VALUES (256), (257), (258);
CREATE TABLE l_dist_cast_05995 (k UInt8)
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_cast_05995, k);
CREATE TABLE r_dist_cast_05995 (rk UInt8)
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_cast_05995, rk);

-- Context-independent conversion semantics: physical DateTime64(3) -> declared String under
-- `date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands = 1`.
-- Remote `castColumn` ignores session format settings (producing '2020-01-01 00:00:00.100'),
-- whereas session-dependent `_CAST` would cut trailing zeros ('2020-01-01 00:00:00.1').
CREATE TABLE l_local_float_05995 (s String) ENGINE = MergeTree ORDER BY s;
CREATE TABLE r_local_float_05995 (rs DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY rs;
INSERT INTO l_local_float_05995 VALUES ('2020-01-01 00:00:00.100'), ('2020-01-01 00:00:00.1');
INSERT INTO r_local_float_05995 VALUES ('2020-01-01 00:00:00.100');
CREATE TABLE l_dist_float_05995 (s String)
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_float_05995, cityHash64(s));
CREATE TABLE r_dist_float_05995 (rs String)
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_float_05995, cityHash64(rs));

-- Local shard with prefer_localhost_replica = 1: skip localization.
CREATE DATABASE IF NOT EXISTS shard_1;
CREATE TABLE l_local_cast_loc_05995 (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE r_local_cast_loc_05995 (rk UInt64) ENGINE = MergeTree ORDER BY rk;
CREATE TABLE shard_1.l_local_cast_loc_05995 (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_1.r_local_cast_loc_05995 (rk UInt64) ENGINE = MergeTree ORDER BY rk;
INSERT INTO l_local_cast_loc_05995 SELECT number FROM numbers(50);
INSERT INTO r_local_cast_loc_05995 SELECT number FROM numbers(50);
INSERT INTO shard_1.l_local_cast_loc_05995 SELECT number FROM numbers(50);
INSERT INTO shard_1.r_local_cast_loc_05995 SELECT number FROM numbers(50);
CREATE TABLE l_dist_cast_loc_05995 (k UInt64)
ENGINE = Distributed('test_cluster_two_shards_different_databases_with_local', '', 'l_local_cast_loc_05995', k);
CREATE TABLE r_dist_cast_loc_05995 (rk UInt64)
ENGINE = Distributed('test_cluster_two_shards_different_databases_with_local', '', 'r_local_cast_loc_05995', rk);

-- Empty remote database on a non-cross-replication cluster (`test_cluster_two_shards` shards default to `default`),
-- while session currentDatabase() has a same-named decoy table with different keys.
CREATE TABLE default.r_local_empty_db_05995 (rk UInt64) ENGINE = MergeTree ORDER BY rk;
CREATE TABLE r_local_empty_db_05995 (rk UInt64) ENGINE = MergeTree ORDER BY rk;
CREATE TABLE l_local_empty_db_05995 (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO l_local_empty_db_05995 SELECT number FROM numbers(30);
INSERT INTO default.r_local_empty_db_05995 VALUES (1), (2), (3);
INSERT INTO r_local_empty_db_05995 SELECT number FROM numbers(30);
CREATE TABLE l_dist_empty_db_05995 (k UInt64)
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_empty_db_05995, k);
CREATE TABLE r_dist_empty_db_05995 (rk UInt64)
ENGINE = Distributed('test_cluster_two_shards', '', r_local_empty_db_05995, rk);

SELECT 'default_disabled_enforces_transfer_limit';
SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT 'direct_sharding_key_localized';
-- 2 shards pointing at same local tables: 150 matching rows per shard = 300.
-- max_rows_to_transfer = 10 does NOT fire because no global temporary table is materialized.
SELECT count(), sum(lv)
FROM l_dist_direct_05995
WHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10;

-- GLOBAL NOT IN (50 non-matching rows per shard = 100)
SELECT count(), sum(lv)
FROM l_dist_direct_05995
WHERE k GLOBAL NOT IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10;

-- SELECT DISTINCT subquery
SELECT count(), sum(lv)
FROM l_dist_direct_05995
WHERE k GLOBAL IN (SELECT DISTINCT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10;

-- Direct 1-column Distributed table operand (`k GLOBAL IN r_dist_1col`)
SELECT count(), sum(lv)
FROM l_dist_direct_05995
WHERE k GLOBAL IN r_dist_1col_05995
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10;

-- WHERE + transform_null_in = 1 (`globalNullIn` and `globalNotNullIn`)
SELECT count(), sum(lv)
FROM l_dist_direct_05995
WHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, transform_null_in = 1, max_rows_to_transfer = 10;

SELECT count(), sum(lv)
FROM l_dist_direct_05995
WHERE k GLOBAL NOT IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, transform_null_in = 1, max_rows_to_transfer = 10;

-- Table aliases on both sides
SELECT count(), sum(l.lv)
FROM l_dist_direct_05995 AS l
WHERE l.k GLOBAL IN (SELECT r.rk FROM r_dist_direct_05995 AS r)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10;

-- Compound WHERE with AND
SELECT count(), sum(lv)
FROM l_dist_direct_05995
WHERE lv >= 100 AND k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10;

SELECT 'hash_sharding_key_localized';
SELECT count(), sum(lv)
FROM l_dist_hash_05995
WHERE k GLOBAL IN (SELECT rk FROM r_dist_hash_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10;

SELECT 'string_hash_sharding_key_localized';
SELECT count(), sum(lv)
FROM l_dist_str_05995
WHERE s GLOBAL IN (SELECT rs FROM r_dist_str_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10;

SELECT 'negative_guards_keep_global_materialization';
-- Different hash functions on left and right sharding keys
SELECT count() FROM l_dist_hash_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_other_hash_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Non-deterministic sharding key on right table
SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_rand_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Different cluster addresses
SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_other_cluster_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Non-sharding column on left side
SELECT count() FROM l_dist_direct_05995 WHERE lv GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Non-sharding column on right side
SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rv FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Right subquery with WHERE filter
SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995 WHERE rv >= 0)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Right subquery with LIMIT
SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995 LIMIT 100)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Right subquery with expression instead of plain column
SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rk + 0 FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Left expression instead of plain column
SELECT count() FROM l_dist_direct_05995 WHERE (k + 0) GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- DEFAULT expression on key column
SELECT count() FROM l_dist_def_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_def_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Disabled when prefer_global_in_and_join = 1
SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, prefer_global_in_and_join = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Disabled when additional_table_filters is non-empty
SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, additional_table_filters = {'l_dist_direct_05995': 'k >= 0'}, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Same addresses/slots but different Cluster instance (interserver secret differs)
SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_secret_cluster_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED, SUPPORT_IS_DISABLED }

-- Same addresses/slots without secret, still a distinct Cluster instance -> must NOT localize
SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_ir_cluster_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Multi-replica shards
SELECT count() FROM l_dist_multi_rep_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_multi_rep_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Effective skip_unavailable_shards = 1
SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_skip_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT count() FROM l_dist_skip_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_skip_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, skip_unavailable_shards = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Strict staleness check
SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, fallback_to_stale_replicas_for_distributed_queries = 0, max_replica_delay_for_distributed_queries = 10, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- serialize_query_plan = 1 must keep GLOBAL IN
SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, serialize_query_plan = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Local shard with prefer_localhost_replica = 1 must keep GLOBAL IN
SELECT count() FROM l_dist_cast_loc_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_cast_loc_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, prefer_localhost_replica = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- GLOBAL IN inside PREWHERE is NOT localized (initiator attaches DelayedCreatingSetsStep for PREWHERE sets).
SELECT count() FROM l_dist_direct_05995 PREWHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- GLOBAL IN inside SELECT expression (not WHERE) is NOT localized
SELECT countIf(k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)) FROM l_dist_direct_05995
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Same GLOBAL IN subquery in both PREWHERE and WHERE, or in both SELECT and WHERE:
-- PREWHERE / SELECT stay GLOBAL IN (materialized) while WHERE is localized, without interfering.
SELECT count()
FROM l_dist_direct_05995
PREWHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
WHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT countIf(k GLOBAL IN (SELECT rk FROM r_dist_direct_05995))
FROM l_dist_direct_05995
WHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT 'shared_subquery_prewhere_and_select_equivalence';
SELECT count()
FROM l_dist_direct_05995
PREWHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
WHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1;

SELECT countIf(k GLOBAL IN (SELECT rk FROM r_dist_direct_05995))
FROM l_dist_direct_05995
WHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1;

SELECT 'alias_reuse_across_clauses';
-- Direct-table and subquery GLOBAL IN aliases reused across WHERE and GROUP BY / ORDER BY /
-- DISTINCT / LIMIT BY (and WITH aliases): rewriting WHERE must not mutate shared nodes in other clauses.
SELECT k GLOBAL IN r_dist_1col_05995 AS x, count()
FROM l_dist_direct_05995
WHERE x
GROUP BY x
SETTINGS optimize_global_in_by_sharding_key = 0;

SELECT k GLOBAL IN r_dist_1col_05995 AS x, count()
FROM l_dist_direct_05995
WHERE x
GROUP BY x
SETTINGS optimize_global_in_by_sharding_key = 1;

SELECT k GLOBAL IN r_dist_1col_05995 AS x
FROM l_dist_direct_05995
WHERE x
ORDER BY x
LIMIT 3
SETTINGS optimize_global_in_by_sharding_key = 0;

SELECT k GLOBAL IN r_dist_1col_05995 AS x
FROM l_dist_direct_05995
WHERE x
ORDER BY x
LIMIT 3
SETTINGS optimize_global_in_by_sharding_key = 1;

SELECT DISTINCT k GLOBAL IN r_dist_1col_05995 AS x
FROM l_dist_direct_05995
WHERE x
ORDER BY x
SETTINGS optimize_global_in_by_sharding_key = 0;

SELECT DISTINCT k GLOBAL IN r_dist_1col_05995 AS x
FROM l_dist_direct_05995
WHERE x
ORDER BY x
SETTINGS optimize_global_in_by_sharding_key = 1;

SELECT k GLOBAL IN r_dist_1col_05995 AS x
FROM l_dist_direct_05995
WHERE x
LIMIT 1 BY x
SETTINGS optimize_global_in_by_sharding_key = 0;

SELECT k GLOBAL IN r_dist_1col_05995 AS x
FROM l_dist_direct_05995
WHERE x
LIMIT 1 BY x
SETTINGS optimize_global_in_by_sharding_key = 1;

WITH (k GLOBAL IN r_dist_1col_05995) AS x
SELECT x, count()
FROM l_dist_direct_05995
WHERE x
GROUP BY x
SETTINGS optimize_global_in_by_sharding_key = 0;

WITH (k GLOBAL IN r_dist_1col_05995) AS x
SELECT x, count()
FROM l_dist_direct_05995
WHERE x
GROUP BY x
SETTINGS optimize_global_in_by_sharding_key = 1;

WITH (NOT (k GLOBAL IN r_dist_1col_05995)) AS x
SELECT x, count()
FROM l_dist_direct_05995
WHERE x
GROUP BY x
SETTINGS optimize_global_in_by_sharding_key = 0;

WITH (NOT (k GLOBAL IN r_dist_1col_05995)) AS x
SELECT x, count()
FROM l_dist_direct_05995
WHERE x
GROUP BY x
SETTINGS optimize_global_in_by_sharding_key = 1;

SELECT 'row_policy_skips_localization';
-- Row policy on a Distributed table cannot be applied remotely and throws ILLEGAL_PREWHERE on the
-- original GLOBAL IN path; skipping localization ensures the policy is not silently bypassed.
DROP ROW POLICY IF EXISTS rp_05995 ON r_dist_direct_05995;
CREATE ROW POLICY rp_05995 ON r_dist_direct_05995 USING (rk < 100) TO ALL;
SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 0; -- { serverError ILLEGAL_PREWHERE }
SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1; -- { serverError ILLEGAL_PREWHERE }
DROP ROW POLICY rp_05995 ON r_dist_direct_05995;

DROP ROW POLICY IF EXISTS rp_l_05995 ON l_dist_direct_05995;
CREATE ROW POLICY rp_l_05995 ON l_dist_direct_05995 USING (k < 100) TO ALL;
SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 0; -- { serverError ILLEGAL_PREWHERE }
SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1; -- { serverError ILLEGAL_PREWHERE }
DROP ROW POLICY rp_l_05995 ON l_dist_direct_05995;

SELECT 'key_declared_type_conversion_preserved';
-- Physical rk is UInt16(256, 257, 258), declared UInt8 -> wraps to 0, 1, 2 (matching k = 0, 1, 2 on each shard = 6 rows).
-- Disable `enable_add_distinct_to_in_subqueries` here because `optimize_skip_unused_shards = 1` +
-- `enable_add_distinct_to_in_subqueries = 1` rejects lossy `UInt16 -> UInt8` DISTINCT at `Complete` stage.
SELECT count()
FROM l_dist_cast_05995
WHERE k GLOBAL IN (SELECT rk FROM r_dist_cast_05995)
SETTINGS optimize_global_in_by_sharding_key = 0, enable_add_distinct_to_in_subqueries = 0;

SELECT count()
FROM l_dist_cast_05995
WHERE k GLOBAL IN (SELECT rk FROM r_dist_cast_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, enable_add_distinct_to_in_subqueries = 0, max_rows_to_transfer = 1;

-- When `enable_add_distinct_to_in_subqueries = 1` + `optimize_skip_unused_shards = 1` + `optimize_distributed_group_by_sharding_key = 1`,
-- both optimize = 0 and optimize = 1 agree on throwing INCOMPATIBLE_COLUMNS for lossy UInt16 -> UInt8 DISTINCT.
SELECT count()
FROM l_dist_cast_05995
WHERE k GLOBAL IN (SELECT rk FROM r_dist_cast_05995)
SETTINGS optimize_global_in_by_sharding_key = 0, enable_add_distinct_to_in_subqueries = 1, optimize_skip_unused_shards = 1, optimize_distributed_group_by_sharding_key = 1; -- { serverError INCOMPATIBLE_COLUMNS }

SELECT count()
FROM l_dist_cast_05995
WHERE k GLOBAL IN (SELECT rk FROM r_dist_cast_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, enable_add_distinct_to_in_subqueries = 1, optimize_skip_unused_shards = 1, optimize_distributed_group_by_sharding_key = 1; -- { serverError INCOMPATIBLE_COLUMNS }

SELECT 'context_independent_cast_column_preserved';
-- Must match '2020-01-01 00:00:00.100' (not '.1') even when date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands = 1.
SELECT DISTINCT s
FROM l_dist_float_05995
WHERE s GLOBAL IN (SELECT rs FROM r_dist_float_05995)
SETTINGS optimize_global_in_by_sharding_key = 0, enable_add_distinct_to_in_subqueries = 0, optimize_distributed_group_by_sharding_key = 0, date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands = 1;

SELECT DISTINCT s
FROM l_dist_float_05995
WHERE s GLOBAL IN (SELECT rs FROM r_dist_float_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, enable_add_distinct_to_in_subqueries = 0, optimize_distributed_group_by_sharding_key = 0, date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands = 1, max_rows_to_transfer = 1;

SELECT 'empty_remote_db_resolves_on_shard';
-- Must read `default.r_local_empty_db_05995` (3 keys per shard = 6), NOT the decoy in currentDatabase() (30 keys per shard = 60).
SELECT count()
FROM l_dist_empty_db_05995
WHERE k GLOBAL IN (SELECT rk FROM r_dist_empty_db_05995)
SETTINGS optimize_global_in_by_sharding_key = 0;

SELECT count()
FROM l_dist_empty_db_05995
WHERE k GLOBAL IN (SELECT rk FROM r_dist_empty_db_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, max_rows_to_transfer = 1;

-- Verify no `_data_` temporary table appears in secondary shard queries when localized.
SELECT 'query_log_check';
SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 1, log_comment = '05995_localized_in';

SELECT count() FROM l_dist_direct_05995 WHERE k GLOBAL IN (SELECT rk FROM r_dist_direct_05995)
SETTINGS optimize_global_in_by_sharding_key = 0, log_comment = '05995_global_in';

SYSTEM FLUSH LOGS query_log;

SELECT
    countIf(query LIKE '%_data_%') = 0 AS localized_has_no_temp_table,
    countIf(query LIKE '%r_local_05995%') >= 2 AS localized_reads_local_table
FROM system.query_log
WHERE event_date >= yesterday()
  AND type = 'QueryFinish'
  AND is_initial_query = 0
  AND initial_query_id IN (
      SELECT query_id FROM system.query_log
      WHERE event_date >= yesterday()
        AND current_database = currentDatabase()
        AND type = 'QueryFinish'
        AND is_initial_query = 1
        AND log_comment = '05995_localized_in'
  );

SELECT
    countIf(query LIKE '%_data_%') >= 2 AS global_uses_temp_table
FROM system.query_log
WHERE event_date >= yesterday()
  AND type = 'QueryFinish'
  AND is_initial_query = 0
  AND initial_query_id IN (
      SELECT query_id FROM system.query_log
      WHERE event_date >= yesterday()
        AND current_database = currentDatabase()
        AND type = 'QueryFinish'
        AND is_initial_query = 1
        AND log_comment = '05995_global_in'
  );

DROP TABLE l_dist_direct_05995;
DROP TABLE r_dist_direct_05995;
DROP TABLE r_dist_1col_05995;
DROP TABLE l_dist_hash_05995;
DROP TABLE r_dist_hash_05995;
DROP TABLE r_dist_other_hash_05995;
DROP TABLE r_dist_rand_05995;
DROP TABLE r_dist_other_cluster_05995;
DROP TABLE l_local_05995;
DROP TABLE r_local_05995;
DROP TABLE r_local_1col_05995;
DROP TABLE l_dist_str_05995;
DROP TABLE r_dist_str_05995;
DROP TABLE l_local_str_05995;
DROP TABLE r_local_str_05995;
DROP TABLE l_dist_def_05995;
DROP TABLE r_dist_def_05995;
DROP TABLE l_local_def_05995;
DROP TABLE r_local_def_05995;
DROP TABLE r_dist_secret_cluster_05995;
DROP TABLE r_dist_ir_cluster_05995;
DROP TABLE l_dist_multi_rep_05995;
DROP TABLE r_dist_multi_rep_05995;
DROP TABLE l_dist_skip_05995;
DROP TABLE r_dist_skip_05995;
DROP TABLE l_dist_cast_05995;
DROP TABLE r_dist_cast_05995;
DROP TABLE l_local_cast_05995;
DROP TABLE r_local_cast_05995;
DROP TABLE l_dist_float_05995;
DROP TABLE r_dist_float_05995;
DROP TABLE l_local_float_05995;
DROP TABLE r_local_float_05995;
DROP TABLE l_dist_cast_loc_05995;
DROP TABLE r_dist_cast_loc_05995;
DROP TABLE l_local_cast_loc_05995;
DROP TABLE r_local_cast_loc_05995;
DROP TABLE shard_1.l_local_cast_loc_05995;
DROP TABLE shard_1.r_local_cast_loc_05995;
DROP TABLE l_dist_empty_db_05995;
DROP TABLE r_dist_empty_db_05995;
DROP TABLE l_local_empty_db_05995;
DROP TABLE r_local_empty_db_05995;
DROP TABLE default.r_local_empty_db_05995;
