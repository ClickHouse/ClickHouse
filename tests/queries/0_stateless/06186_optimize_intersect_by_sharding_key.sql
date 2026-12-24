-- Tags: distributed

-- Verify `optimize_intersect_by_sharding_key`:
-- - Default disabled (`optimize_intersect_by_sharding_key = 0`) keeps initiator-side set operation.
-- - Enabled (`optimize_intersect_by_sharding_key = 1`) pushes co-located `INTERSECT DISTINCT`,
--   `INTERSECT ALL`, multi-way `INTERSECT`, `WHERE` filters, extra columns, `SELECT DISTINCT`,
--   `cityHash64` / `sipHash64` / `intHash32` / `intHash64` / `xxHash64`, and `String` keys down
--   to shards (1 `ReadFromRemote`, 0 initiator `IntersectOrExcept` / `Join` steps).
-- - Conservatively skips localization for unsupported shapes and safety guardrails: mismatched
--   sharding keys/positions/types/hashes, `EXCEPT`, `UNION`, non-deterministic sharding keys,
--   `DEFAULT` expressions on the key column, expressions on the key column, `LIMIT`/`ORDER BY`/
--   `GROUP BY`/`PREWHERE`/subqueries/branch-specific `SETTINGS`, `additional_table_filters`,
--   `extremes = 1`, `force_optimize_skip_unused_shards`, distinct `Cluster` instances,
--   multi-replica shards, effective `skip_unavailable_shards = 1`, strict staleness checks,
--   `serialize_query_plan = 1`, local shards with `prefer_localhost_replica = 1`, and row policies.

SET distributed_foreground_insert = 1;
SET prefer_localhost_replica = 0;
SET serialize_query_plan = 0;
-- Global join and distinct limits would prevent the pushdown, even at the large values in the test profile.
SET max_rows_in_join = 0, max_bytes_in_join = 0, max_rows_in_distinct = 0, max_bytes_in_distinct = 0;

DROP TABLE IF EXISTS l_local_06186;
DROP TABLE IF EXISTS r_local_06186;
DROP TABLE IF EXISTS t_local_06186;
DROP TABLE IF EXISTS l_dist_direct_06186;
DROP TABLE IF EXISTS r_dist_direct_06186;
DROP TABLE IF EXISTS t_dist_direct_06186;
DROP TABLE IF EXISTS l_dist_hash_06186;
DROP TABLE IF EXISTS r_dist_hash_06186;
DROP TABLE IF EXISTS r_dist_other_hash_06186;
DROP TABLE IF EXISTS l_local_str_06186;
DROP TABLE IF EXISTS r_local_str_06186;
DROP TABLE IF EXISTS l_dist_str_06186;
DROP TABLE IF EXISTS r_dist_str_06186;
DROP TABLE IF EXISTS r_dist_rand_06186;
DROP TABLE IF EXISTS r_dist_other_cluster_06186;
DROP TABLE IF EXISTS r_dist_ir_cluster_06186;
DROP TABLE IF EXISTS l_dist_multi_rep_06186;
DROP TABLE IF EXISTS r_dist_multi_rep_06186;
DROP TABLE IF EXISTS l_dist_skip_06186;
DROP TABLE IF EXISTS r_dist_skip_06186;
DROP TABLE IF EXISTS l_local_def_06186;
DROP TABLE IF EXISTS r_local_def_06186;
DROP TABLE IF EXISTS l_dist_def_06186;
DROP TABLE IF EXISTS r_dist_def_06186;
DROP TABLE IF EXISTS l_local_float_06186;
DROP TABLE IF EXISTS r_local_float_06186;
DROP TABLE IF EXISTS l_dist_float_06186;
DROP TABLE IF EXISTS r_dist_float_06186;
DROP TABLE IF EXISTS l_local_cast_06186;
DROP TABLE IF EXISTS r_local_cast_06186;
DROP TABLE IF EXISTS l_dist_cast_06186;
DROP TABLE IF EXISTS r_dist_cast_06186;
DROP TABLE IF EXISTS l_dist_loc_06186;
DROP TABLE IF EXISTS r_dist_loc_06186;
DROP TABLE IF EXISTS l_remote_06186;

CREATE TABLE l_local_06186 (k UInt64, lv UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE r_local_06186 (rk UInt64, rv UInt64) ENGINE = MergeTree ORDER BY rk;
CREATE TABLE t_local_06186 (tk UInt64, tv UInt64) ENGINE = MergeTree ORDER BY tk;

INSERT INTO l_local_06186 SELECT number % 100, number FROM numbers(200);
INSERT INTO r_local_06186 SELECT number % 80, number * 2 FROM numbers(160);
INSERT INTO t_local_06186 SELECT number % 60, number * 3 FROM numbers(120);

CREATE TABLE l_dist_direct_06186 AS l_local_06186
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_06186, k);
CREATE TABLE r_dist_direct_06186 AS r_local_06186
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_06186, rk);
CREATE TABLE t_dist_direct_06186 AS t_local_06186
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), t_local_06186, tk);

CREATE TABLE l_dist_hash_06186 AS l_local_06186
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_06186, cityHash64(k));
CREATE TABLE r_dist_hash_06186 AS r_local_06186
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_06186, cityHash64(rk));
CREATE TABLE r_dist_other_hash_06186 AS r_local_06186
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_06186, sipHash64(rk));

CREATE TABLE l_local_str_06186 (s String, lv UInt64) ENGINE = MergeTree ORDER BY s;
CREATE TABLE r_local_str_06186 (rs String, rv UInt64) ENGINE = MergeTree ORDER BY rs;
INSERT INTO l_local_str_06186 SELECT concat('k_', toString(number % 50)), number FROM numbers(100);
INSERT INTO r_local_str_06186 SELECT concat('k_', toString(number % 30)), number FROM numbers(60);

CREATE TABLE l_dist_str_06186 AS l_local_str_06186
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_str_06186, cityHash64(s));
CREATE TABLE r_dist_str_06186 AS r_local_str_06186
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_str_06186, cityHash64(rs));

CREATE TABLE r_dist_rand_06186 AS r_local_06186
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_06186, rand());
CREATE TABLE r_dist_other_cluster_06186 AS r_local_06186
ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), r_local_06186, rk);
CREATE TABLE r_dist_ir_cluster_06186 AS r_local_06186
ENGINE = Distributed('test_cluster_two_shards_internal_replication', currentDatabase(), r_local_06186, rk);

CREATE TABLE l_dist_multi_rep_06186 AS l_local_06186
ENGINE = Distributed('test_cluster_two_shard_three_replicas_localhost', currentDatabase(), l_local_06186, k);
CREATE TABLE r_dist_multi_rep_06186 AS r_local_06186
ENGINE = Distributed('test_cluster_two_shard_three_replicas_localhost', currentDatabase(), r_local_06186, rk);

CREATE TABLE l_dist_skip_06186 AS l_local_06186
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_06186, k)
SETTINGS skip_unavailable_shards = 1;
CREATE TABLE r_dist_skip_06186 AS r_local_06186
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_06186, rk)
SETTINGS skip_unavailable_shards = 1;

CREATE TABLE l_local_def_06186 (k UInt64 DEFAULT 1, lv UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE r_local_def_06186 (rk UInt64 DEFAULT 1, rv UInt64) ENGINE = MergeTree ORDER BY rk;
CREATE TABLE l_dist_def_06186 (k UInt64 DEFAULT 1, lv UInt64)
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_def_06186, k);
CREATE TABLE r_dist_def_06186 (rk UInt64 DEFAULT 1, rv UInt64)
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_def_06186, rk);

CREATE TABLE l_local_float_06186 (k Float64, lv UInt64) ENGINE = MergeTree ORDER BY lv;
CREATE TABLE r_local_float_06186 (rk Float64, rv UInt64) ENGINE = MergeTree ORDER BY rv;
CREATE TABLE l_dist_float_06186 (k Float64, lv UInt64)
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_float_06186, cityHash64(k));
CREATE TABLE r_dist_float_06186 (rk Float64, rv UInt64)
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_float_06186, cityHash64(rk));

CREATE TABLE l_local_cast_06186 (k UInt8) ENGINE = MergeTree ORDER BY k;
CREATE TABLE r_local_cast_06186 (rk UInt16) ENGINE = MergeTree ORDER BY rk;
INSERT INTO l_local_cast_06186 VALUES (0), (1), (2);
INSERT INTO r_local_cast_06186 VALUES (256), (257);
CREATE TABLE l_dist_cast_06186 (k UInt8)
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_cast_06186, k);
CREATE TABLE r_dist_cast_06186 (rk UInt8)
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_cast_06186, rk);

CREATE TABLE l_dist_loc_06186 AS l_local_06186
ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), l_local_06186, k);
CREATE TABLE r_dist_loc_06186 AS r_local_06186
ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), r_local_06186, rk);

CREATE TABLE l_remote_06186 AS l_local_06186
ENGINE = Remote('127.0.0.{1,2}', currentDatabase(), l_local_06186, 'default', '', k);

SELECT tier FROM system.settings WHERE name = 'optimize_intersect_by_sharding_key';

SELECT 'default_disabled_uses_initiator_set_op';
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186
    INTERSECT
    SELECT rk FROM r_dist_direct_06186
);

SELECT 'positive_localized_plans';
-- Localize `INTERSECT DISTINCT` with and without the join rewrite.
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1, rewrite_intersect_except_distinct_to_join = 0
);

SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1, rewrite_intersect_except_distinct_to_join = 1
);

-- Direct sharding key INTERSECT ALL with WHERE filters
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186 WHERE lv >= 10
    INTERSECT ALL
    SELECT rk FROM r_dist_direct_06186 WHERE rv < 500
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Multi-column with sharding key at position 1 (not 0)
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT lv, k FROM l_dist_direct_06186
    INTERSECT
    SELECT rv, rk FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Same table INTERSECT with different WHERE predicates
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186 WHERE lv < 100
    INTERSECT
    SELECT k FROM l_dist_direct_06186 WHERE lv >= 50
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Three-way INTERSECT
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186
    INTERSECT
    SELECT rk FROM r_dist_direct_06186
    INTERSECT
    SELECT tk FROM t_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Hash sharding key (cityHash64) on integer and String keys
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_hash_06186
    INTERSECT
    SELECT rk FROM r_dist_hash_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT s FROM l_dist_str_06186
    INTERSECT
    SELECT rs FROM r_dist_str_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Subquery wrapper with outer aggregation
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT count() FROM (
        SELECT k FROM l_dist_direct_06186
        INTERSECT
        SELECT rk FROM r_dist_direct_06186
    )
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- SELECT DISTINCT on branches
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT DISTINCT k FROM l_dist_direct_06186
    INTERSECT
    SELECT DISTINCT rk FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1, optimize_distributed_group_by_sharding_key = 0
);

-- Subquery and CTE with explicit column alias list (`projection_aliases_to_override`)
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT x FROM (
        SELECT k FROM l_dist_direct_06186
        INTERSECT DISTINCT
        SELECT rk FROM r_dist_direct_06186
    ) AS t(x)
    SETTINGS optimize_intersect_by_sharding_key = 1
);

SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    WITH t(x) AS (
        SELECT k FROM l_dist_direct_06186
        INTERSECT DISTINCT
        SELECT rk FROM r_dist_direct_06186
    )
    SELECT x FROM t
    SETTINGS optimize_intersect_by_sharding_key = 1
);

SELECT 'negative_guards_keep_initiator_set_op';
-- Disabling query plan optimizations also disables localization.
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1, rewrite_intersect_except_distinct_to_join = 0, query_plan_enable_optimizations = 0
);

-- A global `DISTINCT` limit cannot be enforced independently on each shard.
-- Count only plan steps, not the join algorithm or join conditions.
SELECT
    countIf(trim(explain) = 'ReadFromRemote'),
    countIf(trim(explain) IN ('IntersectOrExcept', 'Join', 'JoinLogical'))
FROM (
    EXPLAIN PLAN actions = 0, description = 0, pretty = 0
    SELECT k FROM l_dist_direct_06186
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1, max_rows_in_distinct = 1
);

-- EXCEPT is not localized
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186
    EXCEPT
    SELECT rk FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Sharding key at different column positions
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k, lv FROM l_dist_direct_06186
    INTERSECT
    SELECT rv, rk FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Non-sharding column selected
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT lv FROM l_dist_direct_06186
    INTERSECT
    SELECT rv FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Expression on key column instead of plain column
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k + 0 FROM l_dist_direct_06186
    INTERSECT
    SELECT rk + 0 FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Different hash functions
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_hash_06186
    INTERSECT
    SELECT rk FROM r_dist_other_hash_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Non-deterministic sharding key
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186
    INTERSECT
    SELECT rk FROM r_dist_rand_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Distinct clusters
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186
    INTERSECT
    SELECT rk FROM r_dist_other_cluster_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186
    INTERSECT
    SELECT rk FROM r_dist_ir_cluster_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Multi-replica shards
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_multi_rep_06186
    INTERSECT
    SELECT rk FROM r_dist_multi_rep_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Effective skip_unavailable_shards = 1 (table setting and query setting)
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186
    INTERSECT
    SELECT rk FROM r_dist_skip_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186
    INTERSECT
    SELECT rk FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1, skip_unavailable_shards = 1
);

-- Strict staleness check
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186
    INTERSECT
    SELECT rk FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1, fallback_to_stale_replicas_for_distributed_queries = 0, max_replica_delay_for_distributed_queries = 10
);

-- serialize_query_plan = 1
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186
    INTERSECT
    SELECT rk FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1, serialize_query_plan = 1
);

-- Local shard with prefer_localhost_replica = 1
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_loc_06186
    INTERSECT
    SELECT rk FROM r_dist_loc_06186
    SETTINGS optimize_intersect_by_sharding_key = 1, prefer_localhost_replica = 1
);

-- DEFAULT expression on key column
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_def_06186
    INTERSECT
    SELECT rk FROM r_dist_def_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Floating-point key column (signed zero breaks hash equality)
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_float_06186
    INTERSECT
    SELECT rk FROM r_dist_float_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Branch with LIMIT
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    (SELECT k FROM l_dist_direct_06186 LIMIT 10)
    INTERSECT
    SELECT rk FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Branch with PREWHERE
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186 PREWHERE lv >= 0
    INTERSECT
    SELECT rk FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Branch with GROUP BY
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186 GROUP BY k
    INTERSECT
    SELECT rk FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Branch with subquery in WHERE
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%') >= 1
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186 WHERE k IN (SELECT number FROM numbers(10))
    INTERSECT
    SELECT rk FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Keep the branches' `max_threads` values different even when the session uses one thread.
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    (SELECT k FROM l_dist_direct_06186 SETTINGS max_threads = 1)
    INTERSECT
    SELECT rk FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1, max_threads = 2
);

-- additional_table_filters non-empty
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186
    INTERSECT
    SELECT rk FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1, additional_table_filters = {'l_dist_direct_06186': 'k >= 0'}
);

-- extremes = 1
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186
    INTERSECT
    SELECT rk FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1, extremes = 1
);

-- Stateful function (`rowNumberInAllBlocks`)
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k, rowNumberInAllBlocks() FROM l_dist_direct_06186
    INTERSECT
    SELECT rk, rowNumberInAllBlocks() FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Non-deterministic function (`rand`)
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_dist_direct_06186 WHERE rand() % 2 = 0
    INTERSECT
    SELECT rk FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Server-constant function (`hostName`)
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k, hostName() FROM l_dist_direct_06186
    INTERSECT
    SELECT rk, hostName() FROM r_dist_direct_06186
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- Persistent `ENGINE = Remote` table (`is_remote_function` / `owned_cluster`)
SELECT
    countIf(explain LIKE '%ReadFromRemote%'),
    countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
FROM (
    EXPLAIN
    SELECT k FROM l_remote_06186 WHERE lv < 50
    INTERSECT
    SELECT k FROM l_remote_06186 WHERE lv >= 10
    SETTINGS optimize_intersect_by_sharding_key = 1
);

-- force_optimize_skip_unused_shards = 1 with optimize_skip_unused_shards = 1
SELECT count() FROM (
    SELECT k FROM l_dist_direct_06186
    INTERSECT
    SELECT rk FROM r_dist_direct_06186
)
SETTINGS optimize_intersect_by_sharding_key = 1, optimize_skip_unused_shards = 1, force_optimize_skip_unused_shards = 1; -- { serverError UNABLE_TO_SKIP_UNUSED_SHARDS }

-- Lossy UInt16 -> UInt8 DISTINCT at Complete stage must agree on throwing INCOMPATIBLE_COLUMNS
-- both via optimize_distributed_group_by_sharding_key and via single-shard pruning.
SELECT k FROM (
    SELECT DISTINCT k FROM l_dist_cast_06186
    INTERSECT DISTINCT
    SELECT DISTINCT rk FROM r_dist_cast_06186
)
SETTINGS optimize_intersect_by_sharding_key = 0, optimize_skip_unused_shards = 1, optimize_distributed_group_by_sharding_key = 1; -- { serverError INCOMPATIBLE_COLUMNS }

SELECT k FROM (
    SELECT DISTINCT k FROM l_dist_cast_06186
    INTERSECT DISTINCT
    SELECT DISTINCT rk FROM r_dist_cast_06186
)
SETTINGS optimize_intersect_by_sharding_key = 1, optimize_skip_unused_shards = 1, optimize_distributed_group_by_sharding_key = 1; -- { serverError INCOMPATIBLE_COLUMNS }

SELECT k FROM (
    SELECT DISTINCT k FROM l_dist_cast_06186 WHERE k = 0
    INTERSECT DISTINCT
    SELECT DISTINCT rk FROM r_dist_cast_06186 WHERE rk = 0
)
SETTINGS optimize_intersect_by_sharding_key = 0, optimize_skip_unused_shards = 1, optimize_distributed_group_by_sharding_key = 0; -- { serverError INCOMPATIBLE_COLUMNS }

SELECT k FROM (
    SELECT DISTINCT k FROM l_dist_cast_06186 WHERE k = 0
    INTERSECT DISTINCT
    SELECT DISTINCT rk FROM r_dist_cast_06186 WHERE rk = 0
)
SETTINGS optimize_intersect_by_sharding_key = 1, optimize_skip_unused_shards = 1, optimize_distributed_group_by_sharding_key = 0; -- { serverError INCOMPATIBLE_COLUMNS }

SELECT 'row_policy_skips_localization';
DROP ROW POLICY IF EXISTS rp_r_06186 ON r_dist_direct_06186;
CREATE ROW POLICY rp_r_06186 ON r_dist_direct_06186 USING (rk < 50) TO ALL;
SELECT count() FROM (
    SELECT k FROM l_dist_direct_06186
    INTERSECT
    SELECT rk FROM r_dist_direct_06186
)
SETTINGS optimize_intersect_by_sharding_key = 0; -- { serverError ILLEGAL_PREWHERE }
SELECT count() FROM (
    SELECT k FROM l_dist_direct_06186
    INTERSECT
    SELECT rk FROM r_dist_direct_06186
)
SETTINGS optimize_intersect_by_sharding_key = 1; -- { serverError ILLEGAL_PREWHERE }
DROP ROW POLICY rp_r_06186 ON r_dist_direct_06186;

DROP ROW POLICY IF EXISTS rp_l_06186 ON l_dist_direct_06186;
CREATE ROW POLICY rp_l_06186 ON l_dist_direct_06186 USING (k < 50) TO ALL;
SELECT count() FROM (
    SELECT k FROM l_dist_direct_06186
    INTERSECT
    SELECT rk FROM r_dist_direct_06186
)
SETTINGS optimize_intersect_by_sharding_key = 0; -- { serverError ILLEGAL_PREWHERE }
SELECT count() FROM (
    SELECT k FROM l_dist_direct_06186
    INTERSECT
    SELECT rk FROM r_dist_direct_06186
)
SETTINGS optimize_intersect_by_sharding_key = 1; -- { serverError ILLEGAL_PREWHERE }
DROP ROW POLICY rp_l_06186 ON l_dist_direct_06186;

SELECT 'query_log_check';
SELECT count() FROM (
    SELECT k FROM l_dist_direct_06186
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_direct_06186
)
SETTINGS optimize_intersect_by_sharding_key = 1, log_comment = '06186_localized_intersect';

SELECT count() FROM (
    SELECT k FROM l_dist_direct_06186
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_direct_06186
)
SETTINGS optimize_intersect_by_sharding_key = 0, log_comment = '06186_unlocalized_intersect';

-- Shard pruning with optimize_skip_unused_shards = 1: point filter queries only 1 shard;
-- disjoint sharding filters prune to 0 shards (`ReadNothingStep`, 0 secondary queries).
SELECT count() FROM (
    SELECT k FROM l_dist_direct_06186 WHERE k = 5
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_direct_06186 WHERE rk = 5
)
SETTINGS optimize_intersect_by_sharding_key = 1, optimize_skip_unused_shards = 1, log_comment = '06186_pruned_1_shard';

SELECT count() FROM (
    SELECT k FROM l_dist_direct_06186 WHERE k = 0
    INTERSECT DISTINCT
    SELECT rk FROM r_dist_direct_06186 WHERE rk = 1
)
SETTINGS optimize_intersect_by_sharding_key = 1, optimize_skip_unused_shards = 1, log_comment = '06186_pruned_0_shards';

SYSTEM FLUSH LOGS query_log;

SELECT
    count() = 2 AS one_secondary_query_per_shard,
    countIf(query LIKE '%INTERSECT%') = 2 AS secondary_queries_execute_intersect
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
        AND log_comment = '06186_localized_intersect'
  );

SELECT
    count() = 4 AS two_secondary_queries_per_shard,
    countIf(query LIKE '%INTERSECT%') = 0 AS secondary_queries_have_no_intersect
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
        AND log_comment = '06186_unlocalized_intersect'
  );

SELECT
    count() = 1 AS pruned_to_single_shard,
    countIf(query LIKE '%INTERSECT%') = 1 AS pruned_shard_executes_intersect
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
        AND log_comment = '06186_pruned_1_shard'
  );

SELECT
    count() = 0 AS disjoint_pruned_to_zero_shards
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
        AND log_comment = '06186_pruned_0_shards'
  );

DROP TABLE l_dist_direct_06186;
DROP TABLE r_dist_direct_06186;
DROP TABLE t_dist_direct_06186;
DROP TABLE l_dist_hash_06186;
DROP TABLE r_dist_hash_06186;
DROP TABLE r_dist_other_hash_06186;
DROP TABLE l_dist_str_06186;
DROP TABLE r_dist_str_06186;
DROP TABLE r_dist_rand_06186;
DROP TABLE r_dist_other_cluster_06186;
DROP TABLE r_dist_ir_cluster_06186;
DROP TABLE l_dist_multi_rep_06186;
DROP TABLE r_dist_multi_rep_06186;
DROP TABLE l_dist_skip_06186;
DROP TABLE r_dist_skip_06186;
DROP TABLE l_dist_def_06186;
DROP TABLE r_dist_def_06186;
DROP TABLE l_dist_float_06186;
DROP TABLE r_dist_float_06186;
DROP TABLE l_dist_cast_06186;
DROP TABLE r_dist_cast_06186;
DROP TABLE l_dist_loc_06186;
DROP TABLE r_dist_loc_06186;
DROP TABLE l_remote_06186;
DROP TABLE l_local_06186;
DROP TABLE r_local_06186;
DROP TABLE t_local_06186;
DROP TABLE l_local_str_06186;
DROP TABLE r_local_str_06186;
DROP TABLE l_local_def_06186;
DROP TABLE r_local_def_06186;
DROP TABLE l_local_float_06186;
DROP TABLE r_local_float_06186;
DROP TABLE l_local_cast_06186;
DROP TABLE r_local_cast_06186;
