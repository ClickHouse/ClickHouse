-- Tags: distributed

-- Verify `optimize_global_join_by_sharding_key`:
-- - Avoids materializing a global temporary table (`max_rows_to_transfer` does not fire) when both
--   `Distributed` tables share the cluster and compatible sharding keys on a `GLOBAL INNER ALL JOIN`.
-- - Preserves `GLOBAL` materialization (and still enforces `max_rows_to_transfer`) for unsupported
--   shapes: default setting off, mismatched/non-sharding keys, non-inner/non-all joins, subqueries,
--   `prefer_global_in_and_join = 1`, `additional_table_filters`, and `USING` / composite expressions.

SET distributed_foreground_insert = 1;
SET prefer_localhost_replica = 0;
SET prefer_global_in_and_join = 0;
SET distributed_product_mode = 'deny';

DROP TABLE IF EXISTS l_local_05978;
DROP TABLE IF EXISTS r_local_05978;
DROP TABLE IF EXISTS l_dist_direct_05978;
DROP TABLE IF EXISTS r_dist_direct_05978;
DROP TABLE IF EXISTS l_dist_hash_05978;
DROP TABLE IF EXISTS r_dist_hash_05978;
DROP TABLE IF EXISTS r_dist_other_hash_05978;
DROP TABLE IF EXISTS r_dist_str_05978;
DROP TABLE IF EXISTS l_dist_str_05978;
DROP TABLE IF EXISTS l_local_str_05978;
DROP TABLE IF EXISTS r_local_str_05978;
DROP TABLE IF EXISTS r_dist_rand_05978;
DROP TABLE IF EXISTS r_dist_other_cluster_05978;
DROP TABLE IF EXISTS l_local_def_05978;
DROP TABLE IF EXISTS r_local_def_05978;
DROP TABLE IF EXISTS l_dist_def_05978;
DROP TABLE IF EXISTS r_dist_def_05978;

CREATE TABLE l_local_05978 (k UInt64, lv UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE r_local_05978 (rk UInt64, rv UInt64) ENGINE = MergeTree ORDER BY rk;

INSERT INTO l_local_05978 SELECT number, number * 10 FROM numbers(200);
INSERT INTO r_local_05978 SELECT number, number * 100 FROM numbers(150);

CREATE TABLE l_dist_direct_05978 AS l_local_05978
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_05978, k);
CREATE TABLE r_dist_direct_05978 AS r_local_05978
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_05978, rk);

CREATE TABLE l_dist_hash_05978 AS l_local_05978
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_05978, cityHash64(k));
CREATE TABLE r_dist_hash_05978 AS r_local_05978
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_05978, cityHash64(rk));

CREATE TABLE r_dist_other_hash_05978 AS r_local_05978
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_05978, sipHash64(rk));

CREATE TABLE r_dist_rand_05978 AS r_local_05978
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_05978, rand());

CREATE TABLE r_dist_other_cluster_05978 AS r_local_05978
ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), r_local_05978, rk);

-- String key sharded by cityHash64
CREATE TABLE l_local_str_05978 (s String, lv UInt64) ENGINE = MergeTree ORDER BY s;
CREATE TABLE r_local_str_05978 (rs String, rv UInt64) ENGINE = MergeTree ORDER BY rs;
INSERT INTO l_local_str_05978 SELECT toString(number), number FROM numbers(100);
INSERT INTO r_local_str_05978 SELECT toString(number), number * 2 FROM numbers(80);

CREATE TABLE l_dist_str_05978 AS l_local_str_05978
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_str_05978, cityHash64(s));
CREATE TABLE r_dist_str_05978 AS r_local_str_05978
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_str_05978, cityHash64(rs));

-- Key column with DEFAULT expression must not be optimized.
CREATE TABLE l_local_def_05978 (k UInt64 DEFAULT 1, lv UInt64) ENGINE = MergeTree ORDER BY lv;
CREATE TABLE r_local_def_05978 (rk UInt64 DEFAULT 1, rv UInt64) ENGINE = MergeTree ORDER BY rv;
INSERT INTO l_local_def_05978 SELECT number, number FROM numbers(60);
INSERT INTO r_local_def_05978 SELECT number, number FROM numbers(60);
CREATE TABLE l_dist_def_05978 AS l_local_def_05978
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_def_05978, k);
CREATE TABLE r_dist_def_05978 AS r_local_def_05978
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_def_05978, rk);

SELECT 'default_disabled_enforces_transfer_limit';
SELECT count() FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_direct_05978 AS r ON l.k = r.rk
SETTINGS max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT 'direct_sharding_key_localized';
-- With 2 shards pointing at the same local table, local join produces 150 rows per shard = 300.
-- Crucially, max_rows_to_transfer = 10 does NOT fire because no global temporary table is materialized.
SELECT count(), sum(l.lv + r.rv)
FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_direct_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10;

-- Swapped equality operands (`r.rk = l.k`) must also be localized.
SELECT count(), sum(l.lv + r.rv)
FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_direct_05978 AS r ON r.rk = l.k
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10;

SELECT 'hash_sharding_key_localized';
SELECT count(), sum(l.lv + r.rv)
FROM l_dist_hash_05978 AS l GLOBAL INNER ALL JOIN r_dist_hash_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10;

SELECT 'string_hash_sharding_key_localized';
SELECT count(), sum(l.lv + r.rv)
FROM l_dist_str_05978 AS l GLOBAL INNER ALL JOIN r_dist_str_05978 AS r ON l.s = r.rs
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10;

SELECT 'negative_guards_keep_global_materialization';
-- Different hash functions on left and right sharding keys
SELECT count() FROM l_dist_hash_05978 AS l GLOBAL INNER ALL JOIN r_dist_other_hash_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Non-deterministic sharding key on right table
SELECT count() FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_rand_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Different cluster addresses
SELECT count() FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_other_cluster_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Non-sharding column in ON condition
SELECT count() FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_direct_05978 AS r ON l.lv = r.rv
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Non-INNER join (LEFT)
SELECT count() FROM l_dist_direct_05978 AS l GLOBAL LEFT ALL JOIN r_dist_direct_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Non-ALL strictness (ANY)
SELECT count() FROM l_dist_direct_05978 AS l GLOBAL INNER ANY JOIN r_dist_direct_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Subquery on the right side
SELECT count() FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN (SELECT rk, rv FROM r_dist_direct_05978) AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Compound ON predicate
SELECT count() FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_direct_05978 AS r ON l.k = r.rk AND l.lv > 0
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- DEFAULT expression on key column
SELECT count() FROM l_dist_def_05978 AS l GLOBAL INNER ALL JOIN r_dist_def_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Disabled when prefer_global_in_and_join = 1
SELECT count() FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_direct_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, prefer_global_in_and_join = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Disabled when additional_table_filters is non-empty
SELECT count() FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_direct_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, additional_table_filters = {'l_dist_direct_05978': 'k >= 0'}, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Verify no `_data_` temporary table appears in secondary shard queries when localized.
SELECT 'query_log_check';
SELECT count() FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_direct_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, log_comment = '05978_localized_join';

SELECT count() FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_direct_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 0, log_comment = '05978_global_join';

SYSTEM FLUSH LOGS query_log;

SELECT
    countIf(query LIKE '%_data_%') = 0 AS localized_has_no_temp_table,
    countIf(query LIKE '%r_local_05978%') >= 2 AS localized_reads_local_table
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
        AND log_comment = '05978_localized_join'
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
        AND log_comment = '05978_global_join'
  );

DROP TABLE l_dist_direct_05978;
DROP TABLE r_dist_direct_05978;
DROP TABLE l_dist_hash_05978;
DROP TABLE r_dist_hash_05978;
DROP TABLE r_dist_other_hash_05978;
DROP TABLE r_dist_rand_05978;
DROP TABLE r_dist_other_cluster_05978;
DROP TABLE l_local_05978;
DROP TABLE r_local_05978;
DROP TABLE l_dist_str_05978;
DROP TABLE r_dist_str_05978;
DROP TABLE l_local_str_05978;
DROP TABLE r_local_str_05978;
DROP TABLE l_dist_def_05978;
DROP TABLE r_dist_def_05978;
DROP TABLE l_local_def_05978;
DROP TABLE r_local_def_05978;
