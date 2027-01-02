-- Tags: distributed, no-parallel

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
SET serialize_query_plan = 0;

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
DROP TABLE IF EXISTS r_local_nonkey_def_05978;
DROP TABLE IF EXISTS r_dist_nonkey_def_05978;
DROP TABLE IF EXISTS r_dist_secret_cluster_05978;
DROP TABLE IF EXISTS r_dist_ir_cluster_05978;
DROP TABLE IF EXISTS l_dist_multi_rep_05978;
DROP TABLE IF EXISTS r_dist_multi_rep_05978;
DROP TABLE IF EXISTS r_dist_skip_05978;
DROP TABLE IF EXISTS l_dist_skip_05978;
DROP TABLE IF EXISTS l_local_cast_05978;
DROP TABLE IF EXISTS r_local_cast_05978;
DROP TABLE IF EXISTS l_dist_cast_05978;
DROP TABLE IF EXISTS r_dist_cast_05978;
DROP TABLE IF EXISTS l_local_ipv4_05978;
DROP TABLE IF EXISTS r_local_ipv4_05978;
DROP TABLE IF EXISTS l_dist_ipv4_05978;
DROP TABLE IF EXISTS r_dist_ipv4_05978;
DROP TABLE IF EXISTS l_local_ipv4_loc_05978;
DROP TABLE IF EXISTS r_local_ipv4_loc_05978;
DROP TABLE IF EXISTS shard_1.l_local_ipv4_loc_05978;
DROP TABLE IF EXISTS shard_1.r_local_ipv4_loc_05978;
DROP TABLE IF EXISTS l_dist_ipv4_loc_05978;
DROP TABLE IF EXISTS r_dist_ipv4_loc_05978;
DROP TABLE IF EXISTS default.r_local_empty_db_05978;
DROP TABLE IF EXISTS r_local_empty_db_05978;
DROP TABLE IF EXISTS l_local_empty_db_05978;
DROP TABLE IF EXISTS l_dist_empty_db_05978;
DROP TABLE IF EXISTS r_dist_empty_db_05978;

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

-- Right table with non-key DEFAULT / MATERIALIZED column whose expression differs from the remote table
-- (or is absent on the remote table) must not be localized when that column is projected.
CREATE TABLE r_local_nonkey_def_05978 (rk UInt64, rv UInt64 DEFAULT rk + 200) ENGINE = MergeTree ORDER BY rk;
INSERT INTO r_local_nonkey_def_05978 (rk) SELECT number FROM numbers(60);
CREATE TABLE r_dist_nonkey_def_05978 (rk UInt64, rv UInt64 DEFAULT rk + 100)
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_nonkey_def_05978, rk);

-- Same shard addresses as `test_cluster_two_shards`, but different Cluster instance (with interserver secret).
-- Note: on non-SSL builds (e.g. Fast test), falling back to global materialization on this cluster
-- fails with SUPPORT_IS_DISABLED when executing the right table's Remote query; either error proves it was NOT localized.
CREATE TABLE r_dist_secret_cluster_05978 AS r_local_05978
ENGINE = Distributed('test_cluster_interserver_secret', currentDatabase(), r_local_05978, rk);

-- Same shard addresses as `test_cluster_two_shards`, different Cluster instance (no secret, works on non-SSL builds too).
CREATE TABLE r_dist_ir_cluster_05978 AS r_local_05978
ENGINE = Distributed('test_cluster_two_shards_internal_replication', currentDatabase(), r_local_05978, rk);

-- Multi-replica shards must not be localized (replica freshness is checked only for left table).
CREATE TABLE l_dist_multi_rep_05978 AS l_local_05978
ENGINE = Distributed('test_cluster_two_shard_three_replicas_localhost', currentDatabase(), l_local_05978, k);
CREATE TABLE r_dist_multi_rep_05978 AS r_local_05978
ENGINE = Distributed('test_cluster_two_shard_three_replicas_localhost', currentDatabase(), r_local_05978, rk);

-- Effective `skip_unavailable_shards = 1` on either table (even when both tables enable it) must not be localized.
CREATE TABLE l_dist_skip_05978 AS l_local_05978
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_05978, k)
SETTINGS skip_unavailable_shards = 1;
CREATE TABLE r_dist_skip_05978 AS r_local_05978
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_05978, rk)
SETTINGS skip_unavailable_shards = 1;

-- Non-join-key declared type conversion (physical UInt16 vs declared UInt8) must be preserved.
CREATE TABLE l_local_cast_05978 (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE r_local_cast_05978 (rk UInt64, v UInt16) ENGINE = MergeTree ORDER BY rk;
INSERT INTO l_local_cast_05978 SELECT number FROM numbers(50);
INSERT INTO r_local_cast_05978 SELECT number, 250 FROM numbers(50);
CREATE TABLE l_dist_cast_05978 (k UInt64)
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_cast_05978, k);
CREATE TABLE r_dist_cast_05978 (rk UInt64, v UInt8)
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_cast_05978, rk);

-- Context-independent conversion semantics: physical String -> declared IPv4 on invalid value must still
-- throw CANNOT_PARSE_IPV4 even when `cast_ipv4_ipv6_default_on_conversion_error = 1`, matching `castColumn`.
CREATE TABLE l_local_ipv4_05978 (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE r_local_ipv4_05978 (rk UInt64, ip String) ENGINE = MergeTree ORDER BY rk;
INSERT INTO l_local_ipv4_05978 VALUES (1);
INSERT INTO r_local_ipv4_05978 VALUES (1, 'not_an_ip');
CREATE TABLE l_dist_ipv4_05978 (k UInt64)
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_ipv4_05978, k);
CREATE TABLE r_dist_ipv4_05978 (rk UInt64, ip IPv4)
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_ipv4_05978, rk);

-- Local shard + prefer_localhost_replica = 1: original GLOBAL JOIN converts local shard via createLocalPlan
-- (using query context, so cast_ipv4_ipv6_default_on_conversion_error = 1 yields 0.0.0.0); localization must
-- skip this case so optimize=0 and optimize=1 agree.
CREATE DATABASE IF NOT EXISTS shard_1;
CREATE TABLE l_local_ipv4_loc_05978 (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE r_local_ipv4_loc_05978 (rk UInt64, ip String) ENGINE = MergeTree ORDER BY rk;
CREATE TABLE shard_1.l_local_ipv4_loc_05978 (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE shard_1.r_local_ipv4_loc_05978 (rk UInt64, ip String) ENGINE = MergeTree ORDER BY rk;
INSERT INTO l_local_ipv4_loc_05978 VALUES (0);
INSERT INTO r_local_ipv4_loc_05978 VALUES (0, 'not_an_ip');
INSERT INTO shard_1.l_local_ipv4_loc_05978 VALUES (1);
INSERT INTO shard_1.r_local_ipv4_loc_05978 VALUES (1, '1.2.3.4');
CREATE TABLE l_dist_ipv4_loc_05978 (k UInt64)
ENGINE = Distributed('test_cluster_two_shards_different_databases_with_local', '', 'l_local_ipv4_loc_05978', k);
CREATE TABLE r_dist_ipv4_loc_05978 (rk UInt64, ip IPv4)
ENGINE = Distributed('test_cluster_two_shards_different_databases_with_local', '', 'r_local_ipv4_loc_05978', rk);

-- Empty remote database on a non-cross-replication cluster (`test_cluster_two_shards` shards default to `default`),
-- while session currentDatabase() has a same-named decoy table with different rows.
CREATE TABLE default.r_local_empty_db_05978 (rk UInt64, rv UInt64) ENGINE = MergeTree ORDER BY rk;
CREATE TABLE r_local_empty_db_05978 (rk UInt64, rv UInt64) ENGINE = MergeTree ORDER BY rk;
CREATE TABLE l_local_empty_db_05978 (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO l_local_empty_db_05978 SELECT number FROM numbers(30);
INSERT INTO default.r_local_empty_db_05978 SELECT number, 7 FROM numbers(30);
INSERT INTO r_local_empty_db_05978 SELECT number, 999 FROM numbers(30);
CREATE TABLE l_dist_empty_db_05978 (k UInt64)
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_empty_db_05978, k);
CREATE TABLE r_dist_empty_db_05978 (rk UInt64, rv UInt64)
ENGINE = Distributed('test_cluster_two_shards', '', r_local_empty_db_05978, rk);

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

-- Projected non-key DEFAULT expression column on right table
SELECT sum(r.rv) FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_nonkey_def_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Disabled when prefer_global_in_and_join = 1
SELECT count() FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_direct_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, prefer_global_in_and_join = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Disabled when additional_table_filters is non-empty
SELECT count() FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_direct_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, additional_table_filters = {'l_dist_direct_05978': 'k >= 0'}, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Same addresses/slots but different Cluster instance (interserver secret differs; SUPPORT_IS_DISABLED on non-SSL builds)
SELECT count() FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_secret_cluster_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED, SUPPORT_IS_DISABLED }

-- Same addresses/slots without secret, still a distinct Cluster instance -> must NOT localize
SELECT count() FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_ir_cluster_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Multi-replica shards
SELECT count() FROM l_dist_multi_rep_05978 AS l GLOBAL INNER ALL JOIN r_dist_multi_rep_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Effective skip_unavailable_shards = 1 (mismatched, both enabled on engine, or enabled in query settings)
SELECT count() FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_skip_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT count() FROM l_dist_skip_05978 AS l GLOBAL INNER ALL JOIN r_dist_skip_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT count() FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_direct_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, skip_unavailable_shards = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Strict staleness check (fallback_to_stale_replicas_for_distributed_queries = 0 with max_replica_delay > 0)
SELECT count() FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_direct_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, fallback_to_stale_replicas_for_distributed_queries = 0, max_replica_delay_for_distributed_queries = 10, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- Context-independent conversion semantics for IPv4 with cast_ipv4_ipv6_default_on_conversion_error = 1
SELECT r.ip FROM l_dist_ipv4_05978 AS l GLOBAL INNER ALL JOIN r_dist_ipv4_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 0, cast_ipv4_ipv6_default_on_conversion_error = 1; -- { serverError CANNOT_PARSE_IPV4 }

SELECT r.ip FROM l_dist_ipv4_05978 AS l GLOBAL INNER ALL JOIN r_dist_ipv4_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, cast_ipv4_ipv6_default_on_conversion_error = 1; -- { serverError CANNOT_PARSE_IPV4 }

-- serialize_query_plan = 1 also routes remote shards through createLocalPlan (query-context cast);
-- localization must skip it so optimize=0 and optimize=1 agree.
SELECT count() FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_direct_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, serialize_query_plan = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT 'serialize_query_plan_preserves_context_cast';
SELECT r.ip FROM l_dist_ipv4_05978 AS l GLOBAL INNER ALL JOIN r_dist_ipv4_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 0, serialize_query_plan = 1, cast_ipv4_ipv6_default_on_conversion_error = 1;

SELECT r.ip FROM l_dist_ipv4_05978 AS l GLOBAL INNER ALL JOIN r_dist_ipv4_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, serialize_query_plan = 1, cast_ipv4_ipv6_default_on_conversion_error = 1;

-- Local shard with prefer_localhost_replica = 1: must keep GLOBAL JOIN (enforcing max_rows_to_transfer
-- and preserving query-context cast semantics on the local shard).
SELECT count() FROM l_dist_direct_05978 AS l GLOBAL INNER ALL JOIN r_dist_direct_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, prefer_localhost_replica = 1, max_rows_to_transfer = 10; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT 'local_shard_prefer_localhost_preserves_context_cast';
SELECT l.k, r.ip FROM l_dist_ipv4_loc_05978 AS l GLOBAL INNER ALL JOIN r_dist_ipv4_loc_05978 AS r ON l.k = r.rk
ORDER BY l.k
SETTINGS optimize_global_join_by_sharding_key = 0, prefer_localhost_replica = 1, cast_ipv4_ipv6_default_on_conversion_error = 1;

SELECT l.k, r.ip FROM l_dist_ipv4_loc_05978 AS l GLOBAL INNER ALL JOIN r_dist_ipv4_loc_05978 AS r ON l.k = r.rk
ORDER BY l.k
SETTINGS optimize_global_join_by_sharding_key = 1, prefer_localhost_replica = 1, cast_ipv4_ipv6_default_on_conversion_error = 1;

SELECT 'non_key_declared_type_conversion_preserved';
-- Physical `r.v` is UInt16(250), declared UInt8 -> bitNot(UInt8(250)) = 5 (whereas bitNot(UInt16(250)) = 65285).
SELECT DISTINCT toUInt64(bitNot(r.v))
FROM l_dist_cast_05978 AS l GLOBAL INNER ALL JOIN r_dist_cast_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 0;

SELECT DISTINCT toUInt64(bitNot(r.v))
FROM l_dist_cast_05978 AS l GLOBAL INNER ALL JOIN r_dist_cast_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10;

SELECT 'empty_remote_db_resolves_on_shard';
-- Must read `default.r_local_empty_db_05978` (rv = 7), NOT the decoy in currentDatabase() (rv = 999).
SELECT DISTINCT r.rv
FROM l_dist_empty_db_05978 AS l GLOBAL INNER ALL JOIN r_dist_empty_db_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 0;

SELECT DISTINCT r.rv
FROM l_dist_empty_db_05978 AS l GLOBAL INNER ALL JOIN r_dist_empty_db_05978 AS r ON l.k = r.rk
SETTINGS optimize_global_join_by_sharding_key = 1, max_rows_to_transfer = 10;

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
DROP TABLE r_dist_nonkey_def_05978;
DROP TABLE r_local_nonkey_def_05978;
DROP TABLE r_dist_secret_cluster_05978;
DROP TABLE r_dist_ir_cluster_05978;
DROP TABLE l_dist_multi_rep_05978;
DROP TABLE r_dist_multi_rep_05978;
DROP TABLE l_dist_skip_05978;
DROP TABLE r_dist_skip_05978;
DROP TABLE l_dist_cast_05978;
DROP TABLE r_dist_cast_05978;
DROP TABLE l_local_cast_05978;
DROP TABLE r_local_cast_05978;
DROP TABLE l_dist_ipv4_05978;
DROP TABLE r_dist_ipv4_05978;
DROP TABLE l_local_ipv4_05978;
DROP TABLE r_local_ipv4_05978;
DROP TABLE l_dist_ipv4_loc_05978;
DROP TABLE r_dist_ipv4_loc_05978;
DROP TABLE l_local_ipv4_loc_05978;
DROP TABLE r_local_ipv4_loc_05978;
DROP TABLE shard_1.l_local_ipv4_loc_05978;
DROP TABLE shard_1.r_local_ipv4_loc_05978;
DROP TABLE l_dist_empty_db_05978;
DROP TABLE r_dist_empty_db_05978;
DROP TABLE l_local_empty_db_05978;
DROP TABLE r_local_empty_db_05978;
DROP TABLE default.r_local_empty_db_05978;
