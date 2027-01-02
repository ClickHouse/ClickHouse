-- A filter in or around a view or subquery whose SETTINGS change a setting the query condition cache key is salted with
-- must not reuse entries written under other settings. Each case: the result without the cache, a query that primes
-- the cache, then a query that must return the same result as the first one.

-- With plan-based parallel replicas, or with a serialized query plan, a remote replica applies a filter with settings
-- other than the ones of its subquery, so even the result without the cache would be wrong.
SET parallel_replicas_plan_based = 0;
SET serialize_query_plan = 0;

DROP VIEW IF EXISTS v_a;
DROP VIEW IF EXISTS v_b;
DROP VIEW IF EXISTS v_d;
DROP VIEW IF EXISTS v_e_outside;
DROP VIEW IF EXISTS v_e_inside;
DROP VIEW IF EXISTS v_g;
DROP VIEW IF EXISTS v_h;
DROP VIEW IF EXISTS v_j_outside;
DROP VIEW IF EXISTS v_j_inside;
DROP TABLE IF EXISTS t_a;
DROP TABLE IF EXISTS t_b;
DROP TABLE IF EXISTS t_c;
DROP TABLE IF EXISTS t_d;
DROP TABLE IF EXISTS t_e;
DROP TABLE IF EXISTS t_f;
DROP TABLE IF EXISTS t_g;
DROP TABLE IF EXISTS t_h;
DROP TABLE IF EXISTS t_j;
DROP TABLE IF EXISTS t_k;
DROP TABLE IF EXISTS t_l;
DROP TABLE IF EXISTS t_m;

-- A: `<=>` pushed into a view that pins `decimal_check_overflow`.
CREATE TABLE t_a (id UInt64, d Decimal(38, 30)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_a VALUES (1, 1);
CREATE VIEW v_a AS SELECT * FROM t_a SETTINGS decimal_check_overflow = 1;
SELECT 'A', count() FROM v_a WHERE d <=> toDecimal128('316912650057057350374175801345', 0) SETTINGS decimal_check_overflow = 0, use_query_condition_cache = 0;
SELECT 'A', count() FROM v_a WHERE d <=> toDecimal128('316912650057057350374175801345', 0) SETTINGS decimal_check_overflow = 1, use_query_condition_cache = 1;
SELECT 'A', count() FROM v_a WHERE d <=> toDecimal128('316912650057057350374175801345', 0) SETTINGS decimal_check_overflow = 0, use_query_condition_cache = 1;

-- B: `locate` pushed into a view that pins its argument order.
CREATE TABLE t_b (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_b VALUES (1, 'b');
CREATE VIEW v_b AS SELECT * FROM t_b SETTINGS function_locate_has_mysql_compatible_argument_order = 1;
SELECT 'B', count() FROM v_b WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 1, use_query_condition_cache = 0;
SELECT 'B', count() FROM v_b WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 0, use_query_condition_cache = 1;
SELECT 'B', count() FROM v_b WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 1, use_query_condition_cache = 1;

-- C: the same through a subquery; the priming query has the subquery's settings.
CREATE TABLE t_c (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_c VALUES (1, 'b');
SELECT 'C', count() FROM (SELECT * FROM t_c SETTINGS function_locate_has_mysql_compatible_argument_order = 0) WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 1, use_query_condition_cache = 0;
SELECT 'C', count() FROM (SELECT * FROM t_c SETTINGS function_locate_has_mysql_compatible_argument_order = 0) WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 0, use_query_condition_cache = 1;
SELECT 'C', count() FROM (SELECT * FROM t_c SETTINGS function_locate_has_mysql_compatible_argument_order = 0) WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 1, use_query_condition_cache = 1;

-- D: `session_timezone`, which is read when the filter runs.
CREATE TABLE t_d (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_d VALUES (1, '2020-01-01 00:00:00');
CREATE VIEW v_d AS SELECT * FROM t_d SETTINGS session_timezone = 'UTC';
SELECT 'D', count() FROM v_d WHERE toDateTime(s) = toDateTime('2020-01-01 00:00:00', 'UTC') SETTINGS session_timezone = 'UTC', use_query_condition_cache = 0;
SELECT 'D', count() FROM v_d WHERE toDateTime(s) = toDateTime('2020-01-01 00:00:00', 'UTC') SETTINGS session_timezone = 'Asia/Tokyo', use_query_condition_cache = 1;
SELECT 'D', count() FROM v_d WHERE toDateTime(s) = toDateTime('2020-01-01 00:00:00', 'UTC') SETTINGS session_timezone = 'UTC', use_query_condition_cache = 1;

-- E: the same filter outside one view and inside another, under the same outer settings.
CREATE TABLE t_e (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_e VALUES (1, 'b');
CREATE VIEW v_e_outside AS SELECT * FROM t_e SETTINGS function_locate_has_mysql_compatible_argument_order = 1;
CREATE VIEW v_e_inside AS SELECT * FROM t_e WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 1;
SELECT 'E', count() FROM v_e_inside SETTINGS function_locate_has_mysql_compatible_argument_order = 0, use_query_condition_cache = 0;
SELECT 'E', count() FROM v_e_outside WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 0, use_query_condition_cache = 1;
SELECT 'E', count() FROM v_e_inside SETTINGS function_locate_has_mysql_compatible_argument_order = 0, use_query_condition_cache = 1;

-- F: a filter in a middle subquery, whose settings are neither the ones of the read nor of the query.
CREATE TABLE t_f (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_f VALUES (1, 'b');
SELECT 'F', count() FROM (SELECT * FROM (SELECT * FROM t_f SETTINGS function_locate_has_mysql_compatible_argument_order = 0) WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 1) SETTINGS function_locate_has_mysql_compatible_argument_order = 0, use_query_condition_cache = 0;
SELECT 'F', count() FROM (SELECT * FROM (SELECT * FROM t_f SETTINGS function_locate_has_mysql_compatible_argument_order = 0) WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 0) SETTINGS function_locate_has_mysql_compatible_argument_order = 0, use_query_condition_cache = 1;
SELECT 'F', count() FROM (SELECT * FROM (SELECT * FROM t_f SETTINGS function_locate_has_mysql_compatible_argument_order = 0) WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 1) SETTINGS function_locate_has_mysql_compatible_argument_order = 0, use_query_condition_cache = 1;

-- G: a nested `use_query_condition_cache = 1` inside such a view.
CREATE TABLE t_g (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_g VALUES (1, 'b');
CREATE VIEW v_g AS SELECT * FROM (SELECT * FROM t_g SETTINGS use_query_condition_cache = 1) SETTINGS function_locate_has_mysql_compatible_argument_order = 0;
SELECT 'G', count() FROM v_g WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 1, use_query_condition_cache = 0;
SELECT 'G', count() FROM v_g WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 0, use_query_condition_cache = 1;
SELECT 'G', count() FROM v_g WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 1, use_query_condition_cache = 1;

-- H: a read through such a view, then a direct read of the table.
CREATE TABLE t_h (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_h VALUES (1, 'b');
CREATE VIEW v_h AS SELECT * FROM t_h SETTINGS function_locate_has_mysql_compatible_argument_order = 1;
SELECT 'H', count() FROM t_h WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 1, use_query_condition_cache = 0;
SELECT 'H', count() FROM v_h WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 0, use_query_condition_cache = 1;
SELECT 'H', count() FROM t_h WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 1, use_query_condition_cache = 1;

-- J and K: E and F with parallel replicas, whose local replica reads with a step rebuilt from the query's context.
SET automatic_parallel_replicas_mode = 0;
SET enable_parallel_replicas = 1, parallel_replicas_local_plan = 1, parallel_replicas_for_non_replicated_merge_tree = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';

CREATE TABLE t_j (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_j VALUES (1, 'b');
CREATE VIEW v_j_outside AS SELECT * FROM t_j SETTINGS function_locate_has_mysql_compatible_argument_order = 1;
CREATE VIEW v_j_inside AS SELECT * FROM t_j WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 1;
SELECT 'J', count() FROM v_j_inside SETTINGS function_locate_has_mysql_compatible_argument_order = 0, use_query_condition_cache = 0;
SELECT 'J', count() FROM v_j_outside WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 0, use_query_condition_cache = 1;
SELECT 'J', count() FROM v_j_inside SETTINGS function_locate_has_mysql_compatible_argument_order = 0, use_query_condition_cache = 1;

CREATE TABLE t_k (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_k VALUES (1, 'b');
SELECT 'K', count() FROM (SELECT * FROM (SELECT * FROM t_k SETTINGS function_locate_has_mysql_compatible_argument_order = 0) WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 1) SETTINGS function_locate_has_mysql_compatible_argument_order = 0, use_query_condition_cache = 0;
SELECT 'K', count() FROM (SELECT * FROM (SELECT * FROM t_k SETTINGS function_locate_has_mysql_compatible_argument_order = 0) WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 0) SETTINGS function_locate_has_mysql_compatible_argument_order = 0, use_query_condition_cache = 1;
SELECT 'K', count() FROM (SELECT * FROM (SELECT * FROM t_k SETTINGS function_locate_has_mysql_compatible_argument_order = 0) WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 1) SETTINGS function_locate_has_mysql_compatible_argument_order = 0, use_query_condition_cache = 1;

-- L and M: a CTE of the query referenced in a subquery with other settings, then a direct read of the table.
SET enable_parallel_replicas = 0;

CREATE TABLE t_l (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_l VALUES (1, 'b');
SELECT 'L', count() FROM t_l WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 1, use_query_condition_cache = 0;
WITH c AS (SELECT * FROM t_l) SELECT 'L', count() FROM (SELECT * FROM c WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 0) SETTINGS function_locate_has_mysql_compatible_argument_order = 1, use_query_condition_cache = 1;
SELECT 'L', count() FROM t_l WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 1, use_query_condition_cache = 1;

CREATE TABLE t_m (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_m VALUES (1, 'b');
SELECT 'M', count() FROM t_m WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 1, use_query_condition_cache = 0;
WITH c AS (SELECT * FROM t_m UNION ALL SELECT * FROM t_m) SELECT 'M', count() FROM (SELECT * FROM c WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 0) SETTINGS function_locate_has_mysql_compatible_argument_order = 1, use_query_condition_cache = 1;
SELECT 'M', count() FROM t_m WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 1, use_query_condition_cache = 1;

DROP VIEW v_a;
DROP VIEW v_b;
DROP VIEW v_d;
DROP VIEW v_e_outside;
DROP VIEW v_e_inside;
DROP VIEW v_g;
DROP VIEW v_h;
DROP VIEW v_j_outside;
DROP VIEW v_j_inside;
DROP TABLE t_a;
DROP TABLE t_b;
DROP TABLE t_c;
DROP TABLE t_d;
DROP TABLE t_e;
DROP TABLE t_f;
DROP TABLE t_g;
DROP TABLE t_h;
DROP TABLE t_j;
DROP TABLE t_k;
DROP TABLE t_l;
DROP TABLE t_m;
