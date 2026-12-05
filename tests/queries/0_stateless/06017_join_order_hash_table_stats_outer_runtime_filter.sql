-- Random settings limits: materialize_statistics_on_insert=(1, 1)
-- `b` is the build side of `a JOIN b`, and the runtime filter of the join with `c` reduces its 250 rows. That reduced
-- size is kept for this query only: a plan without runtime filters and another query do not read it, and a plan of this
-- query in which no runtime filter reduces `b` does not choose the layout of its hash table by it. A build of this query
-- that no runtime filter reduces drops it, and a reduced build does not reserve its hash table by an unreduced size.

SET enable_parallel_replicas = 0;
SET explain_query_plan_default = 'legacy';
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_join_shard_by_pk_ranges = 0;
SET join_algorithm = 'hash';
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET join_runtime_filter_min_probe_rows = 0;
SET collect_hash_table_stats_during_joins = 1, use_hash_table_stats_for_join_reordering = 1;
SET use_statistics = 1;

DROP TABLE IF EXISTS t_rf_a;
DROP TABLE IF EXISTS t_rf_b;
DROP TABLE IF EXISTS t_rf_c;
DROP TABLE IF EXISTS t_rf_m;
DROP TABLE IF EXISTS t_rf_bd;
DROP TABLE IF EXISTS t_rf_cs;
DROP TABLE IF EXISTS t_rf_cxm;
DROP TABLE IF EXISTS t_rf_cl1;
DROP TABLE IF EXISTS t_rf_cl2;
DROP TABLE IF EXISTS t_rf_cy;
DROP TABLE IF EXISTS t_rf_cx;
DROP TABLE IF EXISTS t_rf_co;
DROP TABLE IF EXISTS t_rf_cf;

CREATE TABLE t_rf_a (k1 UInt64) ENGINE = MergeTree ORDER BY k1 SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE t_rf_b (k1 UInt64, k2 UInt64, v UInt64) ENGINE = MergeTree ORDER BY k1 SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE t_rf_c (k2 UInt64) ENGINE = MergeTree ORDER BY k2 SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_rf_a SELECT number FROM numbers(10000);
INSERT INTO t_rf_b SELECT number, number % 100, number FROM numbers(1000);
INSERT INTO t_rf_c SELECT number % 5 FROM numbers(200);

-- `v = k1`, so the statistics overestimate the filter on `b` (374 rows, 250 pass) and a measured size of `b` wins.
SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_c AS c ON b.k2 = c.k2
WHERE b.v < 500 AND b.k1 >= 250 SETTINGS enable_join_runtime_filters = 1;

SELECT 'with runtime filters: the size of b that the runtime filter of the join with c reduced';
SET enable_join_runtime_filters = 1;
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%') > 0
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_c AS c ON b.k2 = c.k2 WHERE b.v < 500 AND b.k1 >= 250);

SELECT 'without runtime filters: no size below the 250 rows of b';
SET enable_join_runtime_filters = 0;
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_c AS c ON b.k2 = c.k2 WHERE b.v < 500 AND b.k1 >= 250);

SELECT 'another query, in which no runtime filter reduces b: no size of b';
SET enable_join_runtime_filters = 1;
SELECT countIf(explain LIKE '%b[cache~%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 LEFT JOIN t_rf_c AS c ON b.k2 = c.k2 WHERE b.v < 500 AND b.k1 >= 250);

-- Through `LEFT JOIN c` no runtime filter reduces `b`. Each join builds on one thread with one `FillingRightJoinSide`,
-- so more than 2 means that `b` builds on several, as its 250 rows need with this threshold.
SELECT 'with runtime filters, b not reduced in this plan: its layout not chosen by the reduced size';
SET enable_join_runtime_filters = 1;
SELECT countIf(explain LIKE '%FillingRightJoinSide%') > 2
FROM (EXPLAIN PIPELINE
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 LEFT JOIN t_rf_c AS c ON b.k2 = c.k2 WHERE b.v < 500 AND b.k1 >= 250
    SETTINGS hash_join_layout = 'auto', parallel_hash_join_threshold = 220, max_threads = 4);

-- With this probe limit no runtime filter is added, so nothing reduces `b`, and the plan reads the size of this query.
SELECT 'this query, b not reduced in this plan: its layout not chosen by the reduced size';
SET enable_join_runtime_filters = 1;
SELECT countIf(explain LIKE '%FillingRightJoinSide%') > 2
FROM (EXPLAIN PIPELINE
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_c AS c ON b.k2 = c.k2 WHERE b.v < 500 AND b.k1 >= 250
    SETTINGS join_runtime_filter_min_probe_rows = 1000000000, hash_join_layout = 'auto', parallel_hash_join_threshold = 220,
        max_threads = 4);

SELECT count() FROM (EXPLAIN PLAN
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_c AS c ON b.k2 = c.k2 WHERE b.v < 500 AND b.k1 >= 250
    SETTINGS join_runtime_filter_min_probe_rows = 1000000000) FORMAT Null;
SELECT count() FROM (EXPLAIN ESTIMATE
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_c AS c ON b.k2 = c.k2 WHERE b.v < 500 AND b.k1 >= 250
    SETTINGS join_runtime_filter_min_probe_rows = 1000000000) FORMAT Null;

SELECT 'after plans that did not run: still the reduced size of b';
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%') > 0
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_c AS c ON b.k2 = c.k2 WHERE b.v < 500 AND b.k1 >= 250);

-- This run builds all of `b` and drops the reduced size, then a run in which the runtime filter reduces `b` again.
SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_c AS c ON b.k2 = c.k2
WHERE b.v < 500 AND b.k1 >= 250 SETTINGS join_runtime_filter_min_probe_rows = 1000000000 FORMAT Null;
SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_c AS c ON b.k2 = c.k2
WHERE b.v < 500 AND b.k1 >= 250
SETTINGS hash_join_layout = 'parallel', max_threads = 4, log_comment = '06017_q1_after_full' FORMAT Null;
SYSTEM FLUSH LOGS query_log;

SELECT 'a reduced build of b after a build of all of b: its hash table not reserved for all of b';
SELECT count() > 0, argMax(ProfileEvents['HashJoinPreallocatedElementsInHashTables'], event_time_microseconds) < 100
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND log_comment = '06017_q1_after_full' AND type = 'QueryFinish';

SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_c AS c ON b.k2 = c.k2
WHERE b.v < 500 AND b.k1 >= 250 SETTINGS enable_join_runtime_filters = 0;

SELECT 'after a run without runtime filters: the measured size of b';
SET enable_join_runtime_filters = 0;
SELECT countIf(explain LIKE '%b[cache~250]%') > 0
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_c AS c ON b.k2 = c.k2 WHERE b.v < 500 AND b.k1 >= 250);

SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_c AS c ON b.k2 = c.k2
WHERE b.v < 500 AND b.k1 >= 250 SETTINGS enable_join_runtime_filters = 1;

SELECT 'after another run with runtime filters, with them: the reduced size of b';
SET enable_join_runtime_filters = 1;
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%') > 0
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_c AS c ON b.k2 = c.k2 WHERE b.v < 500 AND b.k1 >= 250);

SELECT 'after another run with runtime filters, without them: still the measured size of b';
SET enable_join_runtime_filters = 0;
SELECT countIf(explain LIKE '%b[cache~250]%') > 0, countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_c AS c ON b.k2 = c.k2 WHERE b.v < 500 AND b.k1 >= 250);

-- Read through `Merge`, the runtime filter of the join with `c` is pushed down into the `Merge` read.
CREATE TABLE t_rf_m AS t_rf_b ENGINE = Merge(currentDatabase(), '^t_rf_b$');

SELECT count() FROM t_rf_a AS a JOIN t_rf_m AS b ON a.k1 = b.k1 JOIN t_rf_c AS c ON b.k2 = c.k2
WHERE b.v < 500 AND b.k1 >= 250
SETTINGS enable_join_runtime_filters = 1, query_plan_optimize_join_order_limit = 2, query_plan_join_swap_table = 'false';

SELECT 'b read through Merge, with runtime filters: the reduced size of b';
SET enable_join_runtime_filters = 1;
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%') > 0
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_m AS b ON a.k1 = b.k1 JOIN t_rf_c AS c ON b.k2 = c.k2 WHERE b.v < 500 AND b.k1 >= 250
    SETTINGS query_plan_optimize_join_order_limit = 2, query_plan_join_swap_table = 'false');

SELECT 'b read through Merge, without runtime filters: no size below the 250 rows of b';
SET enable_join_runtime_filters = 0;
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_m AS b ON a.k1 = b.k1 JOIN t_rf_c AS c ON b.k2 = c.k2 WHERE b.v < 500 AND b.k1 >= 250
    SETTINGS query_plan_optimize_join_order_limit = 2, query_plan_join_swap_table = 'false');

-- A different constant in a filter that push-down moves into the `Merge` read makes another query.
SELECT 'b read through Merge, another filter on b: no reduced size of b';
SET enable_join_runtime_filters = 1;
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_m AS b ON a.k1 = b.k1 JOIN t_rf_c AS c ON b.k2 = c.k2 WHERE b.v < 499 AND b.k1 >= 250
    SETTINGS query_plan_optimize_join_order_limit = 2, query_plan_join_swap_table = 'false');

-- `bd` has one key, so its hash table has one entry whether the runtime filter of the join with `c` passes 125 of its
-- 500 rows or no runtime filter reduces it. `w = 1999 - v`, so the statistics overestimate the filter on `bd`.
CREATE TABLE t_rf_bd (k1 UInt64, k2 UInt64, v UInt64, w UInt64) ENGINE = MergeTree ORDER BY k1
SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_rf_bd SELECT 300, number % 20, number, 1999 - number FROM numbers(2000);

SELECT count() FROM t_rf_a AS a JOIN t_rf_bd AS bd ON a.k1 = bd.k1 JOIN t_rf_c AS c ON bd.k2 = c.k2
WHERE bd.v < 1000 AND bd.w < 1500 FORMAT Null;
SELECT count() FROM t_rf_a AS a JOIN t_rf_bd AS bd ON a.k1 = bd.k1 JOIN t_rf_c AS c ON bd.k2 = c.k2
WHERE bd.v < 1000 AND bd.w < 1500
SETTINGS join_runtime_filter_min_probe_rows = 1000000000 FORMAT Null;

SELECT 'after a build of all of bd with as many keys: the size of all of bd';
SET enable_join_runtime_filters = 1;
SELECT countIf(explain LIKE '%bd[cache~500]%') > 0, countIf(explain LIKE '%bd[cache~%' AND explain NOT LIKE '%bd[cache~500]%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_bd AS bd ON a.k1 = bd.k1 JOIN t_rf_c AS c ON bd.k2 = c.k2
    WHERE bd.v < 1000 AND bd.w < 1500);

-- `auto` builds with a hash join that switches to a merge join above `max_bytes_in_join`; `hash` keeps this query's sizes.
SELECT count() FROM t_rf_a AS a JOIN t_rf_bd AS bd ON a.k1 = bd.k1 JOIN t_rf_c AS c ON bd.k2 = c.k2
WHERE bd.v < 1000 AND bd.w < 1500 FORMAT Null;
SELECT count() FROM t_rf_a AS a JOIN t_rf_bd AS bd ON a.k1 = bd.k1 JOIN t_rf_c AS c ON bd.k2 = c.k2
WHERE bd.v < 1000 AND bd.w < 1500
SETTINGS join_runtime_filter_min_probe_rows = 1000000000, join_algorithm = 'auto,hash', max_bytes_in_join = 1 FORMAT Null;

SELECT 'after a build of all of bd that switched to a merge join: the size of all of bd';
SELECT countIf(explain LIKE '%bd[cache~500]%') > 0, countIf(explain LIKE '%bd[cache~%' AND explain NOT LIKE '%bd[cache~500]%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_bd AS bd ON a.k1 = bd.k1 JOIN t_rf_c AS c ON bd.k2 = c.k2
    WHERE bd.v < 1000 AND bd.w < 1500);

-- A build of `bd` in which no row passes its filter switches to a grace hash join at its end, before any block reaches
-- the hash join, and still drops this query's size of `bd`. The new rows keep the parts and the ranges of `v` and `w`,
-- so the plan, its keys and the estimates stay the same.
SELECT count() FROM t_rf_a AS a JOIN t_rf_bd AS bd ON a.k1 = bd.k1 JOIN t_rf_c AS c ON bd.k2 = c.k2
WHERE bd.v < 1000 AND bd.w < 1500 FORMAT Null;
TRUNCATE TABLE t_rf_bd;
INSERT INTO t_rf_bd SELECT 300, number % 20, number, if(number < 1000, 1500 + number % 500, number - 1000) FROM numbers(2000);
SELECT count() FROM t_rf_a AS a JOIN t_rf_bd AS bd ON a.k1 = bd.k1 JOIN t_rf_c AS c ON bd.k2 = c.k2
WHERE bd.v < 1000 AND bd.w < 1500
SETTINGS join_runtime_filter_min_probe_rows = 1000000000, max_bytes_before_external_join = 1,
    grace_hash_join_initial_buckets = 1, hash_join_layout = 'serial', log_comment = '06017_empty_build_switch' FORMAT Null;

SELECT 'after an empty build of bd that switched to a grace hash join: the size of all of bd';
SELECT countIf(explain LIKE '%bd[cache~500]%') > 0, countIf(explain LIKE '%bd[cache~%' AND explain NOT LIKE '%bd[cache~500]%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_bd AS bd ON a.k1 = bd.k1 JOIN t_rf_c AS c ON bd.k2 = c.k2
    WHERE bd.v < 1000 AND bd.w < 1500);
SYSTEM FLUSH LOGS query_log;
SELECT count() > 0, argMax(ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'], event_time_microseconds) >= 1
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND log_comment = '06017_empty_build_switch'
    AND type = 'QueryFinish';

-- A filter on a column of `cx` that is not a join key passes all of `cx` and is not pushed down to `b`. A run that differs
-- only in its constant is the same query, so it reads the size of `b` that the runtime filter of the join with `cx` reduced.
CREATE TABLE t_rf_cx (k2 UInt64, x UInt64) ENGINE = MergeTree ORDER BY k2 SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_rf_cx SELECT number % 5, number FROM numbers(200);

SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_cx AS c ON b.k2 = c.k2
WHERE b.v < 500 AND b.k1 >= 250 AND c.x < 1000 SETTINGS enable_join_runtime_filters = 1 FORMAT Null;

SELECT 'another constant outside b: the reduced size of b';
SET enable_join_runtime_filters = 1;
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%') > 0
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_cx AS c ON b.k2 = c.k2
    WHERE b.v < 500 AND b.k1 >= 250 AND c.x < 999);

SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_cx AS c ON b.k2 = c.k2
WHERE b.v < 500 AND b.k1 >= 250 AND c.x NOT IN (1000, 1001) SETTINGS enable_join_runtime_filters = 1 FORMAT Null;

SELECT 'another list of constants outside b: the reduced size of b';
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%') > 0
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_cx AS c ON b.k2 = c.k2
    WHERE b.v < 500 AND b.k1 >= 250 AND c.x NOT IN (1002, 1003));

SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_cx AS c ON b.k2 = c.k2
WHERE b.v < 500 AND b.k1 >= 250 AND indexHint(c.x > 5) SETTINGS enable_join_runtime_filters = 1 FORMAT Null;

SELECT 'a predicate in indexHint outside b: another constant reads the reduced size of b, another predicate does not';
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%') > 0
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_cx AS c ON b.k2 = c.k2
    WHERE b.v < 500 AND b.k1 >= 250 AND indexHint(c.x > 6));
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_cx AS c ON b.k2 = c.k2
    WHERE b.v < 500 AND b.k1 >= 250 AND indexHint(c.x < 5));

-- A top-N outside `b` decides which keys of `co` reach the runtime filter of the join with it: the 200 lowest `x` hold the
-- keys of `c`, the 200 highest the others. Another order is another query.
CREATE TABLE t_rf_co (k2 UInt64, x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_rf_co SELECT if(number < 200, number % 5, 5 + number % 95), number FROM numbers(400);

SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN (SELECT k2 FROM t_rf_co ORDER BY x LIMIT 200) AS c ON b.k2 = c.k2
WHERE b.v < 500 AND b.k1 >= 250 SETTINGS enable_join_runtime_filters = 1 FORMAT Null;

SELECT 'a top-N outside b: the same order reads the reduced size of b, the opposite one does not';
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%') > 0
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN (SELECT k2 FROM t_rf_co ORDER BY x LIMIT 200) AS c ON b.k2 = c.k2
    WHERE b.v < 500 AND b.k1 >= 250);
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN (SELECT k2 FROM t_rf_co ORDER BY x DESC LIMIT 200) AS c ON b.k2 = c.k2
    WHERE b.v < 500 AND b.k1 >= 250);

-- The same for a LIMIT BY over a sort that keeps every row: the first row of each `x % 200` is in the lowest 200 `x`. The
-- run without runtime filters records the size of `c`, so that the next one builds `c` and filters `b` by it.
SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN (SELECT k2 FROM t_rf_co ORDER BY x LIMIT 1 BY x % 200) AS c ON b.k2 = c.k2
WHERE b.v < 500 AND b.k1 >= 250 SETTINGS enable_join_runtime_filters = 0 FORMAT Null;
SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN (SELECT k2 FROM t_rf_co ORDER BY x LIMIT 1 BY x % 200) AS c ON b.k2 = c.k2
WHERE b.v < 500 AND b.k1 >= 250 SETTINGS enable_join_runtime_filters = 1 FORMAT Null;

SELECT 'a LIMIT BY outside b: the same order reads the reduced size of b, the opposite one does not';
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%') > 0
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN (SELECT k2 FROM t_rf_co ORDER BY x LIMIT 1 BY x % 200) AS c ON b.k2 = c.k2
    WHERE b.v < 500 AND b.k1 >= 250);
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN (SELECT k2 FROM t_rf_co ORDER BY x DESC LIMIT 1 BY x % 200) AS c ON b.k2 = c.k2
    WHERE b.v < 500 AND b.k1 >= 250);

-- The same for INTERSECT ALL and EXCEPT ALL of the same two queries outside `b`.
SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1
JOIN (SELECT k2 FROM t_rf_co INTERSECT ALL SELECT k2 FROM t_rf_co WHERE x < 200) AS c ON b.k2 = c.k2
WHERE b.v < 500 AND b.k1 >= 250 SETTINGS enable_join_runtime_filters = 0 FORMAT Null;
SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1
JOIN (SELECT k2 FROM t_rf_co INTERSECT ALL SELECT k2 FROM t_rf_co WHERE x < 200) AS c ON b.k2 = c.k2
WHERE b.v < 500 AND b.k1 >= 250 SETTINGS enable_join_runtime_filters = 1 FORMAT Null;

SELECT 'EXCEPT outside b: the same set operation reads the reduced size of b, the other one does not';
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%') > 0
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1
    JOIN (SELECT k2 FROM t_rf_co INTERSECT ALL SELECT k2 FROM t_rf_co WHERE x < 200) AS c ON b.k2 = c.k2
    WHERE b.v < 500 AND b.k1 >= 250);
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1
    JOIN (SELECT k2 FROM t_rf_co EXCEPT ALL SELECT k2 FROM t_rf_co WHERE x < 200) AS c ON b.k2 = c.k2
    WHERE b.v < 500 AND b.k1 >= 250);

-- The same for `FINAL` outside `b`: the newer rows of `cf` hold the keys of `c`, the older ones the others.
CREATE TABLE t_rf_cf (k2 UInt64, x UInt64) ENGINE = ReplacingMergeTree ORDER BY x SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_rf_cf SELECT 5 + number % 95, number FROM numbers(100);
INSERT INTO t_rf_cf SELECT number % 5, number FROM numbers(100);

SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_cf AS c FINAL ON b.k2 = c.k2
WHERE b.v < 500 AND b.k1 >= 250
SETTINGS enable_join_runtime_filters = 1, query_plan_optimize_join_order_limit = 2, query_plan_join_swap_table = 'false' FORMAT Null;

SELECT 'FINAL outside b: the same read reads the reduced size of b, a read without FINAL does not';
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%') > 0
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_cf AS c FINAL ON b.k2 = c.k2
    WHERE b.v < 500 AND b.k1 >= 250 SETTINGS query_plan_optimize_join_order_limit = 2, query_plan_join_swap_table = 'false');
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_cf AS c ON b.k2 = c.k2
    WHERE b.v < 500 AND b.k1 >= 250 SETTINGS query_plan_optimize_join_order_limit = 2, query_plan_join_swap_table = 'false');

-- `cy` has the columns of `cx` and none of its keys, so its runtime filter passes no row of `b`. A remote read gets no key,
-- so a query over `cx` records no reduced size, and none for `cy`.
CREATE TABLE t_rf_cy AS t_rf_cx;
INSERT INTO t_rf_cy SELECT 100 + number % 5, number FROM numbers(200);

SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN remote('127.0.0.1', currentDatabase(), t_rf_cx) AS c ON b.k2 = c.k2
WHERE b.v < 500 AND b.k1 >= 250
SETTINGS enable_join_runtime_filters = 1, prefer_localhost_replica = 0, query_plan_optimize_join_order_limit = 2,
    query_plan_join_swap_table = 'false' FORMAT Null;

SELECT 'another remote table outside b: no reduced size of b';
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN remote('127.0.0.1', currentDatabase(), t_rf_cy) AS c ON b.k2 = c.k2
    WHERE b.v < 500 AND b.k1 >= 250
    SETTINGS prefer_localhost_replica = 0, query_plan_optimize_join_order_limit = 2, query_plan_join_swap_table = 'false');

-- The same for a `Log` read, which names no table to the key.
CREATE TABLE t_rf_cl1 (k2 UInt64, x UInt64) ENGINE = Log;
CREATE TABLE t_rf_cl2 (k2 UInt64, x UInt64) ENGINE = Log;
INSERT INTO t_rf_cl1 SELECT * FROM t_rf_cx;
INSERT INTO t_rf_cl2 SELECT * FROM t_rf_cy;

SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_cl1 AS c ON b.k2 = c.k2
WHERE b.v < 500 AND b.k1 >= 250 SETTINGS enable_join_runtime_filters = 1 FORMAT Null;

SELECT 'another Log table outside b: no reduced size of b';
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_cl2 AS c ON b.k2 = c.k2
    WHERE b.v < 500 AND b.k1 >= 250);

-- `system.one` names no table either, but it is the same table in every query, so it keeps the key.
SELECT count() FROM (SELECT k1 FROM t_rf_a UNION ALL SELECT 999999 AS k1) AS a JOIN t_rf_b AS b ON a.k1 = b.k1
JOIN t_rf_cx AS c ON b.k2 = c.k2 WHERE b.v < 500 AND b.k1 >= 250 SETTINGS enable_join_runtime_filters = 1 FORMAT Null;

SELECT 'system.one outside b: the reduced size of b';
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%') > 0
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM (SELECT k1 FROM t_rf_a UNION ALL SELECT 999998 AS k1) AS a JOIN t_rf_b AS b ON a.k1 = b.k1
    JOIN t_rf_cx AS c ON b.k2 = c.k2 WHERE b.v < 500 AND b.k1 >= 250);

-- The same through `Merge`, which push-down moves the filter on `cx` into. The first run has no size of `cx` and joins
-- `b` with it first, so only the second one builds `b` reduced by the runtime filter of the join with `cx`.
CREATE TABLE t_rf_cxm AS t_rf_cx ENGINE = Merge(currentDatabase(), '^t_rf_cx$');

SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_cxm AS c ON b.k2 = c.k2
WHERE b.v < 500 AND b.k1 >= 250 AND c.x < 1000 SETTINGS enable_join_runtime_filters = 1 FORMAT Null;
SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_cxm AS c ON b.k2 = c.k2
WHERE b.v < 500 AND b.k1 >= 250 AND c.x < 1000 SETTINGS enable_join_runtime_filters = 1 FORMAT Null;

SELECT 'cx read through Merge, another constant outside b: the reduced size of b';
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%') > 0
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_cxm AS c ON b.k2 = c.k2
    WHERE b.v < 500 AND b.k1 >= 250 AND c.x < 999);

-- `count_matches_stop_at_empty_match` changes what `countMatches` computes: the join key of `cs` takes 1 value with it
-- and 100 without it, so the runtime filter of the join with `cs` passes 2 rows of `b` in one run and all of them in
-- the other. A run with another value of that setting is another query.
CREATE TABLE t_rf_cs (s String) ENGINE = MergeTree ORDER BY s SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_rf_cs SELECT repeat('1a', number % 100) FROM numbers(200);

SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_cs AS c ON b.k2 = countMatches(c.s, '[a-zA-Z]*')
WHERE b.v < 500 AND b.k1 >= 250 SETTINGS enable_join_runtime_filters = 1, count_matches_stop_at_empty_match = 1 FORMAT Null;

SELECT 'a setting that a function of the query takes: the same value reads the reduced size of b, another one does not';
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%') > 0
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_cs AS c ON b.k2 = countMatches(c.s, '[a-zA-Z]*')
    WHERE b.v < 500 AND b.k1 >= 250 SETTINGS count_matches_stop_at_empty_match = 1);
SELECT countIf(explain LIKE '%b[cache~%' AND explain NOT LIKE '%b[cache~250]%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 JOIN t_rf_cs AS c ON b.k2 = countMatches(c.s, '[a-zA-Z]*')
    WHERE b.v < 500 AND b.k1 >= 250 SETTINGS count_matches_stop_at_empty_match = 0);

DROP TABLE t_rf_cs;
DROP TABLE t_rf_co;
DROP TABLE t_rf_cf;
DROP TABLE t_rf_cxm;
DROP TABLE t_rf_cl1;
DROP TABLE t_rf_cl2;
DROP TABLE t_rf_cy;
DROP TABLE t_rf_cx;
DROP TABLE t_rf_bd;
DROP TABLE t_rf_m;
DROP TABLE t_rf_a;
DROP TABLE t_rf_b;
DROP TABLE t_rf_c;
