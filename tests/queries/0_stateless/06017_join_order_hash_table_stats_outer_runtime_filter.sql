-- Random settings limits: materialize_statistics_on_insert=(1, 1)
-- `b` is the build side of `a JOIN b`, and the runtime filter of the join with `c` reduces its 250 rows. After a run
-- with runtime filters, a plan without them must not take that reduced count as the size of `b`; a plan with them
-- still reads it, but a plan in which no runtime filter reduces `b` does not choose the layout of its hash table by it.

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
DROP TABLE IF EXISTS t_rf_g;
DROP TABLE IF EXISTS t_rf_all;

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

-- Through `LEFT JOIN c` no runtime filter reduces `b`. Each join builds on one thread with one `FillingRightJoinSide`,
-- so more than 2 means that `b` builds on several, as its 250 rows need with this threshold.
SELECT 'with runtime filters, b not reduced in this plan: its layout not chosen by the reduced size';
SET enable_join_runtime_filters = 1;
SELECT countIf(explain LIKE '%FillingRightJoinSide%') > 2
FROM (EXPLAIN PIPELINE
    SELECT count() FROM t_rf_a AS a JOIN t_rf_b AS b ON a.k1 = b.k1 LEFT JOIN t_rf_c AS c ON b.k2 = c.k2 WHERE b.v < 500 AND b.k1 >= 250
    SETTINGS hash_join_layout = 'auto', parallel_hash_join_threshold = 220, max_threads = 4);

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

-- `g` grows with the same 10 keys, and the runtime filter of the join with `t_rf_all` passes all its rows.
CREATE TABLE t_rf_g (k1 UInt64, k2 UInt64, v UInt64) ENGINE = MergeTree ORDER BY k1 SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE t_rf_all (k2 UInt64) ENGINE = MergeTree ORDER BY k2 SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_rf_g SELECT number % 10, number % 10, number FROM numbers(1000);
INSERT INTO t_rf_all SELECT number FROM numbers(10);

SELECT count() FROM t_rf_a AS a JOIN t_rf_g AS g ON a.k1 = g.k1 JOIN t_rf_all AS c ON g.k2 = c.k2
SETTINGS enable_join_runtime_filters = 0, query_plan_optimize_join_order_limit = 2, query_plan_join_swap_table = 'false';

INSERT INTO t_rf_g SELECT number % 10, number % 10, number FROM numbers(9000);

SELECT count() FROM t_rf_a AS a JOIN t_rf_g AS g ON a.k1 = g.k1 JOIN t_rf_all AS c ON g.k2 = c.k2
SETTINGS enable_join_runtime_filters = 1, query_plan_optimize_join_order_limit = 2, query_plan_join_swap_table = 'false';

SELECT 'g grown to 10000 rows, after a run with a runtime filter: without runtime filters, the 1000 rows before it grew';
SET enable_join_runtime_filters = 0;
SELECT countIf(explain LIKE '%g[cache~1000]%') > 0
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_g AS g ON a.k1 = g.k1 JOIN t_rf_all AS c ON g.k2 = c.k2
    SETTINGS query_plan_optimize_join_order_limit = 2, query_plan_join_swap_table = 'false');

SELECT count() FROM t_rf_a AS a JOIN t_rf_g AS g ON a.k1 = g.k1 JOIN t_rf_all AS c ON g.k2 = c.k2
SETTINGS enable_join_runtime_filters = 0, query_plan_optimize_join_order_limit = 2, query_plan_join_swap_table = 'false';

SELECT 'after a run without runtime filters: no size below the 10000 rows of g, and g builds on several threads';
SET enable_join_runtime_filters = 0;
SELECT countIf(explain LIKE '%g[cache~%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_rf_a AS a JOIN t_rf_g AS g ON a.k1 = g.k1 JOIN t_rf_all AS c ON g.k2 = c.k2
    SETTINGS query_plan_optimize_join_order_limit = 2, query_plan_join_swap_table = 'false');
SELECT countIf(explain LIKE '%FillingRightJoinSide%') > 2
FROM (EXPLAIN PIPELINE
    SELECT count() FROM t_rf_a AS a JOIN t_rf_g AS g ON a.k1 = g.k1 JOIN t_rf_all AS c ON g.k2 = c.k2
    SETTINGS query_plan_optimize_join_order_limit = 2, query_plan_join_swap_table = 'false',
        hash_join_layout = 'auto', parallel_hash_join_threshold = 2000, max_threads = 4);

DROP TABLE t_rf_g;
DROP TABLE t_rf_all;
DROP TABLE t_rf_m;
DROP TABLE t_rf_a;
DROP TABLE t_rf_b;
DROP TABLE t_rf_c;
