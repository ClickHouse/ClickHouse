-- Tags: no-fasttest, no-parallel-replicas
-- no-fasttest: the `vector_similarity` index needs `usearch`.
-- no-parallel-replicas: `rowNumberInAllBlocks` counts only the rows of the local read.
-- Random settings limits: force_primary_key_reverse_order=(0, 0)

-- A stateful function must see the same rows whether or not an index skips granules.
SET max_threads = 1;

-- The implicit min-max indices would add lines to the counted `EXPLAIN indexes = 1` output below.
DROP TABLE IF EXISTS t;
CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t SELECT number FROM numbers(10);

-- A filter above the function in a subquery.
SELECT k, n FROM (SELECT k, rowNumberInAllBlocks() AS n FROM t) WHERE k = 7;
SELECT k, n FROM (SELECT k, rowNumberInAllBlocks() AS n FROM t) WHERE k = 7 SETTINGS use_primary_key = 0;

-- The same with the function in its own expression step below the filter.
SELECT k, n FROM (SELECT k, rowNumberInAllBlocks() AS n FROM t) WHERE k = 7 SETTINGS query_plan_merge_expressions = 0;
SELECT k, n FROM (SELECT k, rowNumberInAllBlocks() AS n FROM t) WHERE k = 7 SETTINGS query_plan_merge_expressions = 0, use_primary_key = 0;

-- A view.
DROP VIEW IF EXISTS v;
CREATE VIEW v AS SELECT k, rowNumberInAllBlocks() AS n FROM t;
SELECT k, n FROM v WHERE k = 7;
SELECT k, n FROM v WHERE k = 7 SETTINGS use_primary_key = 0;

-- The function in the same filter.
SELECT k FROM t WHERE rowNumberInAllBlocks() >= 7 AND k = 7;
SELECT k FROM t WHERE rowNumberInAllBlocks() >= 7 AND k = 7 SETTINGS use_primary_key = 0;

-- The function in PREWHERE.
SELECT k FROM t PREWHERE rowNumberInAllBlocks() >= 7 WHERE k = 7;
SELECT k FROM t PREWHERE rowNumberInAllBlocks() >= 7 WHERE k = 7 SETTINGS use_primary_key = 0;

-- The function in a row policy.
DROP TABLE IF EXISTS t_rp;
CREATE TABLE t_rp (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_rp SELECT number FROM numbers(10);
DROP ROW POLICY IF EXISTS rp_06037 ON t_rp;
CREATE ROW POLICY rp_06037 ON t_rp USING rowNumberInAllBlocks() >= 7 TO ALL;
SELECT k FROM t_rp WHERE k = 7;
SELECT k FROM t_rp WHERE k = 7 SETTINGS use_primary_key = 0;
DROP ROW POLICY rp_06037 ON t_rp;

-- A skip index and the element filter of ARRAY JOIN.
DROP TABLE IF EXISTS t_arr;
CREATE TABLE t_arr (k UInt64, arr Array(String), INDEX idx arr TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_arr SELECT number, ['x' || toString(number)] FROM numbers(10);
SELECT e, n FROM (SELECT arr, rowNumberInAllBlocks() AS n FROM t_arr) ARRAY JOIN arr AS e WHERE e = 'x7';
SELECT e, n FROM (SELECT arr, rowNumberInAllBlocks() AS n FROM t_arr) ARRAY JOIN arr AS e WHERE e = 'x7' SETTINGS use_skip_indexes = 0;

-- A predicate propagated across a JOIN (https://github.com/ClickHouse/ClickHouse/issues/137373).
DROP TABLE IF EXISTS t_l10;
CREATE TABLE t_l10 (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_l10 SELECT number FROM numbers(10);
SELECT sum(q.n)
FROM (SELECT * FROM t_l10 WHERE k = 7) AS l
ALL INNER JOIN (SELECT *, rowNumberInAllBlocks() AS n FROM t) AS q ON l.k = q.k
SETTINGS enable_join_runtime_filters = 0, join_algorithm = 'hash', query_plan_propagate_predicate_across_join = 1,
    query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'false';
SELECT sum(q.n)
FROM (SELECT * FROM t_l10 WHERE k = 7) AS l
ALL INNER JOIN (SELECT *, rowNumberInAllBlocks() AS n FROM t) AS q ON l.k = q.k
SETTINGS enable_join_runtime_filters = 0, join_algorithm = 'hash', query_plan_propagate_predicate_across_join = 0,
    query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'false';

-- A source that derives its rows from the filter.
SELECT number, n FROM (SELECT number, rowNumberInAllBlocks() AS n FROM numbers(10)) WHERE number = 7;

-- A LIMIT above a filter that is not used: the source must not stop after 3 rows.
SELECT number, n FROM (SELECT number, rowNumberInAllBlocks() AS n FROM numbers(10)) WHERE number > 5 LIMIT 3;

-- The index is still used when the function is above the filter.
SELECT count() FROM (EXPLAIN indexes = 1 SELECT k, rowNumberInAllBlocks() FROM t WHERE k = 7) WHERE explain ILIKE '%Condition: (k in [7, 7])%';

-- A JOIN runtime filter on the side with the function.
DROP TABLE IF EXISTS t_l1;
CREATE TABLE t_l1 (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_l1 VALUES (7);
SELECT sum(q.n) FROM (SELECT k, rowNumberInAllBlocks() AS n FROM t) AS q INNER JOIN t_l1 AS l ON q.k = l.k
SETTINGS join_algorithm = 'hash', enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, enable_join_runtime_filters_index_analysis = 1,
    use_skip_indexes_on_data_read = 1, query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'false';
SELECT sum(q.n) FROM (SELECT k, rowNumberInAllBlocks() AS n FROM t) AS q INNER JOIN t_l1 AS l ON q.k = l.k
SETTINGS join_algorithm = 'hash', enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, enable_join_runtime_filters_index_analysis = 0,
    use_skip_indexes_on_data_read = 1, query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'false';

-- Lazy FINAL, with the function below the filter and in PREWHERE.
DROP TABLE IF EXISTS t_rmt;
CREATE TABLE t_rmt (k UInt64, v UInt8) ENGINE = ReplacingMergeTree ORDER BY k SETTINGS index_granularity = 1;
SYSTEM STOP MERGES t_rmt;
INSERT INTO t_rmt SELECT number, number = 7 FROM numbers(10);
INSERT INTO t_rmt SELECT number, number = 7 FROM numbers(10);
SELECT sum(n) FROM (SELECT k, v, rowNumberInAllBlocks() AS n FROM t_rmt FINAL) WHERE v = 1 SETTINGS query_plan_optimize_lazy_final = 1;
SELECT sum(n) FROM (SELECT k, v, rowNumberInAllBlocks() AS n FROM t_rmt FINAL) WHERE v = 1 SETTINGS query_plan_optimize_lazy_final = 0;
SELECT count() FROM t_rmt FINAL PREWHERE rowNumberInAllBlocks() >= 15 SETTINGS query_plan_optimize_lazy_final = 1;
SELECT count() FROM t_rmt FINAL PREWHERE rowNumberInAllBlocks() >= 15 SETTINGS query_plan_optimize_lazy_final = 0;

-- Vector search, with the function in PREWHERE and in WHERE.
DROP TABLE IF EXISTS t_vec;
CREATE TABLE t_vec (id UInt64, vec Array(Float32), INDEX idx vec TYPE vector_similarity('hnsw', 'L2Distance', 2) GRANULARITY 10000)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_vec SELECT number, [toFloat32(number), 0] FROM numbers(10);
SELECT id FROM t_vec PREWHERE rowNumberInAllBlocks() >= 7 ORDER BY L2Distance(vec, [7.0, 0.0]) LIMIT 1
SETTINGS vector_search_filter_strategy = 'postfilter', vector_search_index_fetch_multiplier = 1, vector_search_with_rescoring = 1;
SELECT id FROM t_vec PREWHERE rowNumberInAllBlocks() >= 7 ORDER BY L2Distance(vec, [7.0, 0.0]) LIMIT 1
SETTINGS vector_search_filter_strategy = 'postfilter', vector_search_index_fetch_multiplier = 1, vector_search_with_rescoring = 1, use_skip_indexes = 0;
SELECT id FROM t_vec WHERE rowNumberInAllBlocks() >= 7 ORDER BY L2Distance(vec, [7.0, 0.0]) LIMIT 1
SETTINGS vector_search_filter_strategy = 'postfilter', vector_search_index_fetch_multiplier = 1, vector_search_with_rescoring = 1;
SELECT id FROM t_vec WHERE rowNumberInAllBlocks() >= 7 ORDER BY L2Distance(vec, [7.0, 0.0]) LIMIT 1
SETTINGS vector_search_filter_strategy = 'postfilter', vector_search_index_fetch_multiplier = 1, vector_search_with_rescoring = 1, use_skip_indexes = 0;

-- Each optimization above applies to the same query without the stateful function.
SELECT count() FROM (EXPLAIN indexes = 1 SELECT e FROM (SELECT arr FROM t_arr) ARRAY JOIN arr AS e WHERE e = 'x7' SETTINGS use_skip_indexes_on_data_read = 0) WHERE explain ILIKE '%Name: idx%';
SELECT count() FROM (EXPLAIN indexes = 1 SELECT sum(q.k)
FROM (SELECT * FROM t_l10 WHERE k = 7) AS l
ALL INNER JOIN (SELECT * FROM t) AS q ON l.k = q.k
SETTINGS enable_join_runtime_filters = 0, join_algorithm = 'hash', query_plan_propagate_predicate_across_join = 1,
    query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'false') WHERE explain ILIKE '%Condition: (k in [7, 7])%';
SELECT count() FROM (EXPLAIN actions = 0 SELECT k FROM t_rmt FINAL WHERE v = 1 SETTINGS query_plan_optimize_lazy_final = 1) WHERE explain ILIKE '%InputSelector%';
SELECT count() FROM (EXPLAIN indexes = 1 SELECT id FROM t_vec ORDER BY L2Distance(vec, [7.0, 0.0]) LIMIT 1
SETTINGS vector_search_filter_strategy = 'postfilter', vector_search_index_fetch_multiplier = 1, vector_search_with_rescoring = 1) WHERE explain ILIKE '%vector_similarity%';
SELECT sum(q.k) FROM (SELECT k FROM t) AS q INNER JOIN t_l1 AS l ON q.k = l.k
SETTINGS join_algorithm = 'hash', enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, enable_join_runtime_filters_index_analysis = 1,
    use_skip_indexes_on_data_read = 1, query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'false', log_comment = '06037_runtime_filter_twin' FORMAT Null;
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['RuntimeFilterGranulesDropped'] > 0 FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND log_comment = '06037_runtime_filter_twin' AND type = 'QueryFinish';

DROP TABLE t_vec;
DROP TABLE t_rmt;
DROP TABLE t_l1;
DROP TABLE t_l10;
DROP TABLE t_arr;
DROP TABLE t_rp;
DROP VIEW v;
DROP TABLE t;
