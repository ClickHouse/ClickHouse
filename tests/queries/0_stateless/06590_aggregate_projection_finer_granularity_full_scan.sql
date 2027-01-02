-- An aggregate projection with a smaller `index_granularity` that reads all the rows of the table ties with the table by cost.
-- It reads many more marks and no fewer rows, so it must not win the tie that aggregated rows win otherwise.

SET max_threads = 1, optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0,
    force_optimize_projection = 0, enable_parallel_replicas = 0, use_query_condition_cache = 0, optimize_aggregation_in_order = 0;

DROP TABLE IF EXISTS t_agg_finer;
CREATE TABLE t_agg_finer (a UInt64, b UInt64, PROJECTION p (SELECT a, sum(b) GROUP BY a) WITH SETTINGS (index_granularity = 1))
ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_agg_finer SELECT number, number % 100 FROM numbers(100000);

-- one group per row: the full scan of the projection saves nothing, so the table is read
SELECT extract(explain, 'ReadFromMergeTree.*') FROM (EXPLAIN projections = 1 SELECT a, sum(b) FROM t_agg_finer GROUP BY a) WHERE explain LIKE '%ReadFromMergeTree%';
SELECT extract(explain, 'ReadFromMergeTree.*') FROM (EXPLAIN projections = 1 SELECT DISTINCT a FROM t_agg_finer) WHERE explain LIKE '%ReadFromMergeTree%';
-- a selective filter on the key reads the projection
SELECT extract(explain, 'ReadFromMergeTree.*') FROM (EXPLAIN projections = 1 SELECT a, sum(b) FROM t_agg_finer WHERE a < 100 GROUP BY a) WHERE explain LIKE '%ReadFromMergeTree%';
SELECT sum(s) FROM (SELECT a, sum(b) AS s FROM t_agg_finer GROUP BY a);

DROP TABLE t_agg_finer;
