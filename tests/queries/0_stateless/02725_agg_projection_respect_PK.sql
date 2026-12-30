-- Tags: no-random-merge-tree-settings, no-parallel-replicas
-- Tag no-parallel-replicas: the test only checks query plans, which parallel replicas change
-- add_minmax_index_for_numeric_columns=0: Would use the index and not the projection that we want to test (id2 = 3)
SET explain_query_plan_default = 'legacy';
SET optimize_use_projections = 1;
-- Pin (randomized in CI): preferring a projection regardless of cost takes `p1`, whose sorting
-- key cannot prune on `c1`, for the filtered query below.
SET prefer_optimize_projection = 0;

DROP TABLE IF EXISTS t0;

CREATE TABLE t0
(
    c1 Int64,
    c2 Int64,
    c3 Int64,
    PROJECTION p1
    (
        SELECT
            c1,
            c2,
            sum(c3)
        GROUP BY
            c2,
            c1
    ) WITH SETTINGS (add_minmax_index_for_numeric_columns = 0)
)
ENGINE = MergeTree ORDER BY (c1, c2) settings min_bytes_for_wide_part = 10485760, min_rows_for_wide_part = 0, add_minmax_index_for_numeric_columns=0;

SET optimize_trivial_insert_select = 1;
INSERT INTO t0 SELECT
    number,
    -number,
    number
FROM numbers_mt(1e5);

set parallel_replicas_local_plan = 1, parallel_replicas_support_projection = 1, optimize_aggregation_in_order = 0;
select trimLeft(*) from (EXPLAIN indexes = 1 SELECT c1, sum(c3) FROM t0 GROUP BY c1) where explain like '%ReadFromMergeTree%';
select trimLeft(*) from (EXPLAIN indexes = 1 SELECT c1, sum(c3) FROM t0 WHERE c1 = 100 GROUP BY c1) where explain like '%Granules%';

DROP TABLE t0;
