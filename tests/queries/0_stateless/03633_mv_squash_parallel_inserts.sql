-- Tags: no-asan, no-tsan, no-msan, no-ubsan, no-sanitize-coverage, no-parallel-replicas, no-flaky-check

SET max_threads=2;
SET max_insert_threads=2;
SET parallel_view_processing=1;
-- Pin off: a ratio above 1.0 adds a ShrinkColumnsTransform to the insert chain,
-- which shows up in the EXPLAIN PIPELINE output below.
SET shrink_over_allocated_columns_min_waste_ratio = 1.0;
-- The free-memory limiters would lower `max_threads` and `max_insert_threads` under load.
SET max_threads_min_free_memory_per_thread = 0;
SET max_insert_threads_min_free_memory_per_thread = 0;

-- { echo }

DROP TABLE IF EXISTS 03633_mv_src;
DROP TABLE IF EXISTS 03633_mv_dst;
DROP VIEW IF EXISTS 03633_mv;
CREATE TABLE 03633_mv_src (key Int) Engine=MergeTree ORDER BY ();
CREATE TABLE 03633_mv_dst (key Int) Engine=MergeTree ORDER BY ();
CREATE MATERIALIZED VIEW 03633_mv TO 03633_mv_dst AS SELECT * FROM 03633_mv_src;

SET deduplicate_blocks_in_dependent_materialized_views=0;
SET materialized_views_squash_parallel_inserts=1;
EXPLAIN PIPELINE INSERT INTO 03633_mv_src SELECT * FROM system.one;

SET deduplicate_blocks_in_dependent_materialized_views=0;
SET materialized_views_squash_parallel_inserts=0;
EXPLAIN PIPELINE INSERT INTO 03633_mv_src SELECT * FROM system.one;

SET deduplicate_blocks_in_dependent_materialized_views=1;
SET materialized_views_squash_parallel_inserts=1;
EXPLAIN PIPELINE INSERT INTO 03633_mv_src SELECT * FROM system.one;

DROP VIEW 03633_mv;
DROP TABLE 03633_mv_src;
DROP TABLE 03633_mv_dst;
