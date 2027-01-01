-- Tags: no-parallel-replicas
-- no-parallel-replicas: `force_optimize_projection` fails without the parallel replicas local plan.
-- Random settings limits: query_plan_optimize_lazy_materialization=(1, 1); query_plan_max_limit_for_lazy_materialization=(10, None); optimize_use_projections=(1, 1); use_top_k_dynamic_filtering=(0, 0); max_insert_threads=(1, 1); optimize_on_insert=(1, 1); force_primary_key_reverse_order=(0, 0)
-- Lazily read columns are correct when a projection that stores `_part_offset` of the parent part is read with a condition on `_part_offset`.

DROP TABLE IF EXISTS t_proj;
DROP TABLE IF EXISTS t_proj2;

SET force_optimize_projection = 1;
SET enable_multiple_prewhere_read_steps = 1;

-- `_part_offset` both filtered and selected.
CREATE TABLE t_proj (a Int32, b Int32, PROJECTION p (SELECT a, b, _part_offset ORDER BY b))
ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1024, min_bytes_for_wide_part = 0;
INSERT INTO t_proj SELECT number, (number * 7919) % 10000 FROM numbers(10000);
OPTIMIZE TABLE t_proj FINAL;
SELECT _part_offset, a, b FROM t_proj WHERE b < 500 AND _part_offset % 2 = 1 ORDER BY _part_offset LIMIT 3;

-- The same with two parts.
CREATE TABLE t_proj2 (a Int32, b Int32, PROJECTION p (SELECT a, b, _part_offset ORDER BY b))
ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1024, min_bytes_for_wide_part = 0;
SYSTEM STOP MERGES t_proj2;
INSERT INTO t_proj2 SELECT number, (number * 7919) % 10000 FROM numbers(5000);
INSERT INTO t_proj2 SELECT number, (number * 7919) % 10000 FROM numbers(5000, 5000);
SELECT _part_offset, a, b FROM t_proj2 WHERE b < 500 AND _part_offset % 2 = 1 ORDER BY _part_offset, b LIMIT 4;
SELECT _part_offset, a, b FROM t_proj2 WHERE b < 500 AND _part_offset % 2 = 1 ORDER BY b LIMIT 3;

-- `_part_offset` only filtered.
SELECT a, b FROM t_proj2 WHERE b < 500 AND _part_offset % 2 = 1 ORDER BY b LIMIT 3;

-- `_part_offset` is the condition of a `PREWHERE` step, or is used by two steps.
SELECT a, b FROM t_proj WHERE _part_offset AND b < 500 ORDER BY b LIMIT 3;
SELECT a, b FROM t_proj PREWHERE _part_offset % 2 = 1 AND b + _part_offset > 5000 ORDER BY b LIMIT 3;

-- All of them use lazy materialization.
SELECT count() FROM (EXPLAIN SELECT _part_offset, a, b FROM t_proj WHERE b < 500 AND _part_offset % 2 = 1 ORDER BY _part_offset LIMIT 3) WHERE explain ILIKE '%LazilyReadFromMergeTree%';
SELECT count() FROM (EXPLAIN SELECT _part_offset, a, b FROM t_proj2 WHERE b < 500 AND _part_offset % 2 = 1 ORDER BY _part_offset, b LIMIT 4) WHERE explain ILIKE '%LazilyReadFromMergeTree%';
SELECT count() FROM (EXPLAIN SELECT _part_offset, a, b FROM t_proj2 WHERE b < 500 AND _part_offset % 2 = 1 ORDER BY b LIMIT 3) WHERE explain ILIKE '%LazilyReadFromMergeTree%';
SELECT count() FROM (EXPLAIN SELECT a, b FROM t_proj2 WHERE b < 500 AND _part_offset % 2 = 1 ORDER BY b LIMIT 3) WHERE explain ILIKE '%LazilyReadFromMergeTree%';
SELECT count() FROM (EXPLAIN SELECT a, b FROM t_proj WHERE _part_offset AND b < 500 ORDER BY b LIMIT 3) WHERE explain ILIKE '%LazilyReadFromMergeTree%';
SELECT count() FROM (EXPLAIN SELECT a, b FROM t_proj PREWHERE _part_offset % 2 = 1 AND b + _part_offset > 5000 ORDER BY b LIMIT 3) WHERE explain ILIKE '%LazilyReadFromMergeTree%';

DROP TABLE t_proj;
DROP TABLE t_proj2;
