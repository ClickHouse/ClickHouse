-- Tags: no-fasttest, no-parallel-replicas
-- no-fasttest: 'countmin' sketches need a 3rd party library

-- `countmin` statistics hash the bytes of a float, so `-0` must not be counted apart from `0`.

DROP TABLE IF EXISTS t_signed_zero_countmin;

-- The statistics settings are randomized in CI.
SET allow_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET use_statistics = 1;
SET min_marks_per_part_to_load_statistics = 0;
SET explain_query_plan_default = 'legacy';
SET distributed_plan_execute_locally = 1;
SET distributed_plan_fallback_to_local_execution = 0;
SET param__internal_cascades_cluster_node_count = 1;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;

CREATE TABLE t_signed_zero_countmin (f Float64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = 'countmin';
INSERT INTO t_signed_zero_countmin SELECT toFloat64('-0') FROM numbers(10000);

SELECT countIf(f = 0), countIf(f = toFloat64('-0')) FROM t_signed_zero_countmin;

SELECT 'f = 0:', countIf(explain LIKE '%Filter%(rows: ~10000.0,%') FROM (
    EXPLAIN estimates = 1 SELECT f FROM t_signed_zero_countmin WHERE f = 0
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1
) SETTINGS make_distributed_plan = 0, enable_cascades_optimizer = 0;

SELECT 'f = -0:', countIf(explain LIKE '%Filter%(rows: ~10000.0,%') FROM (
    EXPLAIN estimates = 1 SELECT f FROM t_signed_zero_countmin WHERE f = toFloat64('-0')
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1
) SETTINGS make_distributed_plan = 0, enable_cascades_optimizer = 0;

DROP TABLE t_signed_zero_countmin;

CREATE TABLE t_signed_zero_countmin (f BFloat16)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = 'countmin';
INSERT INTO t_signed_zero_countmin SELECT toBFloat16('-0') FROM numbers(10000);

SELECT 'BFloat16 f = 0:', countIf(explain LIKE '%Filter%(rows: ~10000.0,%') FROM (
    EXPLAIN estimates = 1 SELECT f FROM t_signed_zero_countmin WHERE f = 0
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1
) SETTINGS make_distributed_plan = 0, enable_cascades_optimizer = 0;

SELECT 'BFloat16 f = -0:', countIf(explain LIKE '%Filter%(rows: ~10000.0,%') FROM (
    EXPLAIN estimates = 1 SELECT f FROM t_signed_zero_countmin WHERE f = toBFloat16('-0')
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1
) SETTINGS make_distributed_plan = 0, enable_cascades_optimizer = 0;

DROP TABLE t_signed_zero_countmin;
