-- `basic` statistics count the default rows of a float column by bits, so `-0` is not counted,
-- but `f = 0` matches it. The equality estimate must not use that count.

DROP TABLE IF EXISTS t_signed_zero_stats;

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

CREATE TABLE t_signed_zero_stats (f Float64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_signed_zero_stats SELECT if(number % 2, 1, toFloat64('-0')) FROM numbers(10000);

SELECT countIf(f = 0), countIf(f = toFloat64('-0')) FROM t_signed_zero_stats;

SELECT countIf(explain LIKE '%Filter%(rows: ~5000.0,%') FROM (
    EXPLAIN estimates = 1 SELECT f FROM t_signed_zero_stats WHERE f = 0
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1
) SETTINGS make_distributed_plan = 0, enable_cascades_optimizer = 0;

SELECT countIf(explain LIKE '%Filter%(rows: ~5000.0,%') FROM (
    EXPLAIN estimates = 1 SELECT f FROM t_signed_zero_stats WHERE f = toFloat64('-0')
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1
) SETTINGS make_distributed_plan = 0, enable_cascades_optimizer = 0;

SELECT countIf(explain LIKE '%Filter%(rows: ~5000.0,%') FROM (
    EXPLAIN estimates = 1 SELECT f FROM t_signed_zero_stats WHERE f = 1
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1
) SETTINGS make_distributed_plan = 0, enable_cascades_optimizer = 0;

DROP TABLE t_signed_zero_stats;
