-- `basic` statistics count the default rows of a float column by bits, so `-0` is not counted,
-- but `f = 0` matches it. The equality estimate must not use that count.

DROP TABLE IF EXISTS t_signed_zero_stats;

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

CREATE TABLE t_signed_zero_stats (f Float64, t Tuple(Float64, Float64))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_signed_zero_stats SELECT if(number % 2, 1, toFloat64('-0')) AS x, (x, x) FROM numbers(10000);

SELECT countIf(f = 0), countIf(f = toFloat64('-0')), countIf(t = (0., 0.)) FROM t_signed_zero_stats;

-- 10000 rows with 2 distinct values: every equality is estimated at 5000 rows, as `f = 1` is.
SELECT 'f = 0:', countIf(explain LIKE '%Filter%(rows: ~5000.0,%') FROM (
    EXPLAIN estimates = 1 SELECT f FROM t_signed_zero_stats WHERE f = 0
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1
) SETTINGS make_distributed_plan = 0, enable_cascades_optimizer = 0;

SELECT 'f = -0:', countIf(explain LIKE '%Filter%(rows: ~5000.0,%') FROM (
    EXPLAIN estimates = 1 SELECT f FROM t_signed_zero_stats WHERE f = toFloat64('-0')
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1
) SETTINGS make_distributed_plan = 0, enable_cascades_optimizer = 0;

SELECT 'f = 1:', countIf(explain LIKE '%Filter%(rows: ~5000.0,%') FROM (
    EXPLAIN estimates = 1 SELECT f FROM t_signed_zero_stats WHERE f = 1
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1
) SETTINGS make_distributed_plan = 0, enable_cascades_optimizer = 0;

-- A tuple has no distinct count, so both equalities get the same default estimate.
SELECT 't = (0, 0):', countIf(explain LIKE '%Filter%(rows: ~100.0,%') FROM (
    EXPLAIN estimates = 1 SELECT t FROM t_signed_zero_stats WHERE t = (0., 0.)
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1
) SETTINGS make_distributed_plan = 0, enable_cascades_optimizer = 0;

SELECT 't = (1, 1):', countIf(explain LIKE '%Filter%(rows: ~100.0,%') FROM (
    EXPLAIN estimates = 1 SELECT t FROM t_signed_zero_stats WHERE t = (1., 1.)
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1
) SETTINGS make_distributed_plan = 0, enable_cascades_optimizer = 0;

DROP TABLE t_signed_zero_stats;

-- Both zeros are counted as the default value: 1000 rows of `-0` and 1000 rows of `0` among 8000 other values.
CREATE TABLE t_signed_zero_stats (f Float64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_signed_zero_stats SELECT multiIf(number % 10 = 0, toFloat64('-0'), number % 10 = 1, 0, number) FROM numbers(10000);

SELECT 'mixed f = 0:', countIf(explain LIKE '%Filter%(rows: ~2000.0,%') FROM (
    EXPLAIN estimates = 1 SELECT f FROM t_signed_zero_stats WHERE f = 0
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1
) SETTINGS make_distributed_plan = 0, enable_cascades_optimizer = 0;

SELECT 'mixed f = -0:', countIf(explain LIKE '%Filter%(rows: ~2000.0,%') FROM (
    EXPLAIN estimates = 1 SELECT f FROM t_signed_zero_stats WHERE f = toFloat64('-0')
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1
) SETTINGS make_distributed_plan = 0, enable_cascades_optimizer = 0;

DROP TABLE t_signed_zero_stats;

-- A `LowCardinality` column counts both zeros as well.
SET allow_suspicious_low_cardinality_types = 1;
CREATE TABLE t_signed_zero_stats (f LowCardinality(Float64))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_signed_zero_stats SELECT multiIf(number % 10 = 0, toFloat64('-0'), number % 10 = 1, 0, number) FROM numbers(10000);

SELECT 'low cardinality f = 0:', countIf(explain LIKE '%Filter%(rows: ~2000.0,%') FROM (
    EXPLAIN estimates = 1 SELECT f FROM t_signed_zero_stats WHERE f = 0
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1
) SETTINGS make_distributed_plan = 0, enable_cascades_optimizer = 0;

SELECT 'low cardinality f = -0:', countIf(explain LIKE '%Filter%(rows: ~2000.0,%') FROM (
    EXPLAIN estimates = 1 SELECT f FROM t_signed_zero_stats WHERE f = toFloat64('-0')
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1
) SETTINGS make_distributed_plan = 0, enable_cascades_optimizer = 0;

DROP TABLE t_signed_zero_stats;
