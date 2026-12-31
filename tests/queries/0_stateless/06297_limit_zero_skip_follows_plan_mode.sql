-- Tags: no-parallel-replicas
-- no-parallel-replicas: make_distributed_plan refuses parallel replicas.

-- The `LIMIT 0` skip of the range analysis follows the planning mode of the plan, not `make_distributed_plan` of the read's context.

-- Pin (randomized in CI): a preferred projection needs the ranges, so it turns off the `LIMIT 0` skip this test checks.
SET prefer_optimize_projection = 0;

DROP TABLE IF EXISTS t;
CREATE TABLE t (k UInt64, flag UInt8) ENGINE = MergeTree ORDER BY (k, flag) SETTINGS index_granularity = 64;
INSERT INTO t SELECT intDiv(number, 1000), number % 2 FROM numbers(100000);

-- { echoOn }

SELECT k FROM (SELECT k FROM t WHERE flag LIMIT 0 SETTINGS make_distributed_plan = 1) SETTINGS max_rows_to_read = 10;
SELECT count(), sum(parts), sum(rows), sum(marks) FROM (EXPLAIN ESTIMATE SELECT k FROM (SELECT k FROM t WHERE flag LIMIT 0 SETTINGS make_distributed_plan = 1));
SELECT k FROM t WHERE flag LIMIT 0 SETTINGS make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0, max_rows_to_read = 10; -- { serverError TOO_MANY_ROWS }
SELECT k FROM (SELECT k FROM t WHERE flag LIMIT 0 SETTINGS make_distributed_plan = 0) SETTINGS make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0, max_rows_to_read = 10; -- { serverError TOO_MANY_ROWS }

-- { echoOff }

DROP TABLE t;
