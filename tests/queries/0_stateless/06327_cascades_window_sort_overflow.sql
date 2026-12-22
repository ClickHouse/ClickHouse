-- Tags: no-old-analyzer
-- no-old-analyzer: Cascades requires the analyzer.

SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS window_sort_limits;
CREATE TABLE window_sort_limits (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO window_sort_limits SELECT number, 100000 - number FROM numbers(100000);

SET enable_cascades_optimizer = 1;
SET make_distributed_plan = 1;
SET distributed_plan_execute_locally = 1;
SET distributed_plan_fallback_to_local_execution = 0;
SET distributed_plan_workers_num = 4;
SET max_threads = 1;
SET sort_overflow_mode = 'break';

SELECT max(rn) FROM (SELECT row_number() OVER (ORDER BY v) AS rn FROM window_sort_limits)
SETTINGS max_rows_to_sort = 0;

-- BREAK may truncate a plain sort, but a window must see the full input.
SELECT * FROM window_sort_limits ORDER BY v FORMAT Null SETTINGS max_rows_to_sort = 10;
SELECT max(rn) FROM (SELECT row_number() OVER (ORDER BY v) AS rn FROM window_sort_limits)
SETTINGS max_rows_to_sort = 10; -- { serverError TOO_MANY_ROWS_OR_BYTES }

DROP TABLE window_sort_limits;
