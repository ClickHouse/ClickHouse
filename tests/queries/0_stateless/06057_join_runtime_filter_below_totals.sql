SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET query_plan_join_swap_table = 'false', query_plan_optimize_join_order_randomize = 0;

-- The totals of the probe side are computed from all its rows, not only from those the runtime filter keeps.
SELECT 'inner';
SELECT * FROM (SELECT number % 10 AS k, count() AS c FROM numbers(100) GROUP BY k WITH TOTALS) AS r
INNER JOIN (SELECT number + 1 AS k FROM numbers(1)) AS l ON r.k = l.k ORDER BY ALL;

SELECT 'right';
SELECT * FROM (SELECT number % 10 AS k, count() AS c FROM numbers(100) GROUP BY k WITH TOTALS) AS r
RIGHT JOIN (SELECT number + 1 AS k FROM numbers(1)) AS l ON r.k = l.k ORDER BY ALL;

SELECT 'left semi';
SELECT * FROM (SELECT number % 10 AS k, count() AS c FROM numbers(100) GROUP BY k WITH TOTALS) AS r
LEFT SEMI JOIN (SELECT number + 1 AS k FROM numbers(1)) AS l ON r.k = l.k ORDER BY ALL;

SELECT 'left anti';
SELECT * FROM (SELECT number % 10 AS k, count() AS c FROM numbers(100) GROUP BY k WITH TOTALS) AS r
LEFT ANTI JOIN (SELECT number + 1 AS k FROM numbers(9)) AS l ON r.k = l.k ORDER BY ALL;

SELECT 'user filter';
SELECT * FROM (SELECT number % 10 AS k, count() AS c FROM numbers(100) GROUP BY k WITH TOTALS) AS r
INNER JOIN (SELECT number + 1 AS k FROM numbers(1)) AS l ON r.k = l.k WHERE r.k != 3 ORDER BY ALL;

SELECT 'no pushdown';
SELECT * FROM (SELECT number % 10 AS k, count() AS c FROM numbers(100) GROUP BY k WITH TOTALS) AS r
INNER JOIN (SELECT number + 1 AS k FROM numbers(1)) AS l ON r.k = l.k WHERE r.k != 3 ORDER BY ALL
SETTINGS query_plan_filter_push_down = 0;

SELECT 'runtime filter planned';
SELECT count() > 0 FROM (EXPLAIN SELECT * FROM (SELECT number % 10 AS k, count() AS c FROM numbers(100) GROUP BY k WITH TOTALS) AS r
INNER JOIN (SELECT number + 1 AS k FROM numbers(1)) AS l ON r.k = l.k ORDER BY ALL) WHERE explain LIKE '%BuildRuntimeFilter%';

CREATE TABLE t_rf_totals (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
SYSTEM STOP MERGES t_rf_totals;
INSERT INTO t_rf_totals VALUES (1, 10), (1, 20);
INSERT INTO t_rf_totals VALUES (2, 5);
INSERT INTO t_rf_totals VALUES (1, 30);

SELECT 'index analysis';
SELECT * FROM (SELECT k, count() c FROM t_rf_totals GROUP BY k WITH TOTALS) r
RIGHT JOIN (SELECT k FROM t_rf_totals WHERE k = 1) l ON l.k = r.k ORDER BY ALL
SETTINGS enable_join_runtime_filters_index_analysis = 1, use_skip_indexes_on_data_read = 1;

DROP TABLE t_rf_totals;
