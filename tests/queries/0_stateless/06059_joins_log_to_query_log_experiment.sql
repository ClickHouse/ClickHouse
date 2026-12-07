-- With `log_joins` and `log_joins_to_query_log` both enabled, the `joins` column of `system.query_log`
-- has the same joins as `system.joins_log`.

SET enable_analyzer = 1;
SET log_queries = 1;
SET log_joins = 1;
SET log_joins_to_query_log = 1;
SET query_plan_join_swap_table = 0;
SET enable_join_runtime_filters = 0;
-- With parallel replicas every replica logs the join for the part of the probe side it read.
SET enable_parallel_replicas = 0;

SELECT count()
FROM numbers(100) AS a
INNER JOIN numbers(10) AS b ON a.number = b.number
LEFT JOIN numbers(5) AS c ON a.number = c.number
SETTINGS join_algorithm = 'hash', log_comment = '06059_both';

SELECT count() FROM numbers(100) AS a INNER JOIN numbers(10) AS b ON a.number = b.number
SETTINGS join_algorithm = 'hash', log_joins_to_query_log = 0, log_comment = '06059_joins_log_only';

SYSTEM FLUSH LOGS query_log, joins_log;

SELECT q.log_comment, length(q.joins),
    arraySort(arrayMap(x -> (x.plan_step, x.algorithm, x.kind, x.build_rows, x.probe_rows, x.output_rows), q.joins)) = j.joins
FROM system.query_log AS q
LEFT JOIN
(
    SELECT query_id, arraySort(groupArray((plan_step, algorithm, kind, build_rows, probe_rows, output_rows))) AS joins
    FROM system.joins_log
    WHERE event_date >= yesterday()
    GROUP BY query_id
) AS j ON q.query_id = j.query_id
WHERE q.current_database = currentDatabase() AND q.event_date >= yesterday() AND q.type = 'QueryFinish'
    AND q.log_comment LIKE '06059_%'
ORDER BY q.log_comment;
