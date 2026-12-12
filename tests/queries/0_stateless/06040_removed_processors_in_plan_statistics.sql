-- Tags: no-old-analyzer
-- no-old-analyzer: the old analyzer does not capture plans.

-- A sort that spills removes the writer of each run from the pipeline once the run is on disk. The
-- statistics of the logged plan, which `EXPLAIN ANALYZE` shares, still count the removed processors:
-- the sort reports as many processors as the processors profile log has for it.
SET max_threads = 1, max_block_size = 1024, max_bytes_before_external_sort = 1, max_bytes_ratio_before_external_sort = 0;
SET query_plan_remove_redundant_sorting = 0, enable_parallel_replicas = 0;
SET log_queries = 1, log_query_plans = 1, log_processors_profiles = 1;

SELECT count(), sum(k) FROM (SELECT number AS k FROM numbers(8192) ORDER BY cityHash64(k))
SETTINGS log_comment = '06040_sort' FORMAT Null;

SYSTEM FLUSH LOGS query_log, processors_profile_log;

SELECT plan_processors = logged_processors, writers > 0
FROM
(
    SELECT
        q.query_id AS query_id,
        node.Statistics.Main.Processors
            + node.Statistics.Sort.ScatterByPartition.Processors
            + node.Statistics.Sort.Sorting.Processors
            + node.Statistics.Sort.MergeSortedStreams.Processors
            + node.Statistics.Sort.FinishSort.Processors AS plan_processors
    FROM system.query_log AS q
    ARRAY JOIN q.query_plan.Nodes AS node
    WHERE q.event_date >= yesterday() AND q.current_database = currentDatabase() AND q.log_comment = '06040_sort'
        AND q.type = 'QueryFinish' AND node.NodeType = 'Sorting'
) AS plan
INNER JOIN
(
    SELECT query_id, countIf(plan_step_name = 'Sorting') AS logged_processors, countIf(name = 'BufferingToFileSink') AS writers
    FROM system.processors_profile_log
    WHERE event_date >= yesterday() AND query_id IN
    (
        SELECT query_id FROM system.query_log
        WHERE event_date >= yesterday() AND current_database = currentDatabase() AND log_comment = '06040_sort'
    )
    GROUP BY query_id
) AS logged USING (query_id);
