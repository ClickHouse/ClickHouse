SET query_plan_convert_distinct_to_aggregation = 0;

-- The writers of the spilled runs and the processors of intermediate merges leave the pipeline when they
-- finish. Their profiles are logged when they leave, and those of the other processors when the query ends:
-- the rows written to temporary files are all read back, and a query that fails after writing its runs has
-- logged the writers, and logs the other processors with its exception.
SET max_threads = 1, max_block_size = 1024, max_untracked_memory = 0, log_processors_profiles = 1, log_queries = 1;
SET max_bytes_before_external_sort = 1, max_bytes_ratio_before_external_sort = 0;
SET max_bytes_before_external_distinct = 1, max_bytes_ratio_before_external_distinct = 0;
SET allow_preliminary_distinct_abandoning = 0, optimize_distinct_in_order = 0, query_plan_remove_redundant_sorting = 0;

SELECT count(), sum(k) FROM (SELECT number AS k FROM numbers(8192) ORDER BY cityHash64(k))
SETTINGS max_external_merge_fan_in = 0, log_comment = 'sort_0';
SELECT count(), sum(k) FROM (SELECT number AS k FROM numbers(8192) ORDER BY cityHash64(k))
SETTINGS max_external_merge_fan_in = 2, log_comment = 'sort_2';
SELECT count(), sum(k) FROM (SELECT DISTINCT number AS k FROM numbers(8192))
SETTINGS max_external_merge_fan_in = 0, log_comment = 'distinct_0';
SELECT count(), sum(k) FROM (SELECT DISTINCT number AS k FROM numbers(8192))
SETTINGS max_external_merge_fan_in = 2, log_comment = 'distinct_2';
SELECT throwIf(k = 4096) FROM (SELECT number AS k FROM numbers(8192) ORDER BY cityHash64(k))
SETTINGS log_comment = 'sort_fail' FORMAT Null; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SYSTEM FLUSH LOGS query_log, processors_profile_log;

-- Without intermediate merges, the runs hold every row once; intermediate merges write rows again. Every file is
-- read completely, and each processor has one profile.
-- Both checks read only the profiles logged since the test started: the log holds millions of rows on a CI server.
SELECT log_comment, written = 8192, written = read, profiles = processors
FROM
(
    SELECT
        q.log_comment AS log_comment,
        sumIf(p.input_rows, p.name = 'BufferingToFileSink') AS written,
        sumIf(p.output_rows, p.name = 'BufferingFromFileSource') AS read,
        count() AS profiles,
        uniqExact(p.processor_uniq_id) AS processors
    FROM system.processors_profile_log AS p
    INNER JOIN system.query_log AS q ON p.query_id = q.query_id
    WHERE q.event_date >= yesterday() AND q.current_database = currentDatabase() AND q.type = 'QueryFinish'
        AND q.log_comment IN ('sort_0', 'sort_2', 'distinct_0', 'distinct_2')
        AND p.event_date >= yesterday()
        AND p.event_time >= (SELECT min(query_start_time) FROM system.query_log WHERE event_date >= yesterday() AND current_database = currentDatabase())
    GROUP BY q.log_comment
)
ORDER BY log_comment;

-- The failed query logs the writers of its runs too. They left before the query failed, so they lack the exception
-- that the profiles logged at the end of the query have.
SELECT q.log_comment, countIf(p.name = 'BufferingToFileSink') > 0, countIf(p.exception_code != 0) > 0
FROM system.processors_profile_log AS p
INNER JOIN system.query_log AS q ON p.query_id = q.query_id
WHERE q.event_date >= yesterday() AND q.current_database = currentDatabase() AND q.type = 'ExceptionWhileProcessing'
    AND q.log_comment = 'sort_fail'
    AND p.event_date >= yesterday()
    AND p.event_time >= (SELECT min(query_start_time) FROM system.query_log WHERE event_date >= yesterday() AND current_database = currentDatabase())
GROUP BY q.log_comment;
