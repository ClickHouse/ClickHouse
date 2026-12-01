-- Tags: stateful, long
-- With unused columns kept, automatic parallel replicas cannot match the plan of the `IN` query and collects no statistics: https://github.com/ClickHouse/ClickHouse/issues/135515
-- Random settings limits: query_plan_remove_unused_columns=(1, 1)

-- Pin (randomized in CI): a spilled `IN` set keeps no explicit elements, so the index analysis
-- and key lookups by the set that this test checks do not happen.
SET max_bytes_before_external_set = 0;

-- To avoid too slow test execution
set remote_filesystem_read_method='threadpool', allow_prefetched_read_pool_for_remote_filesystem=1, filesystem_prefetch_step_marks=0, filesystem_prefetch_step_bytes='100Mi';

-- `test.hits` lives on a `web` disk (S3) behind a local filesystem cache. With the randomized
-- `enable_filesystem_cache=0` every query of this test downloads the whole table from S3 again, and when
-- the S3 throughput drops the full scans become slow enough to be killed by `max_estimated_execution_time`.
-- The filesystem cache sits below the compressed read buffers, so it does not change `ReadCompressedBytes`.
SET enable_filesystem_cache=1, read_from_filesystem_cache_if_exists_otherwise_bypass_cache=0;

SET enable_parallel_replicas=1, automatic_parallel_replicas_mode=2, parallel_replicas_local_plan=1, parallel_replicas_index_analysis_only_on_coordinator=1,
    parallel_replicas_for_non_replicated_merge_tree=1, max_parallel_replicas=3, cluster_for_parallel_replicas='parallel_replicas';

-- External aggregation is not supported as of now
SET max_bytes_before_external_group_by=0, max_bytes_ratio_before_external_group_by=0;

-- The test compares `ReadCompressedBytes` between the subquery run standalone vs. embedded.
-- With the uncompressed cache, the embedded subquery may read from cache (no compressed reads),
-- while the standalone run reads from disk, making the subtraction invalid.
SET use_uncompressed_cache=0;

-- `apply_string_filters_during_scan` materializes the values that do not match a substring condition
-- of PREWHERE as empty strings, so the in-memory size of the read block, which the estimation is based on,
-- becomes much smaller than the amount of data actually read from disk.
SET apply_string_filters_during_scan=0;

SET use_query_condition_cache=0;

-- The columns cache serves repeated reads from memory, which lowers `ReadCompressedBytes` below the
-- estimate for every query after the first one.
SET use_columns_cache=0;

create table t(a UInt64) engine=MergeTree order by a;
insert into t select number from numbers_mt(1e6);

SELECT a % 10000 FROM t FORMAT Null SETTINGS log_comment='03801_autopr_input_bytes_estimation_query_with_subqueries_query_0';

-- `CounterID` is part of the PK
SELECT EventTime, CounterID, URL, Referer FROM test.hits WHERE CounterID IN (SELECT a % 10000 FROM t) FORMAT Null SETTINGS log_comment='03801_autopr_input_bytes_estimation_query_with_subqueries_query_1';
-- `WatchID` is not
SELECT EventTime, CounterID, URL, Referer FROM test.hits WHERE WatchID IN (SELECT a % 10000 FROM t) FORMAT Null SETTINGS log_comment='03801_autopr_input_bytes_estimation_query_with_subqueries_query_2';

SET enable_parallel_replicas=0, automatic_parallel_replicas_mode=0;

SYSTEM FLUSH LOGS query_log;

-- Just checking that the estimation is not too far off
--
-- We subtract the compressed bytes of the subquery because it cannot be executed with parallel replicas in the current infrastructure,
-- so the "parallelizable" part of the query is only the main query itself, thus AutoPR heuristic should use only its estimation.
WITH (
    SELECT
        ProfileEvents['ReadCompressedBytes']
    FROM system.query_log
    WHERE (event_date >= yesterday()) AND (event_time >= NOW() - INTERVAL '15 MINUTES') AND (current_database = currentDatabase()) AND (log_comment = '03801_autopr_input_bytes_estimation_query_with_subqueries_query_0') AND (type = 'QueryFinish')
    ORDER BY event_time_microseconds
) AS compressed_bytes_subquery
SELECT format('{} {} {}', log_comment, compressed_bytes, statistics_input_bytes)
FROM (
    SELECT
        log_comment,
        ProfileEvents['ReadCompressedBytes'] - compressed_bytes_subquery AS compressed_bytes,
        ProfileEvents['RuntimeDataflowStatisticsInputBytes']::Int64 statistics_input_bytes
    FROM system.query_log
    WHERE (event_date >= yesterday()) AND (event_time >= NOW() - INTERVAL '15 MINUTES') AND (current_database = currentDatabase()) AND (match(log_comment, '03801_autopr_input_bytes_estimation_query_with_subqueries_query_[12]')) AND (type = 'QueryFinish')
    ORDER BY event_time_microseconds
)
WHERE greatest(compressed_bytes, statistics_input_bytes) / least(compressed_bytes, statistics_input_bytes) > 2;
