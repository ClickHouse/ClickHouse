-- Tags: stateful, long

SET use_uncompressed_cache=0;

-- `apply_string_filters_during_scan` materializes the values that do not match a substring condition
-- of PREWHERE as empty strings, so the in-memory size of the read block, which the estimation is based on,
-- becomes much smaller than the amount of data actually read from disk.
SET apply_string_filters_during_scan=0;

-- The columns cache serves repeated reads from memory, which lowers `ReadCompressedBytes` below the
-- estimate for every query after the first one.
SET use_columns_cache=0;

-- The query condition cache keeps the granules that previous runs of the same query filtered out, so repeated runs
-- read fewer and more scattered granules and `ReadCompressedBytes` moves away from the estimate.
SET use_query_condition_cache=0;

-- `test.hits` lives on a `web` disk (S3) behind a local filesystem cache. With the randomized
-- `enable_filesystem_cache=0` every query of this test downloads the whole table from S3 again, and when
-- the S3 throughput drops the full scans become slow enough to be killed by `max_estimated_execution_time`.
-- The filesystem cache sits below the compressed read buffers, so it does not change `ReadCompressedBytes`.
SET enable_filesystem_cache=1, read_from_filesystem_cache_if_exists_otherwise_bypass_cache=0;

SET enable_parallel_replicas=1, automatic_parallel_replicas_mode=2, parallel_replicas_local_plan=1, parallel_replicas_index_analysis_only_on_coordinator=1,
    parallel_replicas_for_non_replicated_merge_tree=1, max_parallel_replicas=3, cluster_for_parallel_replicas='parallel_replicas';

-- Reading of aggregation states from disk will affect `ReadCompressedBytes`
SET max_bytes_before_external_group_by=0, max_bytes_ratio_before_external_group_by=0;

-- External sort spills data to disk and reads it back, which inflates `ReadCompressedBytes`
-- and breaks the estimation accuracy check. Keep sorting fully in-memory.
SET max_bytes_before_external_sort=0, max_bytes_ratio_before_external_sort=0;

-- Override randomized max_threads to avoid timeout on slow builds (ASan)
SET max_threads=0;

-- query_23 does SELECT * with ORDER BY on the full hits table, which needs significant
-- memory for in-memory sorting. CI environments have a ~4.66 GiB limit that is too tight
-- when external sort is disabled. Remove the memory cap since this test measures byte
-- estimation accuracy, not memory consumption.
SET max_memory_usage=0;

-- settings override: while the total amount of data to be read is small (in order of 100KB), with different settings we may wastefully overread much more data
SELECT COUNT(*) FROM test.hits WHERE AdvEngineID <> 0 FORMAT Null SETTINGS log_comment='query_1',
  remote_filesystem_read_method='threadpool', allow_prefetched_read_pool_for_remote_filesystem=1, filesystem_prefetch_step_marks=0, filesystem_prefetch_step_bytes='100Mi', use_query_condition_cache=0;

-- Unsupported at the moment, refer to comments in `RuntimeDataflowStatisticsCacheUpdater::recordAggregationStateSizes`
-- SELECT COUNT(DISTINCT SearchPhrase) FROM test.hits FORMAT Null SETTINGS log_comment='query_5';

-- With smaller block sizes we can get slightly lower estimations and it will send us over the threshold. Instead of relaxing the check for all queries I prefer to specify the block size here.
SELECT MobilePhoneModel, COUNT(DISTINCT UserID) AS u FROM test.hits WHERE MobilePhoneModel <> '' GROUP BY MobilePhoneModel ORDER BY u DESC LIMIT 10 FORMAT Null SETTINGS log_comment='query_10', max_block_size=65409;

-- With smaller block sizes we can get slightly lower estimations and it will send us over the threshold. Instead of relaxing the check for all queries I prefer to specify the block size here.
SELECT SearchPhrase, COUNT(*) AS c FROM test.hits WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10 FORMAT Null SETTINGS log_comment='query_12', max_block_size=65409;

SELECT UserID, COUNT(*) FROM test.hits GROUP BY UserID ORDER BY COUNT(*) DESC LIMIT 10 FORMAT Null SETTINGS log_comment='query_15';

SELECT COUNT(*) FROM test.hits WHERE URL LIKE '%google%' FORMAT Null SETTINGS log_comment='query_20';

SELECT SearchPhrase, MIN(URL), COUNT(*) AS c FROM test.hits WHERE URL LIKE '%google%' AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10 FORMAT Null SETTINGS log_comment='query_21';

SELECT SearchPhrase, MIN(URL), MIN(Title), COUNT(*) AS c, COUNT(DISTINCT UserID) FROM test.hits WHERE Title LIKE '%Google%' AND URL NOT LIKE '%.google.%' AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10 FORMAT Null SETTINGS log_comment='query_22';

-- Plan-based parallel replicas keep a read taken by Top-K dynamic filtering local, so automatic parallel replicas
-- collect no statistics for it: https://github.com/ClickHouse/ClickHouse/issues/131858
SELECT * FROM test.hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10 FORMAT Null SETTINGS log_comment='query_23', parallel_replicas_plan_based=0;

SELECT REGEXP_REPLACE(Referer, '^https?://(?:www\.)?([^/]+)/.*$', '\1') AS k, AVG(length(Referer)) AS l, COUNT(*) AS c, MIN(Referer) FROM test.hits WHERE Referer <> '' GROUP BY k HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25 FORMAT Null SETTINGS log_comment='query_28';

SELECT 1, URL, COUNT(*) AS c FROM test.hits GROUP BY 1, URL ORDER BY c DESC LIMIT 10 FORMAT Null SETTINGS log_comment='query_34';

-- For some reason, with smaller block sizes `ReadCompressedBytes` shows twice the size of `CounterID` column for query_43
SET max_block_size=65409;

-- Just checking that statistics are collected with read in order
SELECT CounterID from test.hits ORDER BY CounterID DESC FORMAT Null SETTINGS optimize_read_in_order=1, log_comment='query_43';

SET enable_parallel_replicas=0, automatic_parallel_replicas_mode=0;

SYSTEM FLUSH LOGS query_log;

-- Just checking that the estimation is not too far off
SELECT format('{} {} {}', log_comment, compressed_bytes, statistics_input_bytes)
FROM (
    SELECT
        log_comment,
        ProfileEvents['ReadCompressedBytes'] compressed_bytes,
        ProfileEvents['RuntimeDataflowStatisticsInputBytes'] statistics_input_bytes
    FROM system.query_log
    WHERE (event_date >= yesterday()) AND (event_time >= NOW() - INTERVAL '10 MINUTES') AND (current_database = currentDatabase()) AND (log_comment LIKE 'query_%') AND (type = 'QueryFinish')
    ORDER BY event_time_microseconds
)
WHERE greatest(compressed_bytes, statistics_input_bytes) / least(compressed_bytes, statistics_input_bytes) > 2;

