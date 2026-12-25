-- A text index reader prefetches at most `text_index_max_parallel_token_reads` large posting lists of a part, and none with 0 and 1.

SET enable_parallel_replicas = 0, max_rows_to_read = 0;
-- Otherwise `count` is answered from the text index alone, without the analysis on data read.
SET query_plan_optimize_count_from_text_index = 0;
SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, use_query_condition_cache = 0, query_plan_direct_read_from_text_index = 1;
SET use_skip_indexes_prefetch = 1, filesystem_prefetches_limit = 0;
-- The index is prefetched both on a local and on a remote disk.
SET local_filesystem_read_method = 'pread_threadpool', local_filesystem_read_prefetch = 1;
SET remote_filesystem_read_method = 'threadpool', remote_filesystem_read_prefetch = 1, use_reader_executor = 0;
SET allow_prefetched_read_pool_for_local_filesystem = 0, allow_prefetched_read_pool_for_remote_filesystem = 0, max_threads = 1;
-- A list in the postings cache is not prefetched: with 0 the cache belongs to the query.
SET use_text_index_postings_cache = 0;
SET text_index_hint_max_selectivity = 1;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

DROP TABLE IF EXISTS t_text_prefetch_parallel;

CREATE TABLE t_text_prefetch_parallel
(
    id UInt64,
    message String,
    INDEX idx(message) TYPE text(tokenizer = splitByNonAlpha, posting_list_block_size = 1024, posting_list_codec = 'bitpacking')
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1024, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

-- 10 tokens of 5000 rows each: posting lists of several segments, which the analysis leaves to the reader.
INSERT INTO t_text_prefetch_parallel SELECT number, concat('tok', toString(number % 10)) FROM numbers(50000);
OPTIMIZE TABLE t_text_prefetch_parallel FINAL;

SELECT count() FROM t_text_prefetch_parallel WHERE hasAnyTokens(message, ['tok0', 'tok1', 'tok2', 'tok3', 'tok4'])
SETTINGS text_index_max_parallel_token_reads = 0, log_comment = '06442_window_0';
SELECT count() FROM t_text_prefetch_parallel WHERE hasAnyTokens(message, ['tok0', 'tok1', 'tok2', 'tok3', 'tok4'])
SETTINGS text_index_max_parallel_token_reads = 1, log_comment = '06442_window_1';
SELECT count() FROM t_text_prefetch_parallel WHERE hasAnyTokens(message, ['tok0', 'tok1', 'tok2', 'tok3', 'tok4'])
SETTINGS text_index_max_parallel_token_reads = 3, log_comment = '06442_window_3';
SELECT count() FROM t_text_prefetch_parallel WHERE hasAnyTokens(message, ['tok0', 'tok1', 'tok2', 'tok3', 'tok4'])
SETTINGS text_index_max_parallel_token_reads = 8, log_comment = '06442_window_8';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['TextIndexPostingsPrefetches']
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06442_window_%'
ORDER BY log_comment;

DROP TABLE t_text_prefetch_parallel;
