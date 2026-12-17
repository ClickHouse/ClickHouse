-- Tags: no-fasttest, no-parallel
-- - no-fasttest -- needs S3
-- - no-parallel -- clears the text index caches of the server

-- The look-ahead of the prefetched read pool goes down the text index caches as far as they reach: with the header
-- cached it starts the dictionary blocks of the tokens missing in the tokens cache, with the token infos cached their postings.

SET enable_parallel_replicas = 0, max_rows_to_read = 0;
-- Otherwise `count` is answered from the text index alone, without the analysis on data read.
SET query_plan_optimize_count_from_text_index = 0;
SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, use_query_condition_cache = 0, query_plan_direct_read_from_text_index = 1;
SET use_skip_indexes_prefetch = 1, text_index_max_parallel_token_reads = 3, filesystem_prefetches_limit = 0;
SET remote_filesystem_read_method = 'threadpool', remote_filesystem_read_prefetch = 1, use_reader_executor = 0;
SET allow_prefetched_read_pool_for_remote_filesystem = 1, use_indexes_refiner_in_read_pools = 0, max_threads = 2;
SET filesystem_prefetch_max_memory_usage = '1Gi', filesystem_prefetch_step_marks = 0, filesystem_prefetch_step_bytes = 0;
SET filesystem_prefetch_min_bytes_for_single_read_task = 1;
SET use_page_cache_for_disks_without_file_cache = 0, use_page_cache_for_object_storage = 0, use_uncompressed_cache = 0;
SET use_text_index_header_cache = 1, use_text_index_tokens_cache = 1, use_text_index_postings_cache = 1;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

DROP TABLE IF EXISTS t_text_prefetch_levels;

CREATE TABLE t_text_prefetch_levels
(
    id UInt64,
    message String,
    INDEX idx(message) TYPE text(tokenizer = splitByNonAlpha, posting_list_block_size = 1024)
)
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 's3_no_cache', index_granularity = 128, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

SYSTEM STOP MERGES t_text_prefetch_levels;

INSERT INTO t_text_prefetch_levels SELECT number, concat('tok', toString(number % 100)) FROM numbers(0, 1000);
INSERT INTO t_text_prefetch_levels SELECT number, concat('tok', toString(number % 100)) FROM numbers(1000, 1000);
INSERT INTO t_text_prefetch_levels SELECT number, concat('tok', toString(number % 100)) FROM numbers(2000, 1000);
INSERT INTO t_text_prefetch_levels SELECT number, concat('tok', toString(number % 100)) FROM numbers(3000, 1000);
INSERT INTO t_text_prefetch_levels SELECT number, concat('tok', toString(number % 100)) FROM numbers(4000, 1000);
INSERT INTO t_text_prefetch_levels SELECT number, concat('tok', toString(number % 100)) FROM numbers(5000, 1000);

-- Warms all caches.
SELECT count() FROM t_text_prefetch_levels WHERE hasToken(message, 'tok7') SETTINGS log_comment = '06159_warming';

SYSTEM CLEAR TEXT INDEX TOKENS CACHE;
SYSTEM CLEAR TEXT INDEX POSTINGS CACHE;
SELECT count() FROM t_text_prefetch_levels WHERE hasToken(message, 'tok7') SETTINGS log_comment = '06159_header';

SYSTEM CLEAR TEXT INDEX POSTINGS CACHE;
SELECT count() FROM t_text_prefetch_levels WHERE hasToken(message, 'tok7') SETTINGS log_comment = '06159_tokens';

SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    ProfileEvents['TextIndexDictionaryPrefetches'] > 0,
    ProfileEvents['TextIndexPostingsPrefetches'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06159_header', '06159_tokens')
ORDER BY log_comment;

DROP TABLE t_text_prefetch_levels;
