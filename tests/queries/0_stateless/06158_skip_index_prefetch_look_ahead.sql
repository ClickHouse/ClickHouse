-- Tags: no-fasttest
-- - no-fasttest -- needs S3

-- The prefetched read pool requests the beginning of the first skip index of a part before a reading thread starts
-- the task (`use_skip_indexes_prefetch`), for a text index as for a `bloom_filter`. Only with skip indexes on data read.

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

DROP TABLE IF EXISTS t_skip_index_look_ahead;

CREATE TABLE t_skip_index_look_ahead
(
    id UInt64,
    x UInt64,
    message String,
    INDEX idx_text(message) TYPE text(tokenizer = splitByNonAlpha),
    INDEX idx_bloom(x) TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 's3_no_cache', index_granularity = 128, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

SYSTEM STOP MERGES t_skip_index_look_ahead;

INSERT INTO t_skip_index_look_ahead SELECT number, number % 100, concat('tok', toString(number % 100)) FROM numbers(0, 1000);
INSERT INTO t_skip_index_look_ahead SELECT number, number % 100, concat('tok', toString(number % 100)) FROM numbers(1000, 1000);
INSERT INTO t_skip_index_look_ahead SELECT number, number % 100, concat('tok', toString(number % 100)) FROM numbers(2000, 1000);
INSERT INTO t_skip_index_look_ahead SELECT number, number % 100, concat('tok', toString(number % 100)) FROM numbers(3000, 1000);
INSERT INTO t_skip_index_look_ahead SELECT number, number % 100, concat('tok', toString(number % 100)) FROM numbers(4000, 1000);
INSERT INTO t_skip_index_look_ahead SELECT number, number % 100, concat('tok', toString(number % 100)) FROM numbers(5000, 1000);
INSERT INTO t_skip_index_look_ahead SELECT number, number % 100, concat('tok', toString(number % 100)) FROM numbers(6000, 1000);
INSERT INTO t_skip_index_look_ahead SELECT number, number % 100, concat('tok', toString(number % 100)) FROM numbers(7000, 1000);

SELECT count() FROM t_skip_index_look_ahead WHERE hasToken(message, 'tok7') SETTINGS log_comment = '06158_text';
SELECT count() FROM t_skip_index_look_ahead WHERE x = 7 SETTINGS log_comment = '06158_bloom';
SELECT count() FROM t_skip_index_look_ahead WHERE hasToken(message, 'tok8') SETTINGS use_skip_indexes_on_data_read = 0, log_comment = '06158_text_planning';
SELECT count() FROM t_skip_index_look_ahead WHERE x = 8 SETTINGS use_skip_indexes_on_data_read = 0, log_comment = '06158_bloom_planning';
-- No task fits in the memory of the prefetches of the columns: the look-ahead of the indexes does not depend on it.
SELECT count() FROM t_skip_index_look_ahead WHERE x = 6 SETTINGS filesystem_prefetch_max_memory_usage = 1, log_comment = '06158_bloom_no_column_prefetch';
-- The look-ahead may use half of the limit, none of 1: it does not read the header of the text index either.
SELECT count() FROM t_skip_index_look_ahead WHERE hasToken(message, 'tok6')
SETTINGS filesystem_prefetches_limit = 1, use_text_index_header_cache = 0, log_comment = '06158_text_no_look_ahead_share';

SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    ProfileEvents['SkipIndexPrefetches'] > 0,
    ProfileEvents['SkipIndexPrefetches'] + ProfileEvents['TextIndexDictionaryPrefetches'] + ProfileEvents['TextIndexPostingsPrefetches']
        + ProfileEvents['TextIndexPositionsPrefetches'] + ProfileEvents['SkipIndexPrefetchesLimitReached'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06158\\_%'
ORDER BY log_comment;

-- The same results with and without the prefetch.
SELECT
    (SELECT count() FROM t_skip_index_look_ahead WHERE x = 9 SETTINGS use_skip_indexes_prefetch = 1),
    (SELECT count() FROM t_skip_index_look_ahead WHERE x = 9 SETTINGS use_skip_indexes_prefetch = 0);
SELECT
    (SELECT count() FROM t_skip_index_look_ahead WHERE x = 1000 SETTINGS use_skip_indexes_prefetch = 1),
    (SELECT count() FROM t_skip_index_look_ahead WHERE x = 1000 SETTINGS use_skip_indexes_prefetch = 0);
SELECT
    (SELECT count() FROM t_skip_index_look_ahead WHERE hasToken(message, 'tok9') AND x = 9 SETTINGS use_skip_indexes_prefetch = 1),
    (SELECT count() FROM t_skip_index_look_ahead WHERE hasToken(message, 'tok9') AND x = 9 SETTINGS use_skip_indexes_prefetch = 0);

DROP TABLE t_skip_index_look_ahead;
