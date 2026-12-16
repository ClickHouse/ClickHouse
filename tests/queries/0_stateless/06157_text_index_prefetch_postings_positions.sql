-- Tags: no-fasttest
-- - no-fasttest -- needs S3

-- A text index reader on object storage prefetches the first segment of the large posting lists it reads, and a
-- phrase search the positions directories of its tokens (`use_skip_indexes_prefetch`).

SET enable_parallel_replicas = 0, max_rows_to_read = 0;
-- Otherwise `count` is answered from the text index alone, without the analysis on data read.
SET query_plan_optimize_count_from_text_index = 0;
SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, use_query_condition_cache = 0, query_plan_direct_read_from_text_index = 1;
SET use_skip_indexes_prefetch = 1, text_index_max_parallel_token_reads = 3, filesystem_prefetches_limit = 0;
SET remote_filesystem_read_method = 'threadpool', remote_filesystem_read_prefetch = 1, use_reader_executor = 0;
SET allow_prefetched_read_pool_for_remote_filesystem = 0, max_threads = 1;
SET use_page_cache_for_disks_without_file_cache = 0, use_page_cache_for_object_storage = 0, use_uncompressed_cache = 0;
SET use_text_index_header_cache = 1, use_text_index_tokens_cache = 1, use_text_index_postings_cache = 1;
SET text_index_hint_max_selectivity = 1;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
-- Otherwise no item of this small index is prefetched: the stream of the item before reaches it by reading on.
SET remote_read_min_bytes_for_seek = 0;

DROP TABLE IF EXISTS t_text_prefetch_phrase;

CREATE TABLE t_text_prefetch_phrase
(
    id UInt64,
    message String,
    INDEX idx(message) TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1, posting_list_block_size = 1024, posting_list_codec = 'bitpacking')
)
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 's3_no_cache', allow_experimental_text_index_phrase_search = 1, index_granularity = 1024,
    min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

-- Posting lists of many segments: `alpha` in every row, `beta` in every fourth one.
INSERT INTO t_text_prefetch_phrase SELECT number, if(number % 4 = 0, 'alpha beta', 'alpha gamma') FROM numbers(50000);
OPTIMIZE TABLE t_text_prefetch_phrase FINAL;

SELECT count() FROM t_text_prefetch_phrase WHERE hasPhrase(message, 'alpha beta') SETTINGS log_comment = '06157_phrase';

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['TextIndexPostingsPrefetches'] > 0, ProfileEvents['TextIndexPositionsPrefetches'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06157_phrase';

-- The same results with and without the prefetch.
SELECT
    (SELECT count() FROM t_text_prefetch_phrase WHERE hasPhrase(message, 'alpha beta') SETTINGS use_skip_indexes_prefetch = 1),
    (SELECT count() FROM t_text_prefetch_phrase WHERE hasPhrase(message, 'alpha beta') SETTINGS use_skip_indexes_prefetch = 0);
SELECT
    (SELECT count() FROM t_text_prefetch_phrase WHERE hasPhrase(message, 'beta alpha') SETTINGS use_skip_indexes_prefetch = 1),
    (SELECT count() FROM t_text_prefetch_phrase WHERE hasPhrase(message, 'beta alpha') SETTINGS use_skip_indexes_prefetch = 0);
SELECT
    (SELECT count() FROM t_text_prefetch_phrase WHERE hasAllTokens(message, ['alpha', 'beta']) SETTINGS use_skip_indexes_prefetch = 1),
    (SELECT count() FROM t_text_prefetch_phrase WHERE hasAllTokens(message, ['alpha', 'beta']) SETTINGS use_skip_indexes_prefetch = 0);
SELECT
    (SELECT count() FROM t_text_prefetch_phrase WHERE hasToken(message, 'gamma') SETTINGS use_skip_indexes_prefetch = 1),
    (SELECT count() FROM t_text_prefetch_phrase WHERE hasToken(message, 'gamma') SETTINGS use_skip_indexes_prefetch = 0);

DROP TABLE t_text_prefetch_phrase;
