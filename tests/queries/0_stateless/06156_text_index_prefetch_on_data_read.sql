-- Tags: no-fasttest
-- - no-fasttest -- needs S3

-- The text index analysis on data read prefetches its dictionary blocks and small posting lists on object storage
-- (`use_skip_indexes_prefetch`): up to `text_index_max_parallel_token_reads` reads at once, within `filesystem_prefetches_limit`.
-- The tables are identical, each one is queried cold once.

SET enable_parallel_replicas = 0, max_rows_to_read = 0;
-- Otherwise `count` is answered from the text index alone, without the analysis on data read.
SET query_plan_optimize_count_from_text_index = 0;
SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, use_query_condition_cache = 0, query_plan_direct_read_from_text_index = 1;
SET use_skip_indexes_prefetch = 1, text_index_max_parallel_token_reads = 3, filesystem_prefetches_limit = 0;
SET remote_filesystem_read_method = 'threadpool', remote_filesystem_read_prefetch = 1, use_reader_executor = 0;
SET allow_prefetched_read_pool_for_remote_filesystem = 0, max_threads = 1;
SET use_page_cache_for_disks_without_file_cache = 0, use_page_cache_for_object_storage = 0, use_uncompressed_cache = 0;
SET use_text_index_header_cache = 1, use_text_index_tokens_cache = 1, use_text_index_negative_tokens_cache = 1, use_text_index_postings_cache = 1;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
-- Otherwise no item of these small indexes is prefetched: the stream of the item before reaches it by reading on.
SET remote_read_min_bytes_for_seek = 0;

DROP TABLE IF EXISTS t_text_prefetch_on;
DROP TABLE IF EXISTS t_text_prefetch_off;
DROP TABLE IF EXISTS t_text_prefetch_seq;
DROP TABLE IF EXISTS t_text_prefetch_limit;
DROP TABLE IF EXISTS t_text_prefetch_missing;
DROP TABLE IF EXISTS t_text_prefetch_near;

-- 1000 tokens of 10 rows each: posting lists of one segment, in dictionary blocks of 16 tokens.
CREATE TABLE t_text_prefetch_on
(
    id UInt64,
    message String,
    INDEX idx(message) TYPE text(tokenizer = splitByNonAlpha, dictionary_block_size = 16, posting_list_block_size = 1024)
)
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 's3_no_cache', index_granularity = 1024, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

CREATE TABLE t_text_prefetch_off AS t_text_prefetch_on;
CREATE TABLE t_text_prefetch_seq AS t_text_prefetch_on;
CREATE TABLE t_text_prefetch_limit AS t_text_prefetch_on;
CREATE TABLE t_text_prefetch_missing AS t_text_prefetch_on;
CREATE TABLE t_text_prefetch_near AS t_text_prefetch_on;

INSERT INTO t_text_prefetch_on SELECT number, concat('tok', toString(number % 1000)) FROM numbers(10000);
INSERT INTO t_text_prefetch_off SELECT number, concat('tok', toString(number % 1000)) FROM numbers(10000);
INSERT INTO t_text_prefetch_seq SELECT number, concat('tok', toString(number % 1000)) FROM numbers(10000);
INSERT INTO t_text_prefetch_limit SELECT number, concat('tok', toString(number % 1000)) FROM numbers(10000);
INSERT INTO t_text_prefetch_missing SELECT number, concat('tok', toString(number % 1000)) FROM numbers(10000);
INSERT INTO t_text_prefetch_near SELECT number, concat('tok', toString(number % 1000)) FROM numbers(10000);

OPTIMIZE TABLE t_text_prefetch_on FINAL;
OPTIMIZE TABLE t_text_prefetch_off FINAL;
OPTIMIZE TABLE t_text_prefetch_seq FINAL;
OPTIMIZE TABLE t_text_prefetch_limit FINAL;
OPTIMIZE TABLE t_text_prefetch_missing FINAL;
OPTIMIZE TABLE t_text_prefetch_near FINAL;

-- Three tokens in three dictionary blocks.
SELECT count() FROM t_text_prefetch_on WHERE hasAnyTokens(message, ['tok1', 'tok500', 'tok999'])
SETTINGS log_comment = '06156_on';
SELECT count() FROM t_text_prefetch_off WHERE hasAnyTokens(message, ['tok1', 'tok500', 'tok999'])
SETTINGS use_skip_indexes_prefetch = 0, log_comment = '06156_off';
SELECT count() FROM t_text_prefetch_seq WHERE hasAnyTokens(message, ['tok1', 'tok500', 'tok999'])
SETTINGS text_index_max_parallel_token_reads = 1, log_comment = '06156_seq';
SELECT count() FROM t_text_prefetch_limit WHERE hasAnyTokens(message, ['tok1', 'tok500', 'tok999'])
SETTINGS filesystem_prefetches_limit = 1, log_comment = '06156_limit';
-- The header, the token infos and the postings are in the caches.
SELECT count() FROM t_text_prefetch_on WHERE hasAnyTokens(message, ['tok1', 'tok500', 'tok999'])
SETTINGS log_comment = '06156_warm';
-- `tok00` is missing and read first: the analysis stops after the first block.
SELECT count() FROM t_text_prefetch_missing WHERE hasAllTokens(message, ['tok00', 'tok100', 'tok200', 'tok300', 'tok400', 'tok500', 'tok600'])
SETTINGS log_comment = '06156_missing';
-- The three blocks are read in the order of the file, each one less than `remote_read_min_bytes_for_seek` after the one before.
SELECT count() FROM t_text_prefetch_near WHERE hasAnyTokens(message, ['tok1', 'tok500', 'tok999'])
SETTINGS remote_read_min_bytes_for_seek = 4194304, log_comment = '06156_near';

SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    ProfileEvents['TextIndexDictionaryPrefetches'] > 0 AS dictionary,
    ProfileEvents['TextIndexPostingsPrefetches'] > 0 AS postings,
    ProfileEvents['TextIndexPositionsPrefetches'] > 0 AS positions,
    ProfileEvents['SkipIndexPrefetches'] > 0 AS skip_index,
    ProfileEvents['SkipIndexPrefetchesLimitReached'] > 0 AS limit_reached
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06156_on', '06156_off', '06156_seq', '06156_warm')
ORDER BY log_comment;

SELECT 'limit', ProfileEvents['SkipIndexPrefetchesLimitReached'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06156_limit';

SELECT 'missing token', ProfileEvents['TextIndexDictionaryPrefetches'] <= 2
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06156_missing';

SELECT 'read on', ProfileEvents['TextIndexDictionaryPrefetches']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06156_near';

-- The prefetch does not change what the caches see.
SELECT 'tokens cache', uniqExact(ProfileEvents['TextIndexTokensCacheHits'], ProfileEvents['TextIndexTokensCacheMisses'])
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06156_on', '06156_off');

-- The same results with and without the prefetch.
SELECT
    (SELECT count() FROM t_text_prefetch_off WHERE hasToken(message, 'tok7') SETTINGS use_skip_indexes_prefetch = 1),
    (SELECT count() FROM t_text_prefetch_off WHERE hasToken(message, 'tok7') SETTINGS use_skip_indexes_prefetch = 0);
SELECT
    (SELECT count() FROM t_text_prefetch_off WHERE hasAnyTokens(message, ['tok2', 'tok20', 'tok200', 'tok00']) SETTINGS use_skip_indexes_prefetch = 1),
    (SELECT count() FROM t_text_prefetch_off WHERE hasAnyTokens(message, ['tok2', 'tok20', 'tok200', 'tok00']) SETTINGS use_skip_indexes_prefetch = 0);
SELECT
    (SELECT count() FROM t_text_prefetch_off WHERE hasAllTokens(message, ['tok3']) SETTINGS use_skip_indexes_prefetch = 1),
    (SELECT count() FROM t_text_prefetch_off WHERE hasAllTokens(message, ['tok3']) SETTINGS use_skip_indexes_prefetch = 0);
SELECT
    (SELECT count() FROM t_text_prefetch_off WHERE hasAllTokens(message, ['tok3', 'tok4']) SETTINGS use_skip_indexes_prefetch = 1),
    (SELECT count() FROM t_text_prefetch_off WHERE hasAllTokens(message, ['tok3', 'tok4']) SETTINGS use_skip_indexes_prefetch = 0);

DROP TABLE t_text_prefetch_on;
DROP TABLE t_text_prefetch_off;
DROP TABLE t_text_prefetch_seq;
DROP TABLE t_text_prefetch_limit;
DROP TABLE t_text_prefetch_missing;
DROP TABLE t_text_prefetch_near;
