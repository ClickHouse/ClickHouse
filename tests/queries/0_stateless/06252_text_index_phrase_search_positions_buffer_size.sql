-- Tags: no-fasttest, no-parallel-replicas, no-distributed-cache
-- no-fasttest: needs the S3 disk.
-- no-parallel-replicas: direct read from the text index is not compatible with parallel replicas.
-- no-distributed-cache: the distributed cache would serve the reads with its own buffers.

-- A multi-token hasPhrase opens a positions stream per token: each stream's read buffer is sized by the token's positions,
-- not by the whole positions file.

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt32,
    s String,
    INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha', support_phrase_search = 1, posting_list_codec = 'pfor')
)
ENGINE = MergeTree ORDER BY id
SETTINGS allow_experimental_text_index_phrase_search = 1, storage_policy = 's3_no_cache';

-- 5000 distinct tokens: the positions file is larger than the read buffer, but each token's positions are a few hundred bytes.
INSERT INTO tab SELECT number, arrayStringConcat(arrayMap(i -> concat('w', toString(cityHash64(number, i) % 5000)), range(20)), ' ') FROM numbers(150000);
INSERT INTO tab SELECT 150000 + number, arrayStringConcat(arrayMap(i -> concat('w', toString(i)), range(30)), ' ') FROM numbers(3);
OPTIMIZE TABLE tab FINAL;

SELECT count() FROM tab WHERE hasPhrase(s, 'w0 w1 w2 w3 w4 w5 w6 w7 w8 w9 w10 w11 w12 w13 w14 w15 w16 w17 w18 w19 w20 w21 w22 w23 w24 w25 w26 w27 w28 w29')
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1,
    text_index_hint_max_selectivity = 1, use_text_index_postings_cache = 0, use_query_condition_cache = 0,
    max_threads = 1, max_read_buffer_size = 1048576, max_read_buffer_size_remote_fs = 0,
    remote_filesystem_read_method = 'threadpool', remote_filesystem_read_prefetch = 0,
    allow_prefetched_read_pool_for_remote_filesystem = 0,
    use_page_cache_for_disks_without_file_cache = 0, use_page_cache_for_object_storage = 0,
    max_memory_usage = 10000000,
    query_plan_optimize_count_from_text_index = 0, optimize_trivial_count_query = 0;

SELECT count() FROM tab WHERE hasPhrase(s, 'w0 w1 w2 w3 w4 w5 w6 w7 w8 w9 w10 w11 w12 w13 w14 w15 w16 w17 w18 w19 w20 w21 w22 w23 w24 w25 w26 w27 w28 w29')
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1,
    text_index_hint_max_selectivity = 1, use_text_index_postings_cache = 0, use_query_condition_cache = 0,
    max_threads = 1, max_read_buffer_size = 1048576, max_read_buffer_size_remote_fs = 0,
    remote_filesystem_read_method = 'threadpool', remote_filesystem_read_prefetch = 0,
    allow_prefetched_read_pool_for_remote_filesystem = 0,
    use_page_cache_for_disks_without_file_cache = 0, use_page_cache_for_object_storage = 0,
    max_memory_usage = 10000000,
    query_plan_optimize_count_from_text_index = 1, optimize_trivial_count_query = 1;

DROP TABLE tab;
