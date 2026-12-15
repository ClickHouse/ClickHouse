-- Under parallel replicas the read tasks of a part share a text index granule analyzed without postings. A direct read
-- from it in lazy mode reads the raw posting lists (7 to 12 rows) itself, as they are not compressed for a lazy cursor.

SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, use_query_condition_cache = 0, use_query_cache = 0;
-- With `read_overflow_mode = 'throw'`, a limit on rows to read disables applying skip indexes at data read time.
SET max_rows_to_read = 0;
SET query_plan_direct_read_from_text_index = 1;

DROP TABLE IF EXISTS t_text_raw_postings;

CREATE TABLE t_text_raw_postings
(
    id UInt64,
    s String,
    INDEX txt s TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'bitpacking')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 64, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;

-- `needle` is in 8 rows (raw postings), `pin` in 4 (embedded into the dictionary), `bulk` in 512 (compressed).
INSERT INTO t_text_raw_postings
SELECT number, concat(if(number % 1024 = 16, 'needle ', ''), if(number % 2048 = 9, 'pin ', ''), if(number % 16 = 0, 'bulk ', ''), 'other')
FROM numbers(8192);

SET enable_parallel_replicas = 0;
SELECT count(), sum(id) FROM t_text_raw_postings WHERE hasAnyTokens(s, ['needle']);
SELECT count(), sum(id) FROM t_text_raw_postings WHERE hasAnyTokens(s, ['needle', 'pin']);
SELECT count(), sum(id) FROM t_text_raw_postings WHERE hasAnyTokens(s, ['needle', 'bulk']);
SELECT count(), sum(id) FROM t_text_raw_postings WHERE hasAllTokens(s, ['needle', 'bulk']);

-- Automatic parallel replicas would run the query in other ways as well.
SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0, max_parallel_replicas = 3,
    parallel_replicas_for_non_replicated_merge_tree = 1, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
-- A direct read from the text index keeps the read off the replicas with plan-based parallel replicas. Small segments
-- without the local plan: every replica reads pieces of the part.
SET parallel_replicas_plan_based = 0, parallel_replicas_local_plan = 0, parallel_replicas_mark_segment_size = 16,
    parallel_replicas_min_number_of_rows_per_replica = 0, use_indexes_refiner_in_read_pools = 0,
    parallel_replicas_evaluate_skip_indexes_per_task = 1;

SET text_index_posting_list_apply_mode = 'lazy', log_comment = '06188_lazy';
SELECT count(), sum(id) FROM t_text_raw_postings WHERE hasAnyTokens(s, ['needle']);
SELECT count(), sum(id) FROM t_text_raw_postings WHERE hasAnyTokens(s, ['needle', 'pin']);
SELECT count(), sum(id) FROM t_text_raw_postings WHERE hasAnyTokens(s, ['needle', 'bulk']);
SELECT count(), sum(id) FROM t_text_raw_postings WHERE hasAllTokens(s, ['needle', 'bulk']);

SET text_index_posting_list_apply_mode = 'materialize', log_comment = '06188_materialize';
SELECT count(), sum(id) FROM t_text_raw_postings WHERE hasAnyTokens(s, ['needle']);
SELECT count(), sum(id) FROM t_text_raw_postings WHERE hasAnyTokens(s, ['needle', 'pin']);
SELECT count(), sum(id) FROM t_text_raw_postings WHERE hasAnyTokens(s, ['needle', 'bulk']);
SELECT count(), sum(id) FROM t_text_raw_postings WHERE hasAllTokens(s, ['needle', 'bulk']);

SET enable_parallel_replicas = 0, log_comment = '';
SYSTEM FLUSH LOGS query_log;

-- The read tasks evaluated the index over their own ranges. The replicas log their own queries.
SELECT i.log_comment, countIf(NOT q.is_initial_query) > 0, sum(q.ProfileEvents['SkipIndexesOnDataReadEvaluatedMarksPerTask']) > 0
FROM system.query_log AS q
INNER JOIN
(
    SELECT query_id, log_comment
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
        AND log_comment IN ('06188_lazy', '06188_materialize') AND query LIKE '%t_text_raw_postings%'
) AS i ON q.initial_query_id = i.query_id
WHERE q.event_date >= yesterday() AND q.type = 'QueryFinish'
GROUP BY i.log_comment
ORDER BY i.log_comment;

DROP TABLE t_text_raw_postings;
