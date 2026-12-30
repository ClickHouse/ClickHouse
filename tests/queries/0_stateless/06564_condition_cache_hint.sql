-- Tags: no-parallel, no-parallel-replicas
-- The cache is server-wide. Check the entry and the rows read on the same server.
SET use_query_condition_cache = 1, enable_multiple_prewhere_read_steps = 1, optimize_move_to_prewhere = 0,
    use_top_k_dynamic_filtering = 1, use_query_condition_cache_for_top_k = 1,
    optimize_use_projections = 0, optimize_use_implicit_projections = 0, use_query_cache = 0, use_skip_indexes = 0, max_threads = 1;

DROP TABLE IF EXISTS events;
CREATE TABLE events (id UInt64, ts UInt64, service String, status UInt16, INDEX idx_ts ts TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 256, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    add_minmax_index_for_numeric_columns = 0, auto_statistics_types = '';
INSERT INTO events SELECT number, number, if(number < 256, 'web', 'api'), if(number IN (257, 767), 500, 200)
FROM numbers(1024) SETTINGS min_insert_block_size_rows = 1025, min_insert_block_size_bytes = 0;

-- The prefix rejects the first and last granules. Neither the TopK threshold after id 257
-- nor the narrower cursor below may exclude the granule containing id 767 from a later page.
SYSTEM DROP QUERY CONDITION CACHE;
SELECT id FROM events PREWHERE conditionCacheHint(service = 'api' AND status = 500)
ORDER BY ts, id LIMIT 1 SETTINGS max_block_size = 256;
SELECT count(), any(substring(matching_marks, 1, 4)) FROM system.query_condition_cache;
SELECT count() FROM events PREWHERE conditionCacheHint(service = 'api' AND status = 500) AND ts < 256;
SELECT count(), any(substring(matching_marks, 1, 4)) FROM system.query_condition_cache;
SELECT groupArraySorted(10)(id) FROM events PREWHERE conditionCacheHint(service = 'api' AND status = 500) AND ts < 768
SETTINGS log_comment = 'condition_cache_hint_wider_cursor';
SELECT count() FROM events PREWHERE conditionCacheHint(service = 'api' AND status = 500) WHERE ts > 800;
SELECT count(), any(substring(matching_marks, 1, 4)) FROM system.query_condition_cache;
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['QueryConditionCacheHits'] > 0, read_rows < 1024 FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'condition_cache_hint_wider_cursor'
ORDER BY event_time_microseconds DESC LIMIT 1;

-- Both sides read the same column. They must still be evaluated in separate steps.
SYSTEM DROP QUERY CONDITION CACHE;
SELECT count() FROM events PREWHERE conditionCacheHint(ts < 512) AND ts > 600;
SELECT count() FROM events PREWHERE conditionCacheHint(ts < 512) AND ts > 499;
SELECT count(), any(substring(matching_marks, 1, 4)) FROM system.query_condition_cache;

-- A row hidden by a policy must remain visible after the policy is removed.
DROP ROW POLICY IF EXISTS hint_policy ON events;
CREATE ROW POLICY hint_policy ON events USING id < 512 TO ALL;
SELECT count() FROM events PREWHERE conditionCacheHint(status = 500) AND ts > 0;
DROP ROW POLICY hint_policy ON events;
SELECT count() FROM events PREWHERE conditionCacheHint(status = 500);

-- The skip index excludes a granule containing a match for the hint.
SYSTEM DROP QUERY CONDITION CACHE;
SELECT count() FROM events PREWHERE conditionCacheHint(status = 500) WHERE ts < 512
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, max_rows_to_read = 0;
SELECT count() FROM events PREWHERE conditionCacheHint(status = 500)
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, max_rows_to_read = 0;

-- A column missing from the part can change without changing the part name or the predicate.
ALTER TABLE events ADD COLUMN flag UInt8 DEFAULT id >= 512;
SELECT min(id), count() FROM events PREWHERE conditionCacheHint(flag = 1);
ALTER TABLE events MODIFY COLUMN flag UInt8 DEFAULT id < 512;
SELECT min(id), count() FROM events PREWHERE conditionCacheHint(flag = 1);

-- A misplaced hint or an ineligible scan must not populate the ordinary cache instead.
SYSTEM DROP QUERY CONDITION CACHE;
SELECT count() FROM events PREWHERE ts < 512 AND conditionCacheHint(status = 500);
SELECT count() FROM events PREWHERE conditionCacheHint(service = 'api') AND conditionCacheHint(status = 500);
SELECT count() FROM events PREWHERE conditionCacheHint(service = 'api') AND ts > 0 WHERE conditionCacheHint(status = 500);
SELECT count() FROM events PREWHERE conditionCacheHint(status = 500) AND ts > 0 SETTINGS use_query_condition_cache = 0;
SELECT count() FROM events PREWHERE conditionCacheHint(status = 500) AND ts > 0 SETTINGS enable_multiple_prewhere_read_steps = 0;
SELECT count() FROM events PREWHERE conditionCacheHint(rand() = status) AND ts > 0 FORMAT Null;
SELECT count() FROM system.query_condition_cache;

-- The argument is still available to primary key analysis.
SELECT count() FROM events PREWHERE conditionCacheHint(id < 10) SETTINGS force_primary_key = 1;

-- Older parts compute flag from the default. A newer part stores it and can still be cached.
SYSTEM STOP MERGES events;
INSERT INTO events SELECT 1024 + number, number, 'web', 200, 0 FROM numbers(256);
SYSTEM DROP QUERY CONDITION CACHE;
SELECT count() FROM events PREWHERE conditionCacheHint(flag = 1);
SELECT count() FROM system.query_condition_cache;
ALTER TABLE events MODIFY COLUMN flag UInt8 DEFAULT 1;
SELECT count() FROM events PREWHERE conditionCacheHint(flag = 1);
DROP TABLE events;
