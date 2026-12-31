-- Tags: no-parallel, no-parallel-replicas
-- The cache is server-wide. Check the entry and the rows read on the same server.
SET use_query_condition_cache = 1, enable_multiple_prewhere_read_steps = 1, optimize_move_to_prewhere = 0,
    use_top_k_dynamic_filtering = 1, use_query_condition_cache_for_top_k = 1, query_plan_max_limit_for_top_k_optimization = 1000,
    allow_reorder_prewhere_conditions = 1, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0,
    optimize_use_projections = 0, optimize_use_implicit_projections = 0, use_query_cache = 0, use_skip_indexes = 0, max_threads = 1;

DROP TABLE IF EXISTS events;
CREATE TABLE events (id UInt64, ts UInt16, service String, status UInt16,
    INDEX idx_ts ts TYPE minmax GRANULARITY 1, INDEX idx_status status TYPE set(8) GRANULARITY 1)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 256, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    add_minmax_index_for_numeric_columns = 0, auto_statistics_types = '';
INSERT INTO events SELECT number, number, if(number < 256, 'web', 'api'), if(number IN (257, 767), 500, 200)
FROM numbers(1024) SETTINGS min_insert_block_size_rows = 1025, min_insert_block_size_bytes = 0;

-- A cursor rejects both matches. A plain PREWHERE must still find them using the same entry.
SYSTEM DROP QUERY CONDITION CACHE;
SELECT count() FROM events PREWHERE cacheCondition(service = 'api' AND status = 500) AND ts < 256;
SELECT count(), any(substring(matching_marks, 1, 4)) FROM system.query_condition_cache;
SELECT groupArraySorted(10)(id) FROM events PREWHERE service = 'api' AND status = 500
SETTINGS log_comment = 'cache_condition_plain';

-- The optimizer can promote a marked group in WHERE even when another conjunct is cheaper.
SELECT groupArraySorted(10)(id) FROM events WHERE ts < 768 AND cacheCondition(service = 'api' AND status = 500)
SETTINGS optimize_move_to_prewhere = 1, log_comment = 'cache_condition_where';
SELECT count() FROM events PREWHERE cacheCondition(service = 'api' AND status = 500) AND ts > 800 WHERE id > 256
SETTINGS optimize_move_to_prewhere = 1, optimize_prewhere_after_pushdown = 1;
SELECT count(), any(substring(matching_marks, 1, 4)) FROM system.query_condition_cache;
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['QueryConditionCacheHits'] > 0, read_rows < 1024 FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
    AND log_comment IN ('cache_condition_plain', 'cache_condition_where')
ORDER BY log_comment;

-- A repeated top-K page can also skip the granule containing id 767. A different
-- sort direction and a plain scan still need that granule.
SELECT id FROM events PREWHERE cacheCondition(service = 'api' AND status = 500)
ORDER BY ts, id LIMIT 1 SETTINGS max_block_size = 256;
SELECT id FROM events PREWHERE cacheCondition(service = 'api' AND status = 500)
ORDER BY ts, id LIMIT 1 SETTINGS max_block_size = 256, log_comment = 'cache_condition_top_k';
SELECT id FROM events PREWHERE cacheCondition(service = 'api' AND status = 500) ORDER BY ts DESC, id LIMIT 1;
SELECT count() FROM events PREWHERE service = 'api' AND status = 500;
SYSTEM FLUSH LOGS query_log;
SELECT read_rows < 512 FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment = 'cache_condition_top_k'
ORDER BY event_time_microseconds DESC LIMIT 1;

-- Both sides read the same column. They must still be evaluated in separate steps.
SYSTEM DROP QUERY CONDITION CACHE;
SELECT count() FROM events PREWHERE ts < 512;
SELECT count() FROM events WHERE ts > 600 AND cacheCondition(ts < 512) SETTINGS optimize_move_to_prewhere = 1;
SELECT count() FROM events PREWHERE cacheCondition(ts < 512) AND ts > 499;
SELECT count(), any(substring(matching_marks, 1, 4)) FROM system.query_condition_cache;

-- Scan-time string filters may substitute an empty string. A later predicate
-- on the same column must not change which granules match the marked predicate.
SYSTEM DROP QUERY CONDITION CACHE;
SELECT count() FROM events PREWHERE cacheCondition(startsWith(service, 'a')) AND startsWith(service, 'api2')
SETTINGS apply_string_filters_during_scan = 1;
SELECT count() FROM events PREWHERE cacheCondition(startsWith(service, 'a'));

-- A marked expression that can throw must stay behind the guard.
SELECT count() FROM events WHERE id != 0 AND cacheCondition(intDiv(1, id) > 0)
SETTINGS optimize_move_to_prewhere = 1, short_circuit_function_evaluation = 'enable';

-- A row hidden by a policy must remain visible after the policy is removed.
DROP ROW POLICY IF EXISTS hint_policy ON events;
CREATE ROW POLICY hint_policy ON events USING id < 512 TO ALL;
SELECT count() FROM events PREWHERE cacheCondition(status = 500) AND ts > 0;
DROP ROW POLICY hint_policy ON events;
SELECT count() FROM events PREWHERE cacheCondition(status = 500);

-- The skip index excludes a granule containing a match for the hint.
SYSTEM DROP QUERY CONDITION CACHE;
SELECT count() FROM events PREWHERE cacheCondition(status = 500) WHERE ts < 512
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, max_rows_to_read = 0;
SELECT count() FROM events PREWHERE cacheCondition(status = 500)
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, max_rows_to_read = 0;

-- A column missing from the part can change without changing the part name or the predicate.
ALTER TABLE events ADD COLUMN flag UInt8 DEFAULT id >= 512;
SELECT min(id), count() FROM events PREWHERE cacheCondition(flag = 1);
ALTER TABLE events MODIFY COLUMN flag UInt8 DEFAULT id < 512;
SELECT min(id), count() FROM events PREWHERE cacheCondition(flag = 1);

-- A misplaced marker falls back to caching the full predicate. A wider cursor
-- must not inherit the exclusion of the granule containing id 767.
SYSTEM DROP QUERY CONDITION CACHE;
SELECT count() FROM events PREWHERE ts < 512 AND cacheCondition(status = 500);
SELECT count(), any(substring(matching_marks, 1, 4)) FROM system.query_condition_cache;
SELECT count() FROM events PREWHERE cacheCondition(status = 500);
SYSTEM DROP QUERY CONDITION CACHE;
SELECT count() FROM events PREWHERE cacheCondition(status = 500) AND ts > 0 SETTINGS use_query_condition_cache = 0;
SELECT count() FROM events PREWHERE cacheCondition(rand() = status) AND ts > 0 FORMAT Null;
SELECT count() FROM system.query_condition_cache;

-- The argument is still available to primary key analysis.
SELECT count() FROM events PREWHERE cacheCondition(id < 10) SETTINGS force_primary_key = 1;

-- A numeric filter still returns the original value when projected.
SELECT max(cacheCondition(status)) FROM events PREWHERE cacheCondition(status);

-- A set index can exclude the first and last granules using just one atom of the group.
SELECT groupArraySorted(10)(id) FROM events PREWHERE cacheCondition(service = 'api' AND status = 500)
SETTINGS use_query_condition_cache = 0, use_skip_indexes = 1, use_skip_indexes_on_data_read = 0,
    force_data_skipping_indices = 'idx_status', max_rows_to_read = 512;

-- Older parts compute flag from the default. A newer part stores it and can still be cached.
SYSTEM STOP MERGES events;
INSERT INTO events SELECT 1024 + number, number, 'web', 200, 0 FROM numbers(256);
SYSTEM DROP QUERY CONDITION CACHE;
SELECT count() FROM events PREWHERE cacheCondition(flag = 1);
SELECT count() FROM system.query_condition_cache;
ALTER TABLE events MODIFY COLUMN flag UInt8 DEFAULT 1;
SELECT count() FROM events PREWHERE cacheCondition(flag = 1);
DROP TABLE events;
