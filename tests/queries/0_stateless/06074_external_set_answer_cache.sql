-- The set on disk keeps the answers of the keys that repeated within a lookup call, in a cache that one call
-- uses at a time, so that a hot key takes its answer without a lookup in later calls. Hot keys that are in
-- the set and that are not, keys of 32 bytes, which have no cache, and calls whose every row the cache or the
-- row before it answers.

SET enable_adaptive_set = 1, max_threads = 2, max_threads_min_free_memory_per_thread = 0, max_block_size = 1000;
SET max_bytes_before_external_set = 1, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT 'hot keys', countIf(intHash64(number % 50) IN (SELECT intHash64(number * 2) FROM numbers(20000))) FROM numbers(100000) SETTINGS log_comment = '06074 hot keys';
SELECT 'keys of 32 bytes', countIf(toUInt256(number % 70) IN (SELECT toUInt256(number * 3) FROM numbers(20000))) FROM numbers(100000);
SELECT 'runs of hot keys', countIf(intHash64(intDiv(number, 2) % 20) IN (SELECT intHash64(number * 2) FROM numbers(20000))) FROM numbers(100000);

SYSTEM FLUSH LOGS query_log;
SELECT 'the cache answers', ProfileEvents['ExternalSetAnswerCacheHits'] > 0
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase() AND log_comment = '06074 hot keys';
