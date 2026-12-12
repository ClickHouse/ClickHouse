-- A paused cache of the keys seen last watches a sample of its sets in the last rows of every block, about one
-- window of lookups however long the block is, and resumes when the watched keys repeat. Every query reads unique
-- keys first, on which the cache pauses, and then a few keys that repeat. Each of the two streams reads fewer rows
-- than the cache waits before a try, so only the watch can resume the cache, and its dropped rows show that it did.
-- The results equal those of the serial `LIMIT BY`.

SET allow_parallel_limit_by = 1, max_threads = 2;
-- The free-memory limit would lower the stream count on a loaded server, and one stream is not scattered.
SET max_threads_min_free_memory_per_thread = 0;

-- Blocks longer than the watched rows: the watch takes their last rows.
SELECT 'long blocks', count(), sum(cityHash64(k)) FROM (SELECT if(number < 300000, number, number % 100) AS k FROM numbers_mt(500000) LIMIT 1 BY k)
SETTINGS max_block_size = 8192, log_comment = '06070_parallel_limit_by_paused_watch/long_blocks';
-- Blocks shorter than the watched rows: the watch takes whole blocks.
SELECT 'short blocks', count(), sum(cityHash64(k)) FROM (SELECT if(number < 300000, number, number % 100) AS k FROM numbers_mt(500000) LIMIT 1 BY k)
SETTINGS max_block_size = 1000, log_comment = '06070_parallel_limit_by_paused_watch/short_blocks';
-- Under `ORDER BY`, the cache drops rows before the sort of every stream, which hashes only the rows that the cache
-- looks up.
SELECT 'ordered', count(), sum(cityHash64(k, n)) FROM (SELECT if(number < 300000, number, number % 100) AS k, number AS n FROM numbers_mt(500000) ORDER BY k, n LIMIT 1 BY k)
SETTINGS max_block_size = 8192, log_comment = '06070_parallel_limit_by_paused_watch/ordered';

SYSTEM FLUSH LOGS query_log;
SELECT replaceOne(log_comment, '06070_parallel_limit_by_paused_watch/', ''), ProfileEvents['RecentKeysFilterPaused'] > 0, ProfileEvents['RecentKeysFilterDroppedRows'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE '06070_parallel_limit_by_paused_watch/%'
ORDER BY log_comment;
