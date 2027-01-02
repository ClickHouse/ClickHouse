-- The final merge of a set on disk reads files whose keys do not overlap one after another, as one chain, and reads
-- at most `max_external_merge_fan_in` chains at once: above that, intermediate merges combine the smallest chains
-- first. The threads of the build write their files at the same time.

SET enable_adaptive_set = 1, max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT 'fan-in 2', count() FROM numbers(3000000) WHERE intHash64(number) IN (SELECT intHash64(number * 3) FROM numbers_mt(2000000))
SETTINGS max_bytes_before_external_set = 2097152, max_external_merge_fan_in = 2, log_comment = '06075 fan-in 2';
SELECT 'any fan-in', count() FROM numbers(3000000) WHERE intHash64(number) IN (SELECT intHash64(number * 3) FROM numbers_mt(2000000))
SETTINGS max_bytes_before_external_set = 2097152, max_external_merge_fan_in = 0, log_comment = '06075 any fan-in';

-- Keys that arrive in order, from one thread, make files that form one chain, so they need no intermediate merge.
SELECT 'fan-in 2, keys in order', count() FROM numbers(3000000) WHERE number IN (SELECT number * 3 FROM numbers(2000000))
SETTINGS max_threads = 1, max_bytes_before_external_set = 2097152, max_external_merge_fan_in = 2, log_comment = '06075 fan-in 2, keys in order';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['ExternalProcessingIntermediateMerge'] > 0, ProfileEvents['ExternalSetMerge'] > 0
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase() AND log_comment LIKE '06075 %'
ORDER BY log_comment;
