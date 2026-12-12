-- The final merge of a set on disk takes the smallest key of its chains in a tournament. A chain that wins three
-- times in a row passes at once its keys below the smallest key of the other chains. Keys that come in order give
-- each stream of the build whole chunks of the sequence, so its chains win long stretches. Each count matches the
-- ordinary set, and each set went to disk.

SET enable_adaptive_set = 1, max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 8192;
SET max_bytes_before_external_set = 1048576, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

-- Numbers in order, and each of them three times, in chunks that different streams read: equal keys in several
-- chains.
SELECT 'numbers in order', count() FROM numbers(4000000) WHERE number IN (SELECT number * 3 FROM numbers_mt(1000000))
SETTINGS log_comment = '06089 numbers in order';
SELECT 'repeated numbers', count() FROM numbers(4000000) WHERE number IN (SELECT number % 1000000 * 3 FROM numbers_mt(3000000))
SETTINGS log_comment = '06089 repeated numbers';

-- Tuples in order, packed into keys of 128 bits.
SELECT 'tuples in order', count() FROM numbers(4000000) WHERE (intDiv(number, 1000), toUInt32(number % 1000))
    IN (SELECT intDiv(number * 3, 1000), toUInt32(number * 3 % 1000) FROM numbers_mt(1000000))
SETTINGS log_comment = '06089 tuples in order';

-- Keys of 256 bits: the tournament compares them in the chains, one key at a time.
SELECT 'keys of 256 bits in order', count() FROM numbers(4000000) WHERE (number, number, number)
    IN (SELECT number * 3, number * 3, number * 3 FROM numbers_mt(1000000))
SETTINGS log_comment = '06089 keys of 256 bits in order';

SYSTEM FLUSH LOGS query_log;
SELECT replaceOne(log_comment, '06089 ', ''), ProfileEvents['SetsSpilledToDisk'] > 0
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase() AND log_comment LIKE '06089 %'
ORDER BY event_time_microseconds;
