-- A claim of the adaptive bucket merge takes as many consecutive buckets as give it up to 16384 records and source
-- cells, or 8192 with at most 4 merge threads, a power of two, and merges them as one into a chunk per unit. 200000
-- unique keys freeze at 16384, so 183616 records and 16384 cells merge in 16 claims of 16 buckets with 8 threads: 16
-- chunks instead of one per bucket, also for a result of states. A claim takes at most 512 KiB of states and staged
-- bytes, a group per record, so 200000 groups of 200-byte strings merge in 128 claims of 2 buckets, as states or not,
-- 200000 `uniq` states in 64 claims of 4 buckets, and 40000 2000-byte keys in a claim per bucket. With 1 or 4 threads
-- 200000 keys take 32 claims of 8 buckets. A partial result and a top-K keep a claim per bucket.
-- Without states, a source then squashes the chunks below 65409 / 8 = 8176 rows and 1 MiB / 8 across its claims, never
-- past 65409 rows: 200000 keys of 1000000 rows merge in 64 claims of 4 buckets into chunks of about 3125 rows, squashed
-- into 16 to 32 chunks; one thread squashes its 32 chunks into 4, and four threads (65409 / 4 = 16352 rows) into 9 to 16.
-- Each cell compares its result with the ordinary aggregation, and counts the chunks that reach the next step: every
-- row adds the reciprocal of its block size.

SET max_threads = 8, max_threads_min_free_memory_per_thread = 0, max_block_size = 65409,
    compile_aggregate_expressions = 0, optimize_aggregation_in_order = 0,
    collect_hash_table_stats_during_aggregation = 0,
    group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0,
    adaptive_aggregator_freeze_threshold = 16384, adaptive_aggregator_freeze_threshold_bytes = 4194304;

SELECT 'unique keys', count(), sum(cityHash64(*))
FROM (SELECT number AS k FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 0;
SELECT 'unique keys', count(), sum(cityHash64(*))
FROM (SELECT number AS k FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1;
SELECT 'unique keys', round(sum(1 / blockSize()))
FROM (SELECT number AS k FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'unique keys';

SELECT 'aggregates', count(), sum(cityHash64(*))
FROM (SELECT number AS k, count(), sum(number), max(number) FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 0;
SELECT 'aggregates', count(), sum(cityHash64(*))
FROM (SELECT number AS k, count(), sum(number), max(number) FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1;
SELECT 'aggregates', round(sum(1 / blockSize()))
FROM (SELECT number AS k, count() AS c, sum(number) AS s, max(number) AS m FROM numbers(200000) GROUP BY k)
WHERE c + s + m > 0
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'aggregates';

SELECT 'string keys', count(), sum(cityHash64(*))
FROM (SELECT toString(number) AS k, count() FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 0;
SELECT 'string keys', count(), sum(cityHash64(*))
FROM (SELECT toString(number) AS k, count() FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1;
SELECT 'string keys', round(sum(1 / blockSize()))
FROM (SELECT toString(number) AS k FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'string keys';

SELECT 'states', count(), sum(cityHash64(k, finalizeAggregation(s)))
FROM (SELECT number AS k, sumState(number) AS s FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 0;
SELECT 'states', count(), sum(cityHash64(k, finalizeAggregation(s)))
FROM (SELECT number AS k, sumState(number) AS s FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1;
SELECT 'states', round(sum(1 / blockSize()))
FROM (SELECT number AS k, sumState(number) AS s FROM numbers(200000) GROUP BY k)
WHERE finalizeAggregation(s) >= 0
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'states';

SELECT 'wide states', count(), sum(cityHash64(k, finalizeAggregation(s)))
FROM (SELECT number AS k, groupArrayState(repeat('q', 200)) AS s FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 0;
SELECT 'wide states', count(), sum(cityHash64(k, finalizeAggregation(s)))
FROM (SELECT number AS k, groupArrayState(repeat('q', 200)) AS s FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1;
SELECT 'wide states', round(sum(1 / blockSize()))
FROM (SELECT number AS k, groupArrayState(repeat('q', 200)) AS s FROM numbers(200000) GROUP BY k)
WHERE length(finalizeAggregation(s)) = 1
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'wide states';

SELECT 'wide aggregates', count(), sum(cityHash64(*))
FROM (SELECT number AS k, groupArray(repeat('q', 200)) FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 0;
SELECT 'wide aggregates', count(), sum(cityHash64(*))
FROM (SELECT number AS k, groupArray(repeat('q', 200)) FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1;
SELECT 'wide aggregates', round(sum(1 / blockSize()))
FROM (SELECT number AS k, groupArray(repeat('q', 200)) AS g FROM numbers(200000) GROUP BY k)
WHERE length(g) = 1
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'wide aggregates';

SELECT 'uniq states', count(), sum(cityHash64(k, finalizeAggregation(s)))
FROM (SELECT number AS k, uniqState(number) AS s FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 0;
SELECT 'uniq states', count(), sum(cityHash64(k, finalizeAggregation(s)))
FROM (SELECT number AS k, uniqState(number) AS s FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1;
SELECT 'uniq states', round(sum(1 / blockSize()))
FROM (SELECT number AS k, uniqState(number) AS s FROM numbers(200000) GROUP BY k)
WHERE finalizeAggregation(s) = 1
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'uniq states';

SELECT 'wide keys', count(), sum(cityHash64(*))
FROM (SELECT concat(toString(number), repeat('x', 2000)) AS s FROM numbers(40000) GROUP BY s)
SETTINGS enable_adaptive_aggregator = 0;
SELECT 'wide keys', count(), sum(cityHash64(*))
FROM (SELECT concat(toString(number), repeat('x', 2000)) AS s FROM numbers(40000) GROUP BY s)
SETTINGS enable_adaptive_aggregator = 1;
SELECT 'wide keys', round(sum(1 / blockSize()))
FROM (SELECT concat(toString(number), repeat('x', 2000)) AS s FROM numbers(40000) GROUP BY s)
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'wide keys';

-- 16384 keys freeze with nothing staged, and a source cell counts with the bytes of its table's arena: 16384 keys of
-- 3000 bytes merge in 128 claims of 2 buckets.
SELECT 'frozen wide keys', count(), sum(cityHash64(*))
FROM (SELECT concat(toString(number), repeat('x', 3000)) AS s FROM numbers(16384) GROUP BY s)
SETTINGS enable_adaptive_aggregator = 0;
SELECT 'frozen wide keys', count(), sum(cityHash64(*))
FROM (SELECT concat(toString(number), repeat('x', 3000)) AS s FROM numbers(16384) GROUP BY s)
SETTINGS enable_adaptive_aggregator = 1;
SELECT 'frozen wide keys', round(sum(1 / blockSize()))
FROM (SELECT concat(toString(number), repeat('x', 3000)) AS s FROM numbers(16384) GROUP BY s)
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'frozen wide keys';

SELECT 'one thread', count(), sum(cityHash64(*))
FROM (SELECT number AS k FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 0, max_threads = 1;
SELECT 'one thread', count(), sum(cityHash64(*))
FROM (SELECT number AS k FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1, max_threads = 1;
SELECT 'one thread', round(sum(1 / blockSize())), max(blockSize()) <= 65409
FROM (SELECT number AS k FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1, max_threads = 1, log_comment = 'one thread';

SELECT 'four threads', round(sum(1 / blockSize())) BETWEEN 9 AND 16
FROM (SELECT number AS k FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1, max_threads = 4, log_comment = 'four threads';

SELECT 'repeated keys', count(), sum(cityHash64(*))
FROM (SELECT number % 200000 AS k, count() FROM numbers(1000000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 0;
SELECT 'repeated keys', count(), sum(cityHash64(*))
FROM (SELECT number % 200000 AS k, count() FROM numbers(1000000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1;
SELECT 'repeated keys', round(sum(1 / blockSize())) BETWEEN 16 AND 32
FROM (SELECT number % 200000 AS k FROM numbers(1000000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'repeated keys';

-- 200000 keys of 400000 rows merge in a claim per bucket, whose chunks of about 780 rows of 200-byte keys pass
-- 1 MiB / 8 bytes: none is squashed.
SELECT 'wide repeated keys', count(), sum(cityHash64(*))
FROM (SELECT concat(toString(number % 200000), repeat('x', 200)) AS k, count() FROM numbers(400000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 0;
SELECT 'wide repeated keys', count(), sum(cityHash64(*))
FROM (SELECT concat(toString(number % 200000), repeat('x', 200)) AS k, count() FROM numbers(400000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1;
SELECT 'wide repeated keys', round(sum(1 / blockSize()))
FROM (SELECT concat(toString(number % 200000), repeat('x', 200)) AS k FROM numbers(400000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'wide repeated keys';

-- The shards merge their partial results by bucket: with 200000 and 30000 keys they would span different buckets.
SELECT 'partial', count(), sum(cityHash64(*))
FROM
(
    SELECT number AS k, count() FROM remote('127.0.0.1,localhost', numbers(200000))
    WHERE number < if(shardNum() = 1, 200000, 30000) GROUP BY k
)
SETTINGS enable_adaptive_aggregator = 0, distributed_aggregation_memory_efficient = 0,
    enable_memory_bound_merging_of_aggregation_results = 0;
SELECT 'partial', count(), sum(cityHash64(*))
FROM
(
    SELECT number AS k, count() FROM remote('127.0.0.1,localhost', numbers(200000))
    WHERE number < if(shardNum() = 1, 200000, 30000) GROUP BY k
)
SETTINGS enable_adaptive_aggregator = 1, distributed_aggregation_memory_efficient = 0,
    enable_memory_bound_merging_of_aggregation_results = 0;

-- 10 keys with counts of 1000 to 10000 among 200000 keys with 5: a top-K by one column, which the bucket top-K serves.
SELECT 'top-K', groupArray((k, c))
FROM
(
    SELECT if(number % 1000 < 55, 1000000 + arrayFirstIndex(x -> x > number % 1000, [1, 3, 6, 10, 15, 21, 28, 36, 45, 55]),
        number % 200000) AS k, count() AS c
    FROM numbers(1000000) GROUP BY k ORDER BY c DESC LIMIT 10
)
SETTINGS enable_adaptive_aggregator = 0;
SELECT 'top-K', groupArray((k, c))
FROM
(
    SELECT if(number % 1000 < 55, 1000000 + arrayFirstIndex(x -> x > number % 1000, [1, 3, 6, 10, 15, 21, 28, 36, 45, 55]),
        number % 200000) AS k, count() AS c
    FROM numbers(1000000) GROUP BY k ORDER BY c DESC LIMIT 10
)
SETTINGS enable_adaptive_aggregator = 1, query_plan_enable_optimizations = 1, query_plan_aggregation_bucket_top_k = 1,
    query_plan_push_down_limit = 1, serialize_query_plan = 0, log_comment = 'top-K';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['AdaptiveAggregationLocalFreezes'] > 0 AS froze
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('unique keys', 'aggregates', 'string keys', 'states', 'wide states', 'wide aggregates', 'uniq states',
        'wide keys', 'frozen wide keys', 'one thread', 'four threads', 'repeated keys', 'wide repeated keys')
ORDER BY log_comment;

SELECT log_comment, ProfileEvents['AggregationBucketTopKConversions'] > 0 AS bucket_top_k
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'top-K';
