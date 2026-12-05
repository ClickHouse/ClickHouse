-- The adaptive bucket merge squashes the small chunks of a final result without aggregate states across the buckets
-- that a source claims. With 8 sources and 8 output streams a chunk ends once it holds 65409 / 8 = 8176 rows or
-- 1 MiB / 8 = 128 KiB, and a chunk that holds either is passed on as it is. So 200000 narrow keys give 23 to 32 chunks
-- (37 to 45 when three 8-byte columns reach 128 KiB first) and 100000 groups of 2-element arrays 18 to 32, instead of
-- one per bucket, while 40000 keys of 2 KB keep one chunk per bucket. One thread ends a chunk before it would exceed
-- `max_block_size` rows: 4 chunks. A result of states, with states in its key, or with a `Dynamic` column, which can
-- hold states, keeps a chunk per bucket; a `Map` key, whose types are fixed, does not. Each cell compares its result with the ordinary aggregation (the `Dynamic` one
-- with its rows computed directly: the ordinary aggregation of its states takes about 1 GB), and counts the chunks that
-- reach the next step: every row adds the reciprocal of its block size.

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
SELECT 'unique keys', round(sum(1 / blockSize())) BETWEEN 23 AND 32
FROM (SELECT number AS k FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'unique keys';

SELECT 'aggregates', count(), sum(cityHash64(*))
FROM (SELECT number AS k, count(), sum(number), max(number) FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 0;
SELECT 'aggregates', count(), sum(cityHash64(*))
FROM (SELECT number AS k, count(), sum(number), max(number) FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1;
SELECT 'aggregates', round(sum(1 / blockSize())) BETWEEN 34 AND 48
FROM (SELECT number AS k, count() AS c, sum(number) AS s, max(number) AS m FROM numbers(200000) GROUP BY k)
WHERE c + s + m > 0
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'aggregates';

SELECT 'string keys', count(), sum(cityHash64(*))
FROM (SELECT toString(number) AS k, count() FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 0;
SELECT 'string keys', count(), sum(cityHash64(*))
FROM (SELECT toString(number) AS k, count() FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1;
SELECT 'string keys', round(sum(1 / blockSize())) BETWEEN 23 AND 32
FROM (SELECT toString(number) AS k FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'string keys';

SELECT 'arrays', count(), sum(cityHash64(*))
FROM (SELECT number % 100000 AS k, arraySort(groupArray(number)) FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 0;
SELECT 'arrays', count(), sum(cityHash64(*))
FROM (SELECT number % 100000 AS k, arraySort(groupArray(number)) FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1;
SELECT 'arrays', round(sum(1 / blockSize())) BETWEEN 18 AND 32
FROM (SELECT number % 100000 AS k, groupArray(number) AS a FROM numbers(200000) GROUP BY k)
WHERE length(a) > 0
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'arrays';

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

SELECT 'wide keys', count(), sum(cityHash64(*))
FROM (SELECT concat(toString(number), repeat('x', 2000)) AS s FROM numbers(40000) GROUP BY s)
SETTINGS enable_adaptive_aggregator = 0;
SELECT 'wide keys', count(), sum(cityHash64(*))
FROM (SELECT concat(toString(number), repeat('x', 2000)) AS s FROM numbers(40000) GROUP BY s)
SETTINGS enable_adaptive_aggregator = 1;
SELECT 'wide keys', round(sum(1 / blockSize()))
FROM (SELECT concat(toString(number), repeat('x', 2000)) AS s FROM numbers(40000) GROUP BY s)
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'wide keys';

SELECT 'state keys', count(), sum(cityHash64(finalizeAggregation(s)))
FROM (SELECT s FROM (SELECT sumState(number) AS s FROM numbers(200000) GROUP BY number) GROUP BY s)
SETTINGS enable_adaptive_aggregator = 0;
SELECT 'state keys', count(), sum(cityHash64(finalizeAggregation(s)))
FROM (SELECT s FROM (SELECT sumState(number) AS s FROM numbers(200000) GROUP BY number) GROUP BY s)
SETTINGS enable_adaptive_aggregator = 1;
SELECT 'state keys', round(sum(1 / blockSize()))
FROM (SELECT s FROM (SELECT sumState(number) AS s FROM numbers(200000) GROUP BY number) GROUP BY s)
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'state keys';

SELECT 'dynamic', count(), sum(cityHash64(number % 200000, toString(number)))
FROM numbers(200000);
SELECT 'dynamic', count(), sum(cityHash64(k, toString(d)))
FROM (SELECT number % 200000 AS k, any(number::Dynamic) AS d FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1;
SELECT 'dynamic', round(sum(1 / blockSize()))
FROM (SELECT number % 200000 AS k, any(number::Dynamic) AS d FROM numbers(200000) GROUP BY k)
WHERE isNotNull(d)
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'dynamic';

SELECT 'map keys', count(), sum(cityHash64(*))
FROM (SELECT map(number, number) AS m FROM numbers(200000) GROUP BY m)
SETTINGS enable_adaptive_aggregator = 0;
SELECT 'map keys', count(), sum(cityHash64(*))
FROM (SELECT map(number, number) AS m FROM numbers(200000) GROUP BY m)
SETTINGS enable_adaptive_aggregator = 1;
SELECT 'map keys', round(sum(1 / blockSize())) BETWEEN 32 AND 48
FROM (SELECT map(number, number) AS m FROM numbers(200000) GROUP BY m)
SETTINGS enable_adaptive_aggregator = 1, optimize_injective_functions_in_group_by = 0, log_comment = 'map keys';

SELECT 'one thread', count(), sum(cityHash64(*))
FROM (SELECT number AS k FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 0, max_threads = 1;
SELECT 'one thread', count(), sum(cityHash64(*))
FROM (SELECT number AS k FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1, max_threads = 1;
SELECT 'one thread', round(sum(1 / blockSize())), max(blockSize()) <= 65409
FROM (SELECT number AS k FROM numbers(200000) GROUP BY k)
SETTINGS enable_adaptive_aggregator = 1, max_threads = 1, log_comment = 'one thread';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['AdaptiveAggregationLocalFreezes'] > 0 AS froze
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('unique keys', 'aggregates', 'string keys', 'arrays', 'states', 'wide keys', 'state keys', 'dynamic',
        'map keys', 'one thread')
ORDER BY log_comment;
