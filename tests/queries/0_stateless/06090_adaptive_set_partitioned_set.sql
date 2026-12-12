-- A partitioned set keeps its keys in one array of cells, and the top bits of the hash of a key give its home cell:
-- - `UInt64` keys within a span of 4 billion take cells of 4 bytes that hold the distance from the smallest key, and a
--   lookup first checks that a key lies between the smallest and the largest key. Some probes of `keys_in_order` lie
--   above the largest key.
-- - Cells of 8 bytes hold the keys and keep the key 0 apart. They check the bounds only when the keys span less than
--   half of all values.
-- - Probes that come in runs take the answer of the first probe of their run.
-- Each count matches the ordinary set.

SET enable_adaptive_set = 1, max_threads = 4, max_threads_min_free_memory_per_thread = 0;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS keys_in_order;
CREATE TABLE keys_in_order (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
INSERT INTO keys_in_order SELECT number * 4999 FROM numbers(500000);

SELECT 'cells of 4 bytes', count() FROM keys_in_order WHERE k IN (SELECT number * 9998 FROM numbers(200000))
SETTINGS force_primary_key = 1;
SELECT 'cells of 8 bytes, within half of the values', count() FROM keys_in_order WHERE k IN (SELECT number * 49990 FROM numbers(200000))
SETTINGS force_primary_key = 1;

DROP TABLE keys_in_order;

-- Probes of the key 0, which a set of cells of 8 bytes may have or not, and probes in runs of 8.
SELECT 'key 0', countIf(x IN (SELECT if(number = 0, 0, intHash64(number)) FROM numbers(200000))), countIf(x IN (SELECT intHash64(number + 1) FROM numbers(200000)))
FROM (SELECT if(number % 2 = 0, 0, intHash64(number)) AS x FROM numbers(20000));
SELECT 'probes in runs', count() FROM numbers(400000) WHERE intDiv(number, 8) * 4999 IN (SELECT number * 9998 FROM numbers(200000));
