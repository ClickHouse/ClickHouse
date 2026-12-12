-- Parallel `LIMIT BY` over streams that are read in the order of the `LIMIT BY` keys: every stream keeps the
-- first rows of each group, these rows are scattered by the hash of the keys, and every partition limits its
-- own groups. A key has rows in several streams, so the partitions apply the offset and the limit to the rows
-- of all streams. The queries return the keys only: their number and checksum do not depend on the chosen
-- rows, and they equal those of the serial `LIMIT BY`, which the reference holds.

SET allow_parallel_limit_by = 1, optimize_limit_by_in_order = 1, max_threads = 4, max_block_size = 1024;
-- The free-memory limit would lower the stream count on a loaded server, and one stream is not scattered.
SET max_threads_min_free_memory_per_thread = 0;
-- The small table is read in several streams.
SET merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1;

CREATE TABLE limit_by_in_order (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;
SYSTEM STOP MERGES limit_by_in_order;
-- Every part holds every key, so the rows of a key reach several streams.
INSERT INTO limit_by_in_order SELECT number % 1000 FROM numbers(10000);
INSERT INTO limit_by_in_order SELECT number % 1000 FROM numbers(10000);
INSERT INTO limit_by_in_order SELECT number % 1000 FROM numbers(10000);

SELECT 'offset', count(), sum(cityHash64(k)) FROM (SELECT k FROM limit_by_in_order LIMIT 2 OFFSET 1 BY k);
-- An outer `LIMIT` needs the first rows as they come.
SELECT 'outer LIMIT', count() FROM (SELECT k FROM limit_by_in_order LIMIT 1 BY k LIMIT 10);

-- The pipeline: the sorted transform on every stream, then the scatter, then the transform of every
-- partition. Parallel replicas do not read in order, so the plan is checked on a local read.
SELECT replaceRegexpOne(explain, '^ *(External)?(\\w+).*', '\\2')
FROM (EXPLAIN PIPELINE SELECT k FROM limit_by_in_order LIMIT 1 BY k SETTINGS enable_parallel_replicas = 0)
WHERE explain LIKE '%LimitBy%Transform%' OR explain LIKE '%ScatterByPartitionTransform%';
SELECT 'not scattered', count() FROM (EXPLAIN PIPELINE SELECT k FROM limit_by_in_order LIMIT 1 BY k SETTINGS allow_parallel_limit_by = 0)
WHERE explain LIKE '%ScatterByPartitionTransform%';
-- A sorted stream passes at most the first rows of every group, so the scatter has no filter.
SELECT 'no filter in the scatter', countIf(explain LIKE '%Parallel: 1%'), countIf(explain LIKE '%Recent keys filter%')
FROM (EXPLAIN actions = 1 SELECT k FROM limit_by_in_order LIMIT 1 BY k SETTINGS enable_parallel_replicas = 0)
SETTINGS explain_query_plan_default = 'legacy';

DROP TABLE limit_by_in_order;
