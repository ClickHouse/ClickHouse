-- Parallel `LIMIT BY` without `ORDER BY` scatters the streams into partitions by the hash of the keys, so
-- every partition holds whole groups. Before the scatter, every stream drops the rows of the keys that
-- already passed the window on it, with a small cache of the keys seen last. Without `ORDER BY` any rows of a
-- key that fit the window are valid, so the queries return the keys only: their number and checksum do not
-- depend on the chosen rows, and they equal those of the serial `LIMIT BY`, which the reference holds.

SET allow_parallel_limit_by = 1, max_threads = 4, max_block_size = 1024;
-- The free-memory limit would lower the stream count on a loaded server, and one stream is not scattered.
SET max_threads_min_free_memory_per_thread = 0;

-- The key layouts of the cache: one number, two numbers that take 16 bytes, and a string. The string keys
-- come in pairs, so the cache keeps dropping rows, and they are long and many, so the cache compacts the
-- bytes of the keys it replaced. A string longer than 256 bytes passes without a lookup.
SELECT 'one number', count(), sum(cityHash64(k)) FROM (SELECT number % 1000 AS k FROM numbers_mt(100000) LIMIT 2 OFFSET 1 BY k);
SELECT 'two keys', count(), sum(cityHash64(a, b)) FROM (SELECT toUInt64(number % 100) AS a, toUInt64(number % 7) AS b FROM numbers_mt(100000) LIMIT 1 BY a, b);
SELECT 'String', count(), sum(cityHash64(k)) FROM (SELECT concat(repeat('x', 100), toString(intDiv(number, 2))) AS k FROM numbers_mt(600000) LIMIT 1 BY k);
SELECT 'long String', count(), sum(cityHash64(k)) FROM (SELECT repeat(toString(number % 100), 300) AS k FROM numbers_mt(100000) LIMIT 1 BY k);

-- A `Nullable` key has no cache, so its rows are scattered as they come, from at most 16 streams.
SELECT 'Nullable', count(), sum(cityHash64(k)) FROM (SELECT toNullable(number % 1000) AS k FROM numbers_mt(100000) LIMIT 2 BY k)
SETTINGS max_threads = 32;

-- An outer `LIMIT` needs the first rows as they come, so the scatter passes them on without merging them
-- into larger blocks.
SELECT 'outer LIMIT', count() FROM (SELECT number % 1000 AS k FROM numbers_mt(100000) LIMIT 1 BY k LIMIT 10);

-- The scatter shows in the pipeline, and the setting turns it off.
SELECT 'scattered', count() > 0 FROM (EXPLAIN PIPELINE SELECT number % 1000 AS k FROM numbers_mt(100000) LIMIT 1 BY k)
WHERE explain LIKE '%ScatterByPartitionTransform%';
SELECT 'not scattered', count() FROM (EXPLAIN PIPELINE SELECT number % 1000 AS k FROM numbers_mt(100000) LIMIT 1 BY k SETTINGS allow_parallel_limit_by = 0)
WHERE explain LIKE '%ScatterByPartitionTransform%';
-- `EXPLAIN` shows that the `LIMIT BY` may run in parallel, that it holds back the rows before its scatter, and
-- that its scatter drops the rows of a key after its first rows on a stream. `LIMIT 0 BY` reads no rows of a
-- group, so its scatter has no filter.
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT number % 1000 AS k FROM numbers_mt(100000) LIMIT 1 BY k)
WHERE explain LIKE '%Parallel: 1%' OR explain LIKE '%Coalesce before scatter: 1%' OR explain LIKE '%Recent keys filter%'
SETTINGS explain_query_plan_default = 'legacy';
SELECT 'empty window', countIf(explain LIKE '%Parallel: 1%'), countIf(explain LIKE '%Recent keys filter%')
FROM (EXPLAIN actions = 1 SELECT number % 1000 AS k FROM numbers_mt(100000) LIMIT 0 BY k) SETTINGS explain_query_plan_default = 'legacy';
SELECT 'JSON', explain LIKE '%"Parallel": true,%"Coalesce before scatter": true,%"Recent keys filter in scatter": true,%'
FROM (EXPLAIN json = 1, actions = 1 SELECT number % 1000 AS k FROM numbers_mt(100000) LIMIT 1 BY k);

-- The cache stops looking up keys that do not repeat, and keeps looking them up while they do. While it is
-- paused, it watches a sample of the keys, which the unique keys do not resume. A paused cache also retries
-- after a million rows: the last query reads more than that on every stream, and no key repeats within the
-- reach of the cache.
SELECT count() FROM (SELECT concat('k', toString(number)) AS k FROM numbers_mt(400000) LIMIT 1 BY k) SETTINGS max_block_size = 8192, log_comment = '06057_parallel_limit_by/unique';
SELECT count() FROM (SELECT number % 100 AS k FROM numbers_mt(200000) LIMIT 1 BY k) SETTINGS max_block_size = 8192, log_comment = '06057_parallel_limit_by/repeated';
SELECT count() FROM (SELECT number % 500000 AS a, intDiv(number, 3000000) AS b FROM numbers_mt(3000000) LIMIT 1 BY a, b)
SETTINGS max_threads = 2, max_block_size = 65536, log_comment = '06057_parallel_limit_by/retry';
SYSTEM FLUSH LOGS query_log;
SELECT 'unique keys pause the cache', ProfileEvents['RecentKeysFilterPaused'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06057_parallel_limit_by/unique' AND event_date >= yesterday();
SELECT 'repeated keys drop rows', ProfileEvents['RecentKeysFilterDroppedRows'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06057_parallel_limit_by/repeated' AND event_date >= yesterday();
-- Two streams of three million rows pause at least three times in total.
SELECT 'the cache retries', ProfileEvents['RecentKeysFilterPaused'] > 2
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06057_parallel_limit_by/retry' AND event_date >= yesterday();

-- A table partitioned by a function of the key can be read one partition per stream instead, which needs no
-- scatter by hash. A cost rule, the one that `DISTINCT` uses, decides between the two: eight even
-- partitions are read one per stream, unless there are more of them than
-- `max_number_of_partitions_for_independent_limit_by`, or unless `force_limit_by_partitions_independently`
-- forces the reading anyway. Parallel replicas do not read the partitions one per stream, so the plans are
-- checked on a local read.
CREATE TABLE limit_by_partitions (k UInt64) ENGINE = MergeTree ORDER BY tuple() PARTITION BY k % 8;
INSERT INTO limit_by_partitions SELECT number % 1000 FROM numbers(100000);
SELECT 'by partitions', count(), sum(cityHash64(k)) FROM (SELECT k FROM limit_by_partitions LIMIT 2 BY k);
SELECT 'by partitions: scattered by hash', count() FROM (EXPLAIN PIPELINE SELECT k FROM limit_by_partitions LIMIT 2 BY k
SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%ScatterByPartitionTransform%';
SELECT 'too many partitions', count(), sum(cityHash64(k)) FROM (SELECT k FROM limit_by_partitions LIMIT 2 BY k)
SETTINGS max_number_of_partitions_for_independent_limit_by = 4;
SELECT 'too many partitions: scattered by hash', count() > 0 FROM (EXPLAIN PIPELINE SELECT k FROM limit_by_partitions LIMIT 2 BY k
SETTINGS max_number_of_partitions_for_independent_limit_by = 4) WHERE explain LIKE '%ScatterByPartitionTransform%';
SELECT 'forced: scattered by hash', count() FROM (EXPLAIN PIPELINE SELECT k FROM limit_by_partitions LIMIT 2 BY k
SETTINGS max_number_of_partitions_for_independent_limit_by = 4, force_limit_by_partitions_independently = 1, enable_parallel_replicas = 0)
WHERE explain LIKE '%ScatterByPartitionTransform%';
DROP TABLE limit_by_partitions;
