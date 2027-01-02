-- `query_plan_join_shard_by_partitions`: with fewer partitions to read than streams, every partition is a
-- group, and the streams are divided between the groups by their sizes. A group is joined as a join which
-- is not sharded is: its streams build and probe the join of the group.

SET enable_analyzer = 1;
SET max_threads = 8;
-- The free-memory limiter would lower `max_threads` under load.
SET max_threads_min_free_memory_per_thread = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
-- The other sharding pass takes the joins it can shard first.
SET query_plan_join_shard_by_pk_ranges = 0;
SET join_algorithm = 'hash';
SET max_bytes_ratio_before_external_join = 0;

DROP TABLE IF EXISTS jbp_l;
DROP TABLE IF EXISTS jbp_r;

-- The sizes of the groups are counted in granules.
CREATE TABLE jbp_l (d Date, k UInt32, v UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY v SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
CREATE TABLE jbp_r (d Date, k UInt32, w UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY w SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';

-- January and February of the same size in the left table, February and March in the right one.
INSERT INTO jbp_l SELECT toDate('2026-01-01') + number % 28, number % 101, number FROM numbers(50000);
INSERT INTO jbp_l SELECT toDate('2026-02-01') + number % 28, number % 101, number + 50000 FROM numbers(50000);
INSERT INTO jbp_r SELECT toDate('2026-02-01') + number % 28, number % 97, number FROM numbers(10000);
INSERT INTO jbp_r SELECT toDate('2026-03-01') + number % 28, number % 97, number + 10000 FROM numbers(10000);

SELECT 'the streams of the groups';
-- The order of the sides of a join depends on randomized settings, so the keys of `Sharding` are printed sorted.
-- Two partitions of the same size, eight streams: four for each.
SELECT if(explain LIKE '%Sharding%', 'Sharding: ' || arrayStringConcat(arraySort(extractAll(explain, '__table\\d+\\.\\w+')), ', '), extract(explain, 'Streams of shards: .*'))
FROM (EXPLAIN actions = 1 SELECT * FROM jbp_l AS l LEFT JOIN (SELECT * FROM jbp_r WHERE w >= 30000) AS r ON l.d = r.d AND l.k = r.k)
WHERE explain LIKE '%Sharding%' OR explain LIKE '%Streams of shards%'
SETTINGS query_plan_join_shard_by_partitions = 1;

-- Three partitions for a `FULL JOIN`: every one is a group, they have the eight streams together.
WITH arrayMap(x -> toUInt64(x), extractAll(extract(explain, 'Streams of shards: .*'), '\\d+')) AS streams
SELECT length(streams), arraySum(streams), arrayMin(streams) >= 1
FROM (EXPLAIN actions = 1 SELECT * FROM jbp_l AS l FULL JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k)
WHERE explain LIKE '%Streams of shards%'
SETTINGS query_plan_join_shard_by_partitions = 1;

-- One partition in common for an `INNER JOIN`: one group of all the streams, the other partitions are not read.
SELECT extract(explain, 'Streams of shards: .*')
FROM (EXPLAIN actions = 1 SELECT * FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k)
WHERE explain LIKE '%Streams of shards%'
SETTINGS query_plan_join_shard_by_partitions = 1;

-- No partition in common for a `LEFT JOIN`: one group of all the streams, the partition of the right table is not read.
SELECT extract(explain, 'Streams of shards: .*')
FROM (EXPLAIN actions = 1 SELECT * FROM (SELECT * FROM jbp_l WHERE d < '2026-02-01') AS l LEFT JOIN (SELECT * FROM jbp_r WHERE d >= '2026-03-01') AS r ON l.d = r.d AND l.k = r.k)
WHERE explain LIKE '%Streams of shards%'
SETTINGS query_plan_join_shard_by_partitions = 1;

-- A read which reads by the threads of the I/O pool has more streams than output ports: the ports are divided.
SELECT extract(explain, 'Streams of shards: .*')
FROM (EXPLAIN actions = 1 SELECT * FROM jbp_l AS l LEFT JOIN (SELECT * FROM jbp_r WHERE w >= 30000) AS r ON l.d = r.d AND l.k = r.k)
WHERE explain LIKE '%Streams of shards%'
SETTINGS query_plan_join_shard_by_partitions = 1, max_streams_for_merge_tree_reading = 64, allow_asynchronous_read_from_io_pool_for_merge_tree = 1;

-- A large partition and a small one (what is read of February is one granule of each table): the large one gets more streams.
INSERT INTO jbp_r SELECT toDate('2026-01-01') + number % 28, number % 97, number + 20000 FROM numbers(10);
WITH arrayMap(x -> toUInt64(x), extractAll(extract(explain, 'Streams of shards: .*'), '\\d+')) AS streams
SELECT length(streams), arraySum(streams), streams[1] > streams[2], streams[2] >= 1
FROM (EXPLAIN actions = 1 SELECT * FROM (SELECT * FROM jbp_l WHERE v < 50010) AS l INNER JOIN (SELECT * FROM jbp_r WHERE w < 10 OR w >= 20000) AS r ON l.d = r.d AND l.k = r.k)
WHERE explain LIKE '%Streams of shards%'
SETTINGS query_plan_join_shard_by_partitions = 1;
ALTER TABLE jbp_r DROP PARTITION 202601;

SELECT 'results';
-- Every query runs with the optimization off and on, the rows must be equal.
-- The join of a group is built by one stream (`serial`) or by the streams of the group (`parallel`).
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0, hash_join_layout = 'serial';
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, hash_join_layout = 'serial';
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, hash_join_layout = 'parallel';
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, max_streams_for_merge_tree_reading = 64, allow_asynchronous_read_from_io_pool_for_merge_tree = 1;

SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l LEFT JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0, hash_join_layout = 'serial';
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l LEFT JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, hash_join_layout = 'serial';
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l LEFT JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, hash_join_layout = 'parallel';

SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l RIGHT JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0, hash_join_layout = 'serial';
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l RIGHT JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, hash_join_layout = 'serial';
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l RIGHT JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, hash_join_layout = 'parallel';

SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l FULL JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0, hash_join_layout = 'serial';
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l FULL JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, hash_join_layout = 'serial';
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l FULL JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, hash_join_layout = 'parallel';

SELECT 'results with runtime filters';
-- The filter is one for all the groups, the streams of every group wait for it.
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0, enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, enable_join_seal_gated_reading = 0;
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, enable_join_seal_gated_reading = 1;

SELECT 'results when the groups spill';
-- The streams of a group share the join of the group, which switches to the external join. The share of
-- a group of the threshold is in proportion to its streams, but a threshold as small as this one is not
-- divided: the share of a group of one stream would be below the size of a hash table of a few rows.
SET max_bytes_before_external_join = 300000;

SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l FULL JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0, hash_join_layout = 'serial';
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l FULL JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, hash_join_layout = 'serial', log_comment = '06001_join_by_partitions_streams_spill_serial';
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l FULL JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, hash_join_layout = 'parallel', log_comment = '06001_join_by_partitions_streams_spill_parallel';

SET max_bytes_before_external_join = 0;

SELECT 'a read in order';
-- The parts of a group are merged into one stream, so a group has one stream.
SELECT v, w FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k ORDER BY v, w LIMIT 5
SETTINGS query_plan_join_shard_by_partitions = 0;
SELECT v, w FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k ORDER BY v, w LIMIT 5
SETTINGS query_plan_join_shard_by_partitions = 1;

SELECT 'the partitions which only one table has are not read';
SELECT count() FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0, enable_join_runtime_filters = 0, log_comment = '06001_join_by_partitions_streams_off' FORMAT Null;
SELECT count() FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, enable_join_runtime_filters = 0, log_comment = '06001_join_by_partitions_streams_on' FORMAT Null;

SYSTEM FLUSH LOGS query_log;

-- All the 120000 rows of the two tables, or only February: 60000 rows.
SELECT sumIf(read_rows, log_comment = '06001_join_by_partitions_streams_off') >= 120000, sumIf(read_rows, log_comment = '06001_join_by_partitions_streams_on') < 100000
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment IN ('06001_join_by_partitions_streams_off', '06001_join_by_partitions_streams_on');

SELECT 'the groups spilled';
SELECT log_comment, ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] >= 1
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment IN ('06001_join_by_partitions_streams_spill_serial', '06001_join_by_partitions_streams_spill_parallel')
ORDER BY log_comment;

DROP TABLE jbp_l;
DROP TABLE jbp_r;
