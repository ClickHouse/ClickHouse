-- Random settings limits: materialize_statistics_on_insert=(1, 1)
-- A hash join whose serial layout `parallel_hash_join_threshold` chose still runs a single-stream probe in `max_threads` streams,
-- unless the probe has no work for them.
-- https://github.com/ClickHouse/ClickHouse/issues/131379

SET enable_parallel_replicas = 0;
SET explain_query_plan_default = 'legacy';
SET query_plan_join_swap_table = 'false';
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_randomize = 0;
SET enable_join_runtime_filters = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET join_algorithm = 'direct,hash';
SET hash_join_layout = 'auto';
SET parallel_hash_join_threshold = 100000;
SET max_threads = 4;
SET max_block_size = 65409;
SET query_plan_read_in_order_through_join = 0;
SET query_plan_join_shard_by_pk_ranges = 0;
SET use_statistics = 1;

DROP TABLE IF EXISTS t_probe_width_dim;
DROP TABLE IF EXISTS t_probe_width_empty;
DROP TABLE IF EXISTS t_probe_width_no_stats;
DROP TABLE IF EXISTS t_probe_width_stats;
DROP TABLE IF EXISTS t_probe_width_memory;
DROP TABLE IF EXISTS t_probe_width_memory_one;
DROP TABLE IF EXISTS t_probe_width_arrays;
DROP TABLE IF EXISTS t_probe_width_grown;

-- 1000 rows with an estimate, below the threshold: the layout is serial.
CREATE TABLE t_probe_width_dim (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_probe_width_dim SELECT number, toString(number) FROM numbers(1000);
CREATE TABLE t_probe_width_empty (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_probe_width_no_stats (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO t_probe_width_no_stats SELECT number, number FROM numbers(100000);
CREATE TABLE t_probe_width_stats (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS auto_statistics_types = 'basic, uniq_v2', index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO t_probe_width_stats SELECT number, number % 3000 FROM numbers(30000);
CREATE TABLE t_probe_width_memory (k UInt64) ENGINE = Memory;
INSERT INTO t_probe_width_memory SELECT number FROM numbers(1000) SETTINGS max_insert_block_size = 1000000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
INSERT INTO t_probe_width_memory SELECT number + 1000 FROM numbers(1000) SETTINGS max_insert_block_size = 1000000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
CREATE TABLE t_probe_width_memory_one (k UInt64) ENGINE = Memory;
INSERT INTO t_probe_width_memory_one SELECT number FROM numbers(5000) SETTINGS max_insert_block_size = 1000000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
CREATE TABLE t_probe_width_arrays (k UInt64, a Array(UInt64)) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
INSERT INTO t_probe_width_arrays SELECT 1, range(100000);

-- Each query prints the number of `JoiningTransform` and `FillingRightJoinSide` processors (a `× N` group counts N):
-- the first is the probe width, the second tells the serial layout (1) from the parallel one (`max_threads`).

-- `numbers` is one stream without an estimate.
SELECT 'single-stream probe',
    sumIf(if(explain LIKE '%JoiningTransform × %', toUInt64(extract(explain, 'JoiningTransform × (\\d+)')), 1), explain LIKE '%JoiningTransform%'),
    sumIf(if(explain LIKE '%FillingRightJoinSide × %', toUInt64(extract(explain, 'FillingRightJoinSide × (\\d+)')), 1), explain LIKE '%FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE SELECT count() FROM numbers(1000000) AS l JOIN t_probe_width_dim AS r ON l.number = r.k);

SELECT trim(explain)
FROM (EXPLAIN PLAN actions = 1 SELECT count() FROM numbers(1000000) AS l JOIN t_probe_width_dim AS r ON l.number = r.k SETTINGS max_bytes_before_external_join = 1000000000)
WHERE trim(explain) LIKE 'Algorithm:%';
SELECT 'spilling allowed',
    sumIf(if(explain LIKE '%JoiningTransform × %', toUInt64(extract(explain, 'JoiningTransform × (\\d+)')), 1), explain LIKE '%JoiningTransform%'),
    sumIf(if(explain LIKE '%FillingRightJoinSide × %', toUInt64(extract(explain, 'FillingRightJoinSide × (\\d+)')), 1), explain LIKE '%FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE SELECT count() FROM numbers(1000000) AS l JOIN t_probe_width_dim AS r ON l.number = r.k SETTINGS max_bytes_before_external_join = 1000000000);

SELECT 'parallel layout',
    sumIf(if(explain LIKE '%JoiningTransform × %', toUInt64(extract(explain, 'JoiningTransform × (\\d+)')), 1), explain LIKE '%JoiningTransform%'),
    sumIf(if(explain LIKE '%FillingRightJoinSide × %', toUInt64(extract(explain, 'FillingRightJoinSide × (\\d+)')), 1), explain LIKE '%FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE SELECT count() FROM numbers(1000000) AS l JOIN t_probe_width_dim AS r ON l.number = r.k SETTINGS parallel_hash_join_threshold = 0);

-- The threshold did not choose an explicit serial layout.
SELECT 'explicit serial layout',
    sumIf(if(explain LIKE '%JoiningTransform × %', toUInt64(extract(explain, 'JoiningTransform × (\\d+)')), 1), explain LIKE '%JoiningTransform%'),
    sumIf(if(explain LIKE '%FillingRightJoinSide × %', toUInt64(extract(explain, 'FillingRightJoinSide × (\\d+)')), 1), explain LIKE '%FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE SELECT count() FROM numbers(1000000) AS l JOIN t_probe_width_dim AS r ON l.number = r.k SETTINGS hash_join_layout = 'serial');

-- The primary index bounds a point lookup to one granule, which fits in one block.
SELECT 'one-granule probe',
    sumIf(if(explain LIKE '%JoiningTransform × %', toUInt64(extract(explain, 'JoiningTransform × (\\d+)')), 1), explain LIKE '%JoiningTransform%'),
    sumIf(if(explain LIKE '%FillingRightJoinSide × %', toUInt64(extract(explain, 'FillingRightJoinSide × (\\d+)')), 1), explain LIKE '%FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE SELECT count() FROM t_probe_width_no_stats AS l JOIN t_probe_width_dim AS r ON l.v = r.k WHERE l.k = 5);
SELECT 'one-granule probe, smaller blocks',
    sumIf(if(explain LIKE '%JoiningTransform × %', toUInt64(extract(explain, 'JoiningTransform × (\\d+)')), 1), explain LIKE '%JoiningTransform%'),
    sumIf(if(explain LIKE '%FillingRightJoinSide × %', toUInt64(extract(explain, 'FillingRightJoinSide × (\\d+)')), 1), explain LIKE '%FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE SELECT count() FROM t_probe_width_no_stats AS l JOIN t_probe_width_dim AS r ON l.v = r.k WHERE l.k = 5 SETTINGS max_block_size = 1000);

-- A statistics estimate is not a bound.
SELECT 'statistics estimate, estimated', countIf(match(explain, 'l\\[\\d+\\] ⋈ '))
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t_probe_width_stats AS l JOIN t_probe_width_dim AS r ON l.k = r.k WHERE l.v = 7);
SELECT 'statistics estimate',
    sumIf(if(explain LIKE '%JoiningTransform × %', toUInt64(extract(explain, 'JoiningTransform × (\\d+)')), 1), explain LIKE '%JoiningTransform%'),
    sumIf(if(explain LIKE '%FillingRightJoinSide × %', toUInt64(extract(explain, 'FillingRightJoinSide × (\\d+)')), 1), explain LIKE '%FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE SELECT count() FROM t_probe_width_stats AS l JOIN t_probe_width_dim AS r ON l.k = r.k WHERE l.v = 7);

-- An array join can expand an index-derived count.
SELECT 'array join of a one-row probe',
    sumIf(if(explain LIKE '%JoiningTransform × %', toUInt64(extract(explain, 'JoiningTransform × (\\d+)')), 1), explain LIKE '%JoiningTransform%'),
    sumIf(if(explain LIKE '%FillingRightJoinSide × %', toUInt64(extract(explain, 'FillingRightJoinSide × (\\d+)')), 1), explain LIKE '%FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE SELECT count() FROM t_probe_width_arrays AS l ARRAY JOIN l.a AS x JOIN t_probe_width_dim AS r ON x = r.k);

-- Grouping sets can return more rows than their input.
SELECT 'grouping sets of a one-granule probe',
    sumIf(if(explain LIKE '%JoiningTransform × %', toUInt64(extract(explain, 'JoiningTransform × (\\d+)')), 1), explain LIKE '%JoiningTransform%'),
    sumIf(if(explain LIKE '%FillingRightJoinSide × %', toUInt64(extract(explain, 'FillingRightJoinSide × (\\d+)')), 1), explain LIKE '%FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE SELECT count() FROM (SELECT k, v FROM t_probe_width_no_stats WHERE k = 5 GROUP BY GROUPING SETS ((k), (v)) ORDER BY k, v LIMIT 1000000) AS l JOIN t_probe_width_dim AS r ON l.v = r.k);

-- Ties can return more rows than the limit.
SELECT 'ties of an index-derived count',
    sumIf(if(explain LIKE '%JoiningTransform × %', toUInt64(extract(explain, 'JoiningTransform × (\\d+)')), 1), explain LIKE '%JoiningTransform%'),
    sumIf(if(explain LIKE '%FillingRightJoinSide × %', toUInt64(extract(explain, 'FillingRightJoinSide × (\\d+)')), 1), explain LIKE '%FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE SELECT count() FROM (SELECT k, v FROM t_probe_width_no_stats ORDER BY intDiv(k, 1000000) LIMIT 10 WITH TIES) AS l JOIN t_probe_width_dim AS r ON l.v = r.k);

-- An exact row count bounds the probe, up to `max_block_size`.
SELECT 'exact count',
    sumIf(if(explain LIKE '%JoiningTransform × %', toUInt64(extract(explain, 'JoiningTransform × (\\d+)')), 1), explain LIKE '%JoiningTransform%'),
    sumIf(if(explain LIKE '%FillingRightJoinSide × %', toUInt64(extract(explain, 'FillingRightJoinSide × (\\d+)')), 1), explain LIKE '%FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE SELECT count() FROM t_probe_width_stats AS l JOIN t_probe_width_dim AS r ON l.k = r.k);
SELECT 'exact count, smaller blocks',
    sumIf(if(explain LIKE '%JoiningTransform × %', toUInt64(extract(explain, 'JoiningTransform × (\\d+)')), 1), explain LIKE '%JoiningTransform%'),
    sumIf(if(explain LIKE '%FillingRightJoinSide × %', toUInt64(extract(explain, 'FillingRightJoinSide × (\\d+)')), 1), explain LIKE '%FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE SELECT count() FROM t_probe_width_stats AS l JOIN t_probe_width_dim AS r ON l.k = r.k SETTINGS max_block_size = 1000);
SELECT 'exact count, Memory',
    sumIf(if(explain LIKE '%JoiningTransform × %', toUInt64(extract(explain, 'JoiningTransform × (\\d+)')), 1), explain LIKE '%JoiningTransform%'),
    sumIf(if(explain LIKE '%FillingRightJoinSide × %', toUInt64(extract(explain, 'FillingRightJoinSide × (\\d+)')), 1), explain LIKE '%FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE SELECT count() FROM t_probe_width_memory_one AS l JOIN t_probe_width_dim AS r ON l.k = r.k);

-- A row policy filters a `Memory` read inside the source, so its row count is not exact.
CREATE ROW POLICY p_probe_width ON t_probe_width_memory_one FOR SELECT USING k % 2 = 0 TO CURRENT_USER;
SELECT 'row policy, Memory',
    sumIf(if(explain LIKE '%JoiningTransform × %', toUInt64(extract(explain, 'JoiningTransform × (\\d+)')), 1), explain LIKE '%JoiningTransform%'),
    sumIf(if(explain LIKE '%FillingRightJoinSide × %', toUInt64(extract(explain, 'FillingRightJoinSide × (\\d+)')), 1), explain LIKE '%FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE SELECT count() FROM t_probe_width_memory_one AS l JOIN t_probe_width_dim AS r ON l.k = r.k);
DROP ROW POLICY p_probe_width ON t_probe_width_memory_one;

SELECT 'empty probe',
    sumIf(if(explain LIKE '%JoiningTransform × %', toUInt64(extract(explain, 'JoiningTransform × (\\d+)')), 1), explain LIKE '%JoiningTransform%'),
    sumIf(if(explain LIKE '%FillingRightJoinSide × %', toUInt64(extract(explain, 'FillingRightJoinSide × (\\d+)')), 1), explain LIKE '%FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE SELECT count() FROM t_probe_width_empty AS l JOIN t_probe_width_dim AS r ON l.k = r.k);

-- An empty right side empties an INNER join, but not a LEFT one.
SELECT 'empty right side, INNER',
    sumIf(if(explain LIKE '%JoiningTransform × %', toUInt64(extract(explain, 'JoiningTransform × (\\d+)')), 1), explain LIKE '%JoiningTransform%'),
    sumIf(if(explain LIKE '%FillingRightJoinSide × %', toUInt64(extract(explain, 'FillingRightJoinSide × (\\d+)')), 1), explain LIKE '%FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE SELECT count() FROM numbers(1000000) AS l INNER JOIN t_probe_width_empty AS r ON l.number = r.k);
SELECT 'empty right side, LEFT',
    sumIf(if(explain LIKE '%JoiningTransform × %', toUInt64(extract(explain, 'JoiningTransform × (\\d+)')), 1), explain LIKE '%JoiningTransform%'),
    sumIf(if(explain LIKE '%FillingRightJoinSide × %', toUInt64(extract(explain, 'FillingRightJoinSide × (\\d+)')), 1), explain LIKE '%FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE SELECT count() FROM numbers(1000000) AS l LEFT JOIN t_probe_width_empty AS r ON l.number = r.k);

-- A probe with several streams keeps them.
SELECT 'two-stream probe',
    sumIf(if(explain LIKE '%JoiningTransform × %', toUInt64(extract(explain, 'JoiningTransform × (\\d+)')), 1), explain LIKE '%JoiningTransform%'),
    sumIf(if(explain LIKE '%FillingRightJoinSide × %', toUInt64(extract(explain, 'FillingRightJoinSide × (\\d+)')), 1), explain LIKE '%FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE SELECT count() FROM t_probe_width_memory AS l JOIN t_probe_width_dim AS r ON l.k = r.k SETTINGS max_block_size = 1000);

-- A remote right side has no estimate, so the first run is parallel and its cached size makes the next one serial.
SET collect_hash_table_stats_during_joins = 1, use_hash_table_stats_for_join_reordering = 1;
SET prefer_localhost_replica = 0;
SELECT count() FROM numbers(1000000) AS l JOIN (SELECT * FROM remote('127.0.0.1', currentDatabase(), t_probe_width_dim)) AS r ON toString(l.number) = r.v FORMAT Null;
SELECT 'serial layout from cached stats',
    sumIf(if(explain LIKE '%JoiningTransform × %', toUInt64(extract(explain, 'JoiningTransform × (\\d+)')), 1), explain LIKE '%JoiningTransform%'),
    sumIf(if(explain LIKE '%FillingRightJoinSide × %', toUInt64(extract(explain, 'FillingRightJoinSide × (\\d+)')), 1), explain LIKE '%FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE SELECT count() FROM numbers(1000000) AS l JOIN (SELECT * FROM remote('127.0.0.1', currentDatabase(), t_probe_width_dim)) AS r ON toString(l.number) = r.v);

-- A size cached by an earlier run does not make the count of this one exact.
CREATE TABLE t_probe_width_grown (k UInt64) ENGINE = Memory;
INSERT INTO t_probe_width_grown SELECT number FROM numbers(30000) SETTINGS max_insert_block_size = 1000000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SELECT count() FROM t_probe_width_dim AS l JOIN t_probe_width_grown AS r ON l.k = r.k FORMAT Null;
TRUNCATE TABLE t_probe_width_grown;
INSERT INTO t_probe_width_grown SELECT number FROM numbers(100000) SETTINGS max_block_size = 1000000, max_insert_block_size = 1000000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SELECT 'cached size of a grown probe, cache hit', countIf(explain LIKE '%r[cache~30000] ⋈ %')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t_probe_width_dim AS l JOIN t_probe_width_grown AS r ON l.k = r.k SETTINGS query_plan_join_swap_table = 'true');
SELECT 'cached size of a grown probe',
    sumIf(if(explain LIKE '%JoiningTransform × %', toUInt64(extract(explain, 'JoiningTransform × (\\d+)')), 1), explain LIKE '%JoiningTransform%'),
    sumIf(if(explain LIKE '%FillingRightJoinSide × %', toUInt64(extract(explain, 'FillingRightJoinSide × (\\d+)')), 1), explain LIKE '%FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE SELECT count() FROM t_probe_width_dim AS l JOIN t_probe_width_grown AS r ON l.k = r.k SETTINGS query_plan_join_swap_table = 'true');
SET collect_hash_table_stats_during_joins = 0, use_hash_table_stats_for_join_reordering = 0;

-- Results do not change, and RIGHT and FULL joins emit each unmatched right row once.
SELECT count(), sum(cityHash64(l.number, r.v)) FROM numbers(1000000) AS l JOIN t_probe_width_dim AS r ON l.number = r.k;
SELECT count(), sum(cityHash64(l.number, r.v)) FROM numbers(1000000) AS l JOIN t_probe_width_dim AS r ON l.number = r.k SETTINGS parallel_hash_join_threshold = 0;
SELECT count(), sum(cityHash64(r.k, r.v, l.number)) FROM numbers(500) AS l RIGHT JOIN t_probe_width_dim AS r ON l.number = r.k;
SELECT count(), sum(cityHash64(r.k, r.v, l.number)) FROM numbers(500, 1000) AS l FULL JOIN t_probe_width_dim AS r ON l.number = r.k;

DROP TABLE t_probe_width_dim;
DROP TABLE t_probe_width_empty;
DROP TABLE t_probe_width_no_stats;
DROP TABLE t_probe_width_stats;
DROP TABLE t_probe_width_memory;
DROP TABLE t_probe_width_memory_one;
DROP TABLE t_probe_width_arrays;
DROP TABLE t_probe_width_grown;
