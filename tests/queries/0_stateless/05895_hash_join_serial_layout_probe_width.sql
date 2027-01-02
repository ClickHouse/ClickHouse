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
DROP TABLE IF EXISTS t_probe_width_one_block;
DROP TABLE IF EXISTS t_probe_width_facts;
DROP TABLE IF EXISTS t_probe_width_facts_small;
DROP TABLE IF EXISTS t_probe_width_spill_dim;
DROP TABLE IF EXISTS t_probe_width_spill_probe;
DROP TABLE IF EXISTS t_probe_width_facts_one_block;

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

-- Each query prints the number of `JoiningTransform` and `FillingRightJoinSide` processors:
-- the first is the probe width, the second tells the serial layout (1) from the parallel one (`max_threads`).

-- `numbers` is one stream without an estimate.
SELECT 'single-stream probe', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM numbers(1000000) AS l JOIN t_probe_width_dim AS r ON l.number = r.k);

SELECT trim(explain)
FROM (EXPLAIN PLAN actions = 1 SELECT count() FROM numbers(1000000) AS l JOIN t_probe_width_dim AS r ON l.number = r.k SETTINGS max_bytes_before_external_join = 1000000000)
WHERE trim(explain) LIKE 'Algorithm:%';
SELECT 'spilling allowed', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM numbers(1000000) AS l JOIN t_probe_width_dim AS r ON l.number = r.k SETTINGS max_bytes_before_external_join = 1000000000);

SELECT 'parallel layout', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM numbers(1000000) AS l JOIN t_probe_width_dim AS r ON l.number = r.k SETTINGS parallel_hash_join_threshold = 0);

-- The threshold did not choose an explicit serial layout.
SELECT 'explicit serial layout', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM numbers(1000000) AS l JOIN t_probe_width_dim AS r ON l.number = r.k SETTINGS hash_join_layout = 'serial');

-- The primary index bounds a point lookup to one granule, which fits in one block.
SELECT 'one-granule probe', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM t_probe_width_no_stats AS l JOIN t_probe_width_dim AS r ON l.v = r.k WHERE l.k = 5);
SELECT 'one-granule probe, smaller blocks', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM t_probe_width_no_stats AS l JOIN t_probe_width_dim AS r ON l.v = r.k WHERE l.k = 5 SETTINGS max_block_size = 1000);

-- A statistics estimate is not a bound.
SELECT 'statistics estimate, estimated', countIf(match(explain, 'l\\[\\d+\\] ⋈ '))
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t_probe_width_stats AS l JOIN t_probe_width_dim AS r ON l.k = r.k WHERE l.v = 7);
SELECT 'statistics estimate', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM t_probe_width_stats AS l JOIN t_probe_width_dim AS r ON l.k = r.k WHERE l.v = 7);

-- An estimate of at most one row is trusted anyway.
SELECT 'statistics estimate of no rows, estimated', countIf(explain LIKE '%l[0] ⋈ %')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t_probe_width_stats AS l JOIN t_probe_width_dim AS r ON l.k = r.k WHERE l.v = 100000);
SELECT 'statistics estimate of no rows', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM t_probe_width_stats AS l JOIN t_probe_width_dim AS r ON l.k = r.k WHERE l.v = 100000);

-- An array join can expand an index-derived count.
SELECT 'array join of a one-row probe', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM t_probe_width_arrays AS l ARRAY JOIN l.a AS x JOIN t_probe_width_dim AS r ON x = r.k);

-- Grouping sets can return more rows than their input.
SELECT 'grouping sets of a one-granule probe', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM (SELECT k, v FROM t_probe_width_no_stats WHERE k = 5 GROUP BY GROUPING SETS ((k), (v)) ORDER BY k, v LIMIT 1000000) AS l JOIN t_probe_width_dim AS r ON l.v = r.k);

-- Ties can return more rows than the limit.
SELECT 'ties of an index-derived count', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM (SELECT k, v FROM t_probe_width_no_stats ORDER BY intDiv(k, 1000000) LIMIT 10 WITH TIES) AS l JOIN t_probe_width_dim AS r ON l.v = r.k);

-- `EXCEPT` is estimated at the middle of the possible range, so it can return more rows than the estimate.
SELECT 'EXCEPT of an index-derived count, estimated', countIf(explain LIKE '%l[no_stats~50000] ⋈ %')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1 SELECT count() FROM (SELECT k, v FROM t_probe_width_no_stats EXCEPT ALL SELECT k, v FROM t_probe_width_no_stats) AS l JOIN t_probe_width_dim AS r ON l.v = r.k);
SELECT 'EXCEPT of an index-derived count', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM (SELECT k, v FROM t_probe_width_no_stats EXCEPT ALL SELECT k, v FROM t_probe_width_no_stats) AS l JOIN t_probe_width_dim AS r ON l.v = r.k);
SELECT 'UNION ALL of an index-derived count and an EXCEPT, estimated', countIf(toUInt64OrZero(extract(explain, 'l\\[no_stats~(\\d+)\\] ⋈ ')) BETWEEN 50000 AND 65409)
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1 SELECT count() FROM (SELECT k, v FROM (SELECT k, v FROM t_probe_width_no_stats WHERE k = 5 UNION ALL (SELECT k, v FROM t_probe_width_no_stats EXCEPT ALL SELECT k, v FROM t_probe_width_no_stats)) ORDER BY k LIMIT 1000000) AS l JOIN t_probe_width_dim AS r ON l.v = r.k);
SELECT 'UNION ALL of an index-derived count and an EXCEPT', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM (SELECT k, v FROM (SELECT k, v FROM t_probe_width_no_stats WHERE k = 5 UNION ALL (SELECT k, v FROM t_probe_width_no_stats EXCEPT ALL SELECT k, v FROM t_probe_width_no_stats)) ORDER BY k LIMIT 1000000) AS l JOIN t_probe_width_dim AS r ON l.v = r.k);

-- An exact row count bounds the probe, up to `max_block_size`.
SELECT 'exact count', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM t_probe_width_stats AS l JOIN t_probe_width_dim AS r ON l.k = r.k);
SELECT 'exact count, smaller blocks', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM t_probe_width_stats AS l JOIN t_probe_width_dim AS r ON l.k = r.k SETTINGS max_block_size = 1000);
SELECT 'exact count, Memory', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM t_probe_width_memory_one AS l JOIN t_probe_width_dim AS r ON l.k = r.k);

-- A row policy filters a `Memory` read inside the source, so its row count is not exact.
CREATE ROW POLICY p_probe_width ON t_probe_width_memory_one FOR SELECT USING k % 2 = 0 TO CURRENT_USER;
SELECT 'row policy, Memory', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM t_probe_width_memory_one AS l JOIN t_probe_width_dim AS r ON l.k = r.k);
DROP ROW POLICY p_probe_width ON t_probe_width_memory_one;

SELECT 'empty probe', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM t_probe_width_empty AS l JOIN t_probe_width_dim AS r ON l.k = r.k);

-- An empty right side empties an INNER join, but not a LEFT one.
SELECT 'empty right side, INNER', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM numbers(1000000) AS l INNER JOIN t_probe_width_empty AS r ON l.number = r.k);
SELECT 'empty right side, LEFT', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM numbers(1000000) AS l LEFT JOIN t_probe_width_empty AS r ON l.number = r.k);

-- A statistics estimate of an empty right side is not a bound either.
SELECT 'right side estimated empty, estimated', countIf(explain LIKE '%⋈ r[0]%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1 SELECT count() FROM numbers(1000000) AS l INNER JOIN t_probe_width_stats AS r ON l.number = r.k WHERE r.v = 100000);
SELECT 'right side estimated empty', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM numbers(1000000) AS l INNER JOIN t_probe_width_stats AS r ON l.number = r.k WHERE r.v = 100000);

-- A probe with several streams keeps them.
SELECT 'two-stream probe', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM t_probe_width_memory AS l JOIN t_probe_width_dim AS r ON l.k = r.k SETTINGS max_block_size = 1000);

-- A remote right side has no estimate, so the first run is parallel and its cached size makes the next one serial.
SET collect_hash_table_stats_during_joins = 1, use_hash_table_stats_for_join_reordering = 1;
SET prefer_localhost_replica = 0;
SELECT count() FROM numbers(1000000) AS l JOIN (SELECT * FROM remote('127.0.0.1', currentDatabase(), t_probe_width_dim)) AS r ON toString(l.number) = r.v FORMAT Null;
SELECT 'serial layout from cached stats', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM numbers(1000000) AS l JOIN (SELECT * FROM remote('127.0.0.1', currentDatabase(), t_probe_width_dim)) AS r ON toString(l.number) = r.v);

-- A size cached by an earlier run does not make the count of this one exact.
CREATE TABLE t_probe_width_grown (k UInt64) ENGINE = Memory;
INSERT INTO t_probe_width_grown SELECT number FROM numbers(30000) SETTINGS max_insert_block_size = 1000000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SELECT count() FROM t_probe_width_dim AS l JOIN t_probe_width_grown AS r ON l.k = r.k FORMAT Null;
TRUNCATE TABLE t_probe_width_grown;
INSERT INTO t_probe_width_grown SELECT number FROM numbers(100000) SETTINGS max_block_size = 1000000, max_insert_block_size = 1000000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SELECT 'cached size of a grown probe, cache hit', countIf(explain LIKE '%r[cache~30000] ⋈ %')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t_probe_width_dim AS l JOIN t_probe_width_grown AS r ON l.k = r.k SETTINGS query_plan_join_swap_table = 'true');
SELECT 'cached size of a grown probe', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM t_probe_width_dim AS l JOIN t_probe_width_grown AS r ON l.k = r.k SETTINGS query_plan_join_swap_table = 'true');

-- From the next run on, the probe of the previous run decides instead of the estimates and the number of streams:
-- a probe keeps its width if it had at most `max_block_size` rows and at most one block per stream.
SELECT 'two-stream probe, first run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM (SELECT number FROM numbers(500000) UNION ALL SELECT number FROM numbers(500000)) AS l JOIN t_probe_width_dim AS r ON l.number = r.k);
SELECT count() FROM (SELECT number FROM numbers(500000) UNION ALL SELECT number FROM numbers(500000)) AS l JOIN t_probe_width_dim AS r ON l.number = r.k FORMAT Null;
SELECT 'two-stream probe, next run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM (SELECT number FROM numbers(500000) UNION ALL SELECT number FROM numbers(500000)) AS l JOIN t_probe_width_dim AS r ON l.number = r.k);
-- A subquery that disables the statistics of its join does not use the record either.
SELECT * FROM (SELECT count() FROM (SELECT number FROM numbers(500000) UNION ALL SELECT number FROM numbers(500000)) AS l JOIN t_probe_width_dim AS r ON l.number = r.k) FORMAT Null;
SELECT 'two-stream probe in a subquery, next run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT * FROM (SELECT count() FROM (SELECT number FROM numbers(500000) UNION ALL SELECT number FROM numbers(500000)) AS l JOIN t_probe_width_dim AS r ON l.number = r.k));
SELECT 'two-stream probe in a subquery without statistics', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT * FROM (SELECT count() FROM (SELECT number FROM numbers(500000) UNION ALL SELECT number FROM numbers(500000)) AS l JOIN t_probe_width_dim AS r ON l.number = r.k SETTINGS collect_hash_table_stats_during_joins = 0));

SELECT 'small probe, first run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM numbers(1000) AS l JOIN t_probe_width_dim AS r ON l.number = r.k);
SELECT count() FROM numbers(1000) AS l JOIN t_probe_width_dim AS r ON l.number = r.k FORMAT Null;
SELECT 'small probe, next run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM numbers(1000) AS l JOIN t_probe_width_dim AS r ON l.number = r.k);

-- One block of more than `max_block_size` rows.
CREATE TABLE t_probe_width_one_block (k UInt64) ENGINE = Memory;
INSERT INTO t_probe_width_one_block SELECT number FROM numbers(100000) SETTINGS max_block_size = 1000000, max_insert_block_size = 1000000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SELECT 'one-block probe, first run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM t_probe_width_one_block AS l JOIN t_probe_width_dim AS r ON l.k = r.k);
SELECT count() FROM t_probe_width_one_block AS l JOIN t_probe_width_dim AS r ON l.k = r.k FORMAT Null;
SELECT 'one-block probe, next run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM t_probe_width_one_block AS l JOIN t_probe_width_dim AS r ON l.k = r.k);
-- A probe that shrank to at most `max_block_size` rows keeps its width from the run after it shrank.
TRUNCATE TABLE t_probe_width_one_block;
INSERT INTO t_probe_width_one_block SELECT number FROM numbers(60000) SETTINGS max_block_size = 1000000, max_insert_block_size = 1000000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SELECT 'shrunk probe, before its run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM t_probe_width_one_block AS l JOIN t_probe_width_dim AS r ON l.k = r.k);
SELECT count() FROM t_probe_width_one_block AS l JOIN t_probe_width_dim AS r ON l.k = r.k FORMAT Null;
SELECT 'shrunk probe, after its run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM t_probe_width_one_block AS l JOIN t_probe_width_dim AS r ON l.k = r.k);

-- Fewer than `max_block_size` rows in more blocks than streams.
SELECT 'probe of small blocks, first run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM (SELECT number FROM numbers(650000) WHERE number % 100 = 0) AS l JOIN t_probe_width_dim AS r ON l.number = r.k SETTINGS min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0);
SELECT count() FROM (SELECT number FROM numbers(650000) WHERE number % 100 = 0) AS l JOIN t_probe_width_dim AS r ON l.number = r.k SETTINGS min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0 FORMAT Null;
SELECT 'probe of small blocks, next run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM (SELECT number FROM numbers(650000) WHERE number % 100 = 0) AS l JOIN t_probe_width_dim AS r ON l.number = r.k SETTINGS min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0);

-- The rows of the previous run replace a wrong estimate.
SELECT 'ties estimated as one row, estimated', countIf(explain LIKE '%l[no_stats~1] ⋈ %')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1 SELECT count() FROM (SELECT k, v FROM t_probe_width_no_stats ORDER BY intDiv(k, 1000000) LIMIT 1 WITH TIES) AS l JOIN t_probe_width_dim AS r ON l.v = r.k);
SELECT 'ties estimated as one row, first run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM (SELECT k, v FROM t_probe_width_no_stats ORDER BY intDiv(k, 1000000) LIMIT 1 WITH TIES) AS l JOIN t_probe_width_dim AS r ON l.v = r.k);
SELECT count() FROM (SELECT k, v FROM t_probe_width_no_stats ORDER BY intDiv(k, 1000000) LIMIT 1 WITH TIES) AS l JOIN t_probe_width_dim AS r ON l.v = r.k FORMAT Null;
SELECT 'ties estimated as one row, next run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM (SELECT k, v FROM t_probe_width_no_stats ORDER BY intDiv(k, 1000000) LIMIT 1 WITH TIES) AS l JOIN t_probe_width_dim AS r ON l.v = r.k);

-- A remote probe of two shards and a remote right side, whose cached size makes the layout serial.
CREATE TABLE t_probe_width_facts (k UInt64, s String) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', auto_statistics_types = '';
INSERT INTO t_probe_width_facts SELECT number % 1000, toString(number) FROM numbers(200000);
SELECT count() FROM (SELECT * FROM remote('127.0.0.{1,2}', currentDatabase(), t_probe_width_facts)) AS l JOIN (SELECT * FROM remote('127.0.0.1', currentDatabase(), t_probe_width_dim)) AS r ON l.k = r.k FORMAT Null;
SELECT 'two-shard probe, next run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM (SELECT * FROM remote('127.0.0.{1,2}', currentDatabase(), t_probe_width_facts)) AS l JOIN (SELECT * FROM remote('127.0.0.1', currentDatabase(), t_probe_width_dim)) AS r ON l.k = r.k);

-- A widened two-stream probe of a RIGHT join returns the same rows.
SELECT count(), sum(cityHash64(r.k, r.v, l.number)) FROM (SELECT number FROM numbers(500, 500000) UNION ALL SELECT number FROM numbers(500, 500000)) AS l RIGHT JOIN t_probe_width_dim AS r ON l.number = r.k;
SELECT 'two-stream RIGHT probe, next run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count(), sum(cityHash64(r.k, r.v, l.number)) FROM (SELECT number FROM numbers(500, 500000) UNION ALL SELECT number FROM numbers(500, 500000)) AS l RIGHT JOIN t_probe_width_dim AS r ON l.number = r.k);
SELECT count(), sum(cityHash64(r.k, r.v, l.number)) FROM (SELECT number FROM numbers(500, 500000) UNION ALL SELECT number FROM numbers(500, 500000)) AS l RIGHT JOIN t_probe_width_dim AS r ON l.number = r.k;
SELECT count(), sum(cityHash64(r.k, r.v, l.number)) FROM (SELECT number FROM numbers(500, 500000) UNION ALL SELECT number FROM numbers(500, 500000)) AS l RIGHT JOIN t_probe_width_dim AS r ON l.number = r.k SETTINGS collect_hash_table_stats_during_joins = 0;

-- A run cut short by `LIMIT` leaves no record: the next plan is that of a first run.
SELECT l.number FROM numbers(1000000) AS l INNER JOIN t_probe_width_dim AS r ON l.number % 1000 = r.k LIMIT 1 SETTINGS max_threads = 1 FORMAT Null;
SELECT 'probe cut short by LIMIT, next run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT l.number FROM numbers(1000000) AS l INNER JOIN t_probe_width_dim AS r ON l.number % 1000 = r.k LIMIT 1);

-- Two remote probes of different tables have records of their own.
CREATE TABLE t_probe_width_facts_small (k UInt64, s String) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', auto_statistics_types = '';
INSERT INTO t_probe_width_facts_small SELECT number, toString(number) FROM numbers(50);
SELECT count() FROM (SELECT * FROM remote('127.0.0.{1,2}', currentDatabase(), t_probe_width_facts_small)) AS l JOIN t_probe_width_dim AS r ON l.k = r.k FORMAT Null;
SELECT count() FROM (SELECT * FROM remote('127.0.0.{1,2}', currentDatabase(), t_probe_width_facts)) AS l JOIN t_probe_width_dim AS r ON l.k = r.k FORMAT Null;
SELECT 'small remote probe, next run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM (SELECT * FROM remote('127.0.0.{1,2}', currentDatabase(), t_probe_width_facts_small)) AS l JOIN t_probe_width_dim AS r ON l.k = r.k);
SELECT 'large remote probe, next run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM (SELECT * FROM remote('127.0.0.{1,2}', currentDatabase(), t_probe_width_facts)) AS l JOIN t_probe_width_dim AS r ON l.k = r.k);
SELECT count() FROM (SELECT * FROM remote('127.0.0.{1,2}', currentDatabase(), t_probe_width_facts_small)) AS l JOIN t_probe_width_dim AS r ON l.k = r.k FORMAT Null;
SELECT 'large remote probe, after the small one', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM (SELECT * FROM remote('127.0.0.{1,2}', currentDatabase(), t_probe_width_facts)) AS l JOIN t_probe_width_dim AS r ON l.k = r.k);

-- So do remote probes of one table on different servers: the second server of one of them is down.
CREATE TABLE t_probe_width_facts_one_block (k UInt64, s String) ENGINE = Memory;
INSERT INTO t_probe_width_facts_one_block SELECT number, toString(number) FROM numbers(50000) SETTINGS max_block_size = 1000000, max_insert_block_size = 1000000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SET skip_unavailable_shards = 1, send_logs_level = 'fatal';
SELECT count() FROM (SELECT * FROM remote('127.0.0.{1,2}', currentDatabase(), t_probe_width_facts_one_block)) AS l JOIN t_probe_width_dim AS r ON l.k = r.k FORMAT Null;
SELECT count() FROM (SELECT * FROM remote('127.0.0.1,127.0.0.2:1', currentDatabase(), t_probe_width_facts_one_block)) AS l JOIN t_probe_width_dim AS r ON l.k = r.k FORMAT Null;
SELECT 'remote probe of two copies, next run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM (SELECT * FROM remote('127.0.0.{1,2}', currentDatabase(), t_probe_width_facts_one_block)) AS l JOIN t_probe_width_dim AS r ON l.k = r.k);
SELECT 'remote probe of one copy, next run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM (SELECT * FROM remote('127.0.0.1,127.0.0.2:1', currentDatabase(), t_probe_width_facts_one_block)) AS l JOIN t_probe_width_dim AS r ON l.k = r.k);
SELECT count() FROM (SELECT * FROM remote('127.0.0.{1,2}', currentDatabase(), t_probe_width_facts_one_block)) AS l JOIN t_probe_width_dim AS r ON l.k = r.k FORMAT Null;
SELECT 'remote probe of one copy, after two copies', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT count() FROM (SELECT * FROM remote('127.0.0.1,127.0.0.2:1', currentDatabase(), t_probe_width_facts_one_block)) AS l JOIN t_probe_width_dim AS r ON l.k = r.k);
SET skip_unavailable_shards = 0;

-- A smaller probe that spilled to the grace hash join replaces the probe of the record, and keeps the known match count.
CREATE TABLE t_probe_width_spill_dim (k UInt64, v1 Int64, v2 UInt64, v3 UInt8) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_probe_width_spill_dim SELECT number, number, number, number FROM numbers(10000);
CREATE TABLE t_probe_width_spill_probe (k UInt64) ENGINE = Memory;
INSERT INTO t_probe_width_spill_probe SELECT number % 10000 FROM numbers(100000) SETTINGS max_block_size = 1000000, max_insert_block_size = 1000000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SELECT sum(r.v1), sum(r.v2), sum(r.v3) FROM t_probe_width_spill_probe AS l JOIN t_probe_width_spill_dim AS r ON l.k = r.k FORMAT Null;
SELECT * FROM (SELECT sum(r.v1), sum(r.v2), sum(r.v3) FROM t_probe_width_spill_probe AS l JOIN t_probe_width_spill_dim AS r ON l.k = r.k) FORMAT Null;
SELECT 'spilled probe, before its run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT sum(r.v1), sum(r.v2), sum(r.v3) FROM t_probe_width_spill_probe AS l JOIN t_probe_width_spill_dim AS r ON l.k = r.k);
TRUNCATE TABLE t_probe_width_spill_probe;
INSERT INTO t_probe_width_spill_probe SELECT number % 10000 FROM numbers(60000) SETTINGS max_block_size = 1000000, max_insert_block_size = 1000000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SELECT sum(r.v1), sum(r.v2), sum(r.v3) FROM t_probe_width_spill_probe AS l JOIN t_probe_width_spill_dim AS r ON l.k = r.k
SETTINGS max_bytes_before_external_join = 100000, log_comment = '05895_spilled_probe';
SELECT 'spilled probe, after its run', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT sum(r.v1), sum(r.v2), sum(r.v3) FROM t_probe_width_spill_probe AS l JOIN t_probe_width_spill_dim AS r ON l.k = r.k);
SELECT 'spilled probe, after its run, smaller blocks', countIf(explain LIKE '%"JoiningTransform%'), countIf(explain LIKE '%"FillingRightJoinSide%')
FROM (EXPLAIN PIPELINE graph = 1, compact = 0 SELECT sum(r.v1), sum(r.v2), sum(r.v3) FROM t_probe_width_spill_probe AS l JOIN t_probe_width_spill_dim AS r ON l.k = r.k SETTINGS max_block_size = 50000);
-- The row store needs 8 matches per right row: the 100000 of the first run, not the estimate.
SELECT sum(r.v1), sum(r.v2), sum(r.v3) FROM t_probe_width_spill_probe AS l JOIN t_probe_width_spill_dim AS r ON l.k = r.k FORMAT Null
SETTINGS min_rows_ratio_for_hash_join_row_store = 8, use_statistics = 0, log_comment = '05895_known_matches';
SELECT sum(r.v1), sum(r.v2), sum(r.v3) FROM t_probe_width_spill_probe AS l JOIN t_probe_width_spill_dim AS r ON l.k = r.k FORMAT Null
SETTINGS min_rows_ratio_for_hash_join_row_store = 8, use_statistics = 0, collect_hash_table_stats_during_joins = 0, log_comment = '05895_estimated_matches';
SELECT * FROM (SELECT sum(r.v1), sum(r.v2), sum(r.v3) FROM t_probe_width_spill_probe AS l JOIN t_probe_width_spill_dim AS r ON l.k = r.k) FORMAT Null
SETTINGS min_rows_ratio_for_hash_join_row_store = 8, use_statistics = 0, log_comment = '05895_known_matches_in_subquery';
SELECT * FROM (SELECT sum(r.v1), sum(r.v2), sum(r.v3) FROM t_probe_width_spill_probe AS l JOIN t_probe_width_spill_dim AS r ON l.k = r.k SETTINGS collect_hash_table_stats_during_joins = 0) FORMAT Null
SETTINGS min_rows_ratio_for_hash_join_row_store = 8, use_statistics = 0, log_comment = '05895_estimated_matches_in_subquery';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'], ProfileEvents['JoinBuildRowStoreMicroseconds'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday()
  AND log_comment IN ('05895_spilled_probe', '05895_known_matches', '05895_estimated_matches', '05895_known_matches_in_subquery', '05895_estimated_matches_in_subquery')
ORDER BY log_comment DESC;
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
DROP TABLE t_probe_width_one_block;
DROP TABLE t_probe_width_facts;
DROP TABLE t_probe_width_facts_small;
DROP TABLE t_probe_width_spill_dim;
DROP TABLE t_probe_width_spill_probe;
DROP TABLE t_probe_width_facts_one_block;
