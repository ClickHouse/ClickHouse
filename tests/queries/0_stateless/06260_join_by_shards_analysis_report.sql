-- A JOIN of two MergeTree tables partitioned by the join key is executed as one join per group of
-- partitions (`query_plan_join_shard_by_partitions`), but `EXPLAIN ANALYZE` reports one join: the
-- reports of the shard joins are merged into one. A quantity is summed over the shards which report
-- it, what only some shards report is taken from them, and a name is kept only while the shards
-- which report it agree on it. See the descriptions of `query_plan_join_shard_by_partitions` and
-- `max_bytes_before_external_join` in `src/Core/Settings.cpp`.
--
-- A join which may spill spills by groups: a group whose own right side passes
-- `max_bytes_before_external_join` switches to the external join, the others stay in memory, so the
-- groups of one join report different things: one which stayed in memory reports its hash table, a
-- spilled one reports the sorted right side and the name of its `storage`. Which shard seeds a group
-- of the merged report is not fixed, and the report must not depend on it: both statements below are
-- run several times, and their rows must be equal every time.
--
-- Into how many groups a join is split follows the number of streams, that is `max_threads`, which
-- `max_threads_min_free_memory_per_thread` lowers while the server has little free memory left (see
-- its description in `src/Core/Settings.cpp`) even where `max_threads` is set by hand. Neither the
-- number of shards nor the merged report may depend on that, so that cap is pinned off as well.
--
-- Whether a group spills follows the bytes of its right side, and the rows of the column `w` hold the
-- same long string in most of the groups. Read with the repeated values stored once
-- (`deduplicate_strings_on_read`), such a group takes almost no memory and does not spill.

SET deduplicate_strings_on_read = 0;

DROP TABLE IF EXISTS jbs_l1; DROP TABLE IF EXISTS jbs_r1; DROP TABLE IF EXISTS jbs_l2; DROP TABLE IF EXISTS jbs_r2;

CREATE TABLE jbs_l1 (p UInt8, k UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY (p, k);
CREATE TABLE jbs_r1 (p UInt8, k UInt64, w String) ENGINE = MergeTree PARTITION BY p ORDER BY (p, k);
CREATE TABLE jbs_l2 (p UInt8, k UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY (p, k);
CREATE TABLE jbs_r2 (p UInt8, k UInt64, w String) ENGINE = MergeTree PARTITION BY p ORDER BY (p, k);

-- Eight partitions on each side. Of the first pair only the partition 0 is small enough to stay in
-- memory, of the second pair only the partition 0 is too large for it, so the two pairs differ in
-- how many shards of each kind the merge of the reports sees.
INSERT INTO jbs_l1 SELECT 1 + (number % 7), number FROM numbers(700);
INSERT INTO jbs_l1 SELECT 0, 100000;
INSERT INTO jbs_r1 SELECT 1 + (number % 7), number, repeat('x', 1000) FROM numbers(700);
INSERT INTO jbs_r1 SELECT 0, 100000, 'y';

INSERT INTO jbs_l2 SELECT 0, number FROM numbers(100);
INSERT INTO jbs_l2 SELECT 1 + number, 100000 + number FROM numbers(7);
INSERT INTO jbs_r2 SELECT 0, number, repeat('x', 1000) FROM numbers(100);
INSERT INTO jbs_r2 SELECT 1 + number, 100000 + number, 'y' FROM numbers(7);

-- Seven spilled shards and one which stayed in memory: the right side of the merged report holds
-- `rows` summed over all eight shards (700 + 1), the `storage` the seven spilled shards agree on,
-- and the hash table the one unique key of the single shard which stayed in memory.

SELECT maxIf(extract(explain, 'rows ([0-9.]+)'), explain LIKE '%storage %') AS right_rows,
       maxIf(extract(explain, 'storage ([a-z-]+)'), explain LIKE '%storage %') AS storage,
       maxIf(extract(explain, 'unique keys ([0-9.]+)'), explain LIKE '%Hash table:%') AS unique_keys
FROM (EXPLAIN ANALYZE SELECT l.k, r.w FROM jbs_l1 AS l ANY LEFT JOIN jbs_r1 AS r
      ON l.p = r.p AND l.k = r.k ORDER BY l.p, l.k SETTINGS query_plan_join_shard_by_partitions = 1,
      query_plan_join_shard_by_pk_ranges = 0, join_algorithm = 'hash', max_threads = 8,
      max_threads_min_free_memory_per_thread = 0, enable_join_runtime_filters = 0,
      max_bytes_before_external_join = 65536, max_bytes_ratio_before_external_join = 0,
      optimize_read_in_order = 1, query_plan_read_in_order_through_join = 1, force_primary_key_reverse_order = 0,
      query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, enable_parallel_replicas = 0);

SELECT maxIf(extract(explain, 'rows ([0-9.]+)'), explain LIKE '%storage %') AS right_rows,
       maxIf(extract(explain, 'storage ([a-z-]+)'), explain LIKE '%storage %') AS storage,
       maxIf(extract(explain, 'unique keys ([0-9.]+)'), explain LIKE '%Hash table:%') AS unique_keys
FROM (EXPLAIN ANALYZE SELECT l.k, r.w FROM jbs_l1 AS l ANY LEFT JOIN jbs_r1 AS r
      ON l.p = r.p AND l.k = r.k ORDER BY l.p, l.k SETTINGS query_plan_join_shard_by_partitions = 1,
      query_plan_join_shard_by_pk_ranges = 0, join_algorithm = 'hash', max_threads = 8,
      max_threads_min_free_memory_per_thread = 0, enable_join_runtime_filters = 0,
      max_bytes_before_external_join = 65536, max_bytes_ratio_before_external_join = 0,
      optimize_read_in_order = 1, query_plan_read_in_order_through_join = 1, force_primary_key_reverse_order = 0,
      query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, enable_parallel_replicas = 0);

-- One spilled shard and seven which stayed in memory: `rows` is again the sum over all eight shards
-- (100 + 7), and the merged hash table holds the one unique key of each of the seven.

SELECT maxIf(extract(explain, 'rows ([0-9.]+)'), explain LIKE '%storage %') AS right_rows,
       maxIf(extract(explain, 'storage ([a-z-]+)'), explain LIKE '%storage %') AS storage,
       maxIf(extract(explain, 'unique keys ([0-9.]+)'), explain LIKE '%Hash table:%') AS unique_keys
FROM (EXPLAIN ANALYZE SELECT l.k, r.w FROM jbs_l2 AS l ANY LEFT JOIN jbs_r2 AS r
      ON l.p = r.p AND l.k = r.k ORDER BY l.p, l.k SETTINGS query_plan_join_shard_by_partitions = 1,
      query_plan_join_shard_by_pk_ranges = 0, join_algorithm = 'hash', max_threads = 8,
      max_threads_min_free_memory_per_thread = 0, enable_join_runtime_filters = 0,
      max_bytes_before_external_join = 65536, max_bytes_ratio_before_external_join = 0,
      optimize_read_in_order = 1, query_plan_read_in_order_through_join = 1, force_primary_key_reverse_order = 0,
      query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, enable_parallel_replicas = 0);

SELECT maxIf(extract(explain, 'rows ([0-9.]+)'), explain LIKE '%storage %') AS right_rows,
       maxIf(extract(explain, 'storage ([a-z-]+)'), explain LIKE '%storage %') AS storage,
       maxIf(extract(explain, 'unique keys ([0-9.]+)'), explain LIKE '%Hash table:%') AS unique_keys
FROM (EXPLAIN ANALYZE SELECT l.k, r.w FROM jbs_l2 AS l ANY LEFT JOIN jbs_r2 AS r
      ON l.p = r.p AND l.k = r.k ORDER BY l.p, l.k SETTINGS query_plan_join_shard_by_partitions = 1,
      query_plan_join_shard_by_pk_ranges = 0, join_algorithm = 'hash', max_threads = 8,
      max_threads_min_free_memory_per_thread = 0, enable_join_runtime_filters = 0,
      max_bytes_before_external_join = 65536, max_bytes_ratio_before_external_join = 0,
      optimize_read_in_order = 1, query_plan_read_in_order_through_join = 1, force_primary_key_reverse_order = 0,
      query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, enable_parallel_replicas = 0);

SELECT maxIf(extract(explain, 'rows ([0-9.]+)'), explain LIKE '%storage %') AS right_rows,
       maxIf(extract(explain, 'storage ([a-z-]+)'), explain LIKE '%storage %') AS storage,
       maxIf(extract(explain, 'unique keys ([0-9.]+)'), explain LIKE '%Hash table:%') AS unique_keys
FROM (EXPLAIN ANALYZE SELECT l.k, r.w FROM jbs_l2 AS l ANY LEFT JOIN jbs_r2 AS r
      ON l.p = r.p AND l.k = r.k ORDER BY l.p, l.k SETTINGS query_plan_join_shard_by_partitions = 1,
      query_plan_join_shard_by_pk_ranges = 0, join_algorithm = 'hash', max_threads = 8,
      max_threads_min_free_memory_per_thread = 0, enable_join_runtime_filters = 0,
      max_bytes_before_external_join = 65536, max_bytes_ratio_before_external_join = 0,
      optimize_read_in_order = 1, query_plan_read_in_order_through_join = 1, force_primary_key_reverse_order = 0,
      query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, enable_parallel_replicas = 0);

SELECT maxIf(extract(explain, 'rows ([0-9.]+)'), explain LIKE '%storage %') AS right_rows,
       maxIf(extract(explain, 'storage ([a-z-]+)'), explain LIKE '%storage %') AS storage,
       maxIf(extract(explain, 'unique keys ([0-9.]+)'), explain LIKE '%Hash table:%') AS unique_keys
FROM (EXPLAIN ANALYZE SELECT l.k, r.w FROM jbs_l2 AS l ANY LEFT JOIN jbs_r2 AS r
      ON l.p = r.p AND l.k = r.k ORDER BY l.p, l.k SETTINGS query_plan_join_shard_by_partitions = 1,
      query_plan_join_shard_by_pk_ranges = 0, join_algorithm = 'hash', max_threads = 8,
      max_threads_min_free_memory_per_thread = 0, enable_join_runtime_filters = 0,
      max_bytes_before_external_join = 65536, max_bytes_ratio_before_external_join = 0,
      optimize_read_in_order = 1, query_plan_read_in_order_through_join = 1, force_primary_key_reverse_order = 0,
      query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, enable_parallel_replicas = 0);

-- The sharding does not change the result of the join itself.
SELECT (SELECT count(r.w) FROM jbs_l1 AS l ANY LEFT JOIN jbs_r1 AS r ON l.p = r.p AND l.k = r.k),
       (SELECT count(r.w) FROM jbs_l2 AS l ANY LEFT JOIN jbs_r2 AS r ON l.p = r.p AND l.k = r.k)
SETTINGS query_plan_join_shard_by_partitions = 1, enable_parallel_replicas = 0;

DROP TABLE jbs_l1; DROP TABLE jbs_r1; DROP TABLE jbs_l2; DROP TABLE jbs_r2;
