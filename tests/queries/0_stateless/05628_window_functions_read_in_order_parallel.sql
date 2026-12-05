-- Disable force_primary_key_reverse_order: the reference pins the pipeline, and the storage ordering is reused for window functions only with an ascending key
SET force_primary_key_reverse_order = 0;

-- A window sorting that reuses the storage order (`query_plan_reuse_storage_ordering_for_window_functions`) runs the
-- window functions in parallel instead of in a single stream: by ranges of the primary key when `PARTITION BY`
-- determines its prefix, otherwise by scattering the merged stream by the `PARTITION BY` columns.

SET enable_parallel_replicas = 0;
SET explain_query_plan_default = 'legacy';
SET optimize_read_in_order = 1;
SET query_plan_reuse_storage_ordering_for_window_functions = 1;
SET max_threads = 4;

DROP TABLE IF EXISTS t_window_read_in_order;
CREATE TABLE t_window_read_in_order (a UInt32, b UInt32, c UInt32) ENGINE = MergeTree ORDER BY (a, b) SETTINGS index_granularity = 1000;
SYSTEM STOP MERGES t_window_read_in_order;
INSERT INTO t_window_read_in_order SELECT number % 100, number, number % 7 FROM numbers(0, 100000);
INSERT INTO t_window_read_in_order SELECT number % 100, number, number % 7 FROM numbers(100000, 100000);
INSERT INTO t_window_read_in_order SELECT number % 100, number, number % 7 FROM numbers(200000, 100000);
INSERT INTO t_window_read_in_order SELECT number % 100, number, number % 7 FROM numbers(300000, 100000);

SELECT 'pipeline';
-- `PARTITION BY a` determines a prefix of the primary key: the table is read by ranges of `a`, and every range is
-- sorted and processed by its own window, with neither a merge of all the streams nor a scatter.
SELECT countIf(explain LIKE '%ScatterByPartitionTransform%'), countIf(explain LIKE '%WindowTransform × %') > 0
FROM (EXPLAIN PIPELINE SELECT a, b, row_number() OVER (PARTITION BY a ORDER BY b) FROM t_window_read_in_order);
-- Only a prefix of the window sorting comes from the storage: the suffix is sorted in every range.
SELECT countIf(explain LIKE '%ScatterByPartitionTransform%'), countIf(explain LIKE '%FinishSortingTransform × %') > 0, countIf(explain LIKE '%WindowTransform × %') > 0
FROM (EXPLAIN PIPELINE SELECT a, c, row_number() OVER (PARTITION BY a ORDER BY c, b) FROM t_window_read_in_order);
-- Reading a `UNION ALL` cannot be split by ranges: on request, the streams read in order are merged and scattered by `PARTITION BY`.
SELECT countIf(explain LIKE '%ScatterByPartitionTransform%'), countIf(explain LIKE '%WindowTransform × 4%')
FROM (EXPLAIN PIPELINE SELECT a, b, row_number() OVER (PARTITION BY a ORDER BY b) FROM (SELECT a, b FROM t_window_read_in_order UNION ALL SELECT a, b FROM t_window_read_in_order)
      SETTINGS query_plan_reuse_storage_ordering_for_window_functions_merge_all_streams = 1);

SELECT 'merge of all the streams';
-- A read that cannot be split by ranges is sorted fully and in parallel instead of merging all the streams read in
-- order in a single thread, unless that merge is requested or there is a single thread anyway.
SELECT countIf(explain LIKE '%Prefix sort description%')
FROM (EXPLAIN actions = 1 SELECT a, b, row_number() OVER (PARTITION BY a ORDER BY b) FROM t_window_read_in_order);
SELECT countIf(explain LIKE '%Prefix sort description%')
FROM (EXPLAIN actions = 1 SELECT a, b, row_number() OVER (PARTITION BY a ORDER BY b) FROM (SELECT a, b FROM t_window_read_in_order UNION ALL SELECT a, b FROM t_window_read_in_order));
SELECT countIf(explain LIKE '%Prefix sort description%')
FROM (EXPLAIN actions = 1 SELECT a, b, row_number() OVER (PARTITION BY a ORDER BY b) FROM (SELECT a, b FROM t_window_read_in_order UNION ALL SELECT a, b FROM t_window_read_in_order)
      SETTINGS query_plan_reuse_storage_ordering_for_window_functions_merge_all_streams = 1);
SELECT countIf(explain LIKE '%Prefix sort description%')
FROM (EXPLAIN actions = 1 SELECT a, b, row_number() OVER (PARTITION BY a ORDER BY b) FROM (SELECT a, b FROM t_window_read_in_order UNION ALL SELECT a, b FROM t_window_read_in_order)
      SETTINGS max_threads = 1);
-- `PARTITION BY` does not determine a prefix of the primary key.
SELECT countIf(explain LIKE '%Prefix sort description%')
FROM (EXPLAIN actions = 1 SELECT a, b, row_number() OVER (PARTITION BY b ORDER BY a) FROM t_window_read_in_order WHERE a = 1);

SELECT 'results';
SELECT
    (SELECT sum(cityHash64(a, b, rn)) FROM (SELECT a, b, row_number() OVER (PARTITION BY a ORDER BY b) AS rn FROM t_window_read_in_order) SETTINGS query_plan_reuse_storage_ordering_for_window_functions = 0)
  = (SELECT sum(cityHash64(a, b, rn)) FROM (SELECT a, b, row_number() OVER (PARTITION BY a ORDER BY b) AS rn FROM t_window_read_in_order));
SELECT
    (SELECT sum(cityHash64(a, b, s)) FROM (SELECT a, b, sum(b) OVER (PARTITION BY a ORDER BY c, b ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS s FROM t_window_read_in_order) SETTINGS query_plan_reuse_storage_ordering_for_window_functions = 0)
  = (SELECT sum(cityHash64(a, b, s)) FROM (SELECT a, b, sum(b) OVER (PARTITION BY a ORDER BY c, b ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS s FROM t_window_read_in_order));
SELECT
    (SELECT sum(cityHash64(a, b, rn)) FROM (SELECT a, b, row_number() OVER (PARTITION BY a ORDER BY b) AS rn FROM (SELECT a, b FROM t_window_read_in_order UNION ALL SELECT a, b FROM t_window_read_in_order)) SETTINGS query_plan_reuse_storage_ordering_for_window_functions = 0)
  = (SELECT sum(cityHash64(a, b, rn)) FROM (SELECT a, b, row_number() OVER (PARTITION BY a ORDER BY b) AS rn FROM (SELECT a, b FROM t_window_read_in_order UNION ALL SELECT a, b FROM t_window_read_in_order)) SETTINGS query_plan_reuse_storage_ordering_for_window_functions_merge_all_streams = 1);
-- `PARTITION BY a, b % 10` determines only the first column of the primary key, which is enough to split by ranges of `a`.
SELECT
    (SELECT sum(cityHash64(a, b, rn)) FROM (SELECT a, b, row_number() OVER (PARTITION BY a, b % 10 ORDER BY c, b) AS rn FROM t_window_read_in_order) SETTINGS query_plan_reuse_storage_ordering_for_window_functions = 0)
  = (SELECT sum(cityHash64(a, b, rn)) FROM (SELECT a, b, row_number() OVER (PARTITION BY a, b % 10 ORDER BY c, b) AS rn FROM t_window_read_in_order));
-- The second window reuses the sorting and the distribution of the first one.
SELECT
    (SELECT sum(cityHash64(a, b, rn, s)) FROM (SELECT a, b, row_number() OVER (PARTITION BY a ORDER BY b, c) AS rn, sum(c) OVER (PARTITION BY a ORDER BY b) AS s FROM t_window_read_in_order) SETTINGS query_plan_reuse_storage_ordering_for_window_functions = 0)
  = (SELECT sum(cityHash64(a, b, rn, s)) FROM (SELECT a, b, row_number() OVER (PARTITION BY a ORDER BY b, c) AS rn, sum(c) OVER (PARTITION BY a ORDER BY b) AS s FROM t_window_read_in_order));

SELECT 'order by over the window';
-- `ORDER BY` above the window, over the ranges and over the scattered streams.
SELECT a, b, rn FROM (SELECT a, b, row_number() OVER (PARTITION BY a ORDER BY b) AS rn FROM t_window_read_in_order) ORDER BY a, b LIMIT 3 OFFSET 3998
SETTINGS query_plan_enable_multithreading_after_window_functions = 0;
SELECT a, b, rn FROM (SELECT a, b, row_number() OVER (PARTITION BY a ORDER BY b) AS rn FROM t_window_read_in_order) ORDER BY a, b LIMIT 3 OFFSET 3998;
SELECT a, b, rn FROM (SELECT a, b, row_number() OVER (PARTITION BY a ORDER BY b) AS rn FROM (SELECT a, b FROM t_window_read_in_order UNION ALL SELECT a, b FROM t_window_read_in_order)) ORDER BY a, b, rn LIMIT 3 OFFSET 7996
SETTINGS query_plan_enable_multithreading_after_window_functions = 0, query_plan_reuse_storage_ordering_for_window_functions_merge_all_streams = 1;

DROP TABLE t_window_read_in_order;
