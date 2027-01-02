-- Push a scatter above a UNION ALL into its gathered branches, preserving keys, bucket counts,
-- and hash cast types. Covers joins, aggregations, empty-key shuffles, order, and stream limits;
-- remaining cases are in `05459_distributed_plan_union_exchange_pushdown_rest`.

DROP TABLE IF EXISTS t1, t2, t3, t_small;

CREATE TABLE t1 (k UInt64, v UInt64, n Nullable(UInt64), lc LowCardinality(String))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 256, index_granularity_bytes = 0, min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
CREATE TABLE t2 (k UInt64, v UInt64, n Nullable(UInt64), lc LowCardinality(String))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 256, index_granularity_bytes = 0, min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
CREATE TABLE t3 (k UInt32, v UInt64, n Nullable(UInt64), lc LowCardinality(String))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 256, index_granularity_bytes = 0, min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
CREATE TABLE t_small (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;

SYSTEM STOP MERGES t1; SYSTEM STOP MERGES t2; SYSTEM STOP MERGES t3; SYSTEM STOP MERGES t_small;

-- A few wide-part granules are enough for the plan shape; split across two files with `max_threads = 1`
-- to stay under the flaky check's 180s limit.
INSERT INTO t1 SELECT number, number, if(number % 10 = 0, NULL, number), toString(number % 100) FROM numbers(4096);
INSERT INTO t2 SELECT number * 2, number, if(number % 7 = 0, NULL, number * 2), toString(number % 50) FROM numbers(4096);
INSERT INTO t3 SELECT number, number, number, toString(number % 100) FROM numbers(4096);
INSERT INTO t_small SELECT number, number FROM numbers(10);

SET make_distributed_plan = 1, enable_parallel_replicas = 0, distributed_plan_execute_locally = 1,
    distributed_plan_fallback_to_local_execution = 0,
    distributed_plan_optimize_exchanges = 1, distributed_plan_max_rows_to_broadcast = 0,
    enable_join_runtime_filters = 0, max_rows_to_group_by = 0, query_plan_join_swap_table = 0,
    optimize_read_in_order = 0, max_threads = 1,
    distributed_plan_default_reader_bucket_count = 4, distributed_plan_default_shuffle_join_bucket_count = 4,
    distributed_plan_prefer_replicas_over_workers = 1,
    -- The tables are small: make every keyed pushdown pay off. P7 checks the threshold.
    distributed_plan_min_rows_per_reader = 1;

-- P1: full plan snapshot and hash-cast/result consistency (t3.k is UInt32).
EXPLAIN actions = 0 SELECT count() FROM (SELECT k, v FROM t1 UNION ALL SELECT k, v FROM t2) u JOIN t3 ON u.k = t3.k;
SELECT count() FROM (SELECT k, v FROM t1 UNION ALL SELECT k, v FROM t2) u JOIN t3 ON u.k = t3.k;

-- P3: forced shuffle aggregation.
SELECT 'P3', countIf(explain LIKE '%ShuffleExchange%'), countIf(explain LIKE '%GatherExchange%'), countIf(explain LIKE '%ScatterExchange%')
FROM (EXPLAIN actions = 0 SELECT k, count() FROM (SELECT k, v FROM t1 UNION ALL SELECT k, v FROM t2) GROUP BY k SETTINGS distributed_plan_force_shuffle_aggregation = 1, make_distributed_plan = 1) SETTINGS make_distributed_plan = 0;
SELECT sum(cityHash64(*)) FROM (SELECT k, count() FROM (SELECT k, v FROM t1 UNION ALL SELECT k, v FROM t2) GROUP BY k) SETTINGS distributed_plan_force_shuffle_aggregation = 1;

-- P4a/P4b: empty-key 4-to-4 shuffles are redundant.
SELECT 'P4a', countIf(explain LIKE '%ShuffleExchange%'), countIf(explain LIKE '%GatherExchange%'), countIf(explain LIKE '%ScatterExchange%')
FROM (EXPLAIN actions = 0 SELECT k, count() FROM (SELECT k, v FROM t1 UNION ALL SELECT k, v FROM t2) GROUP BY k SETTINGS make_distributed_plan = 1) SETTINGS make_distributed_plan = 0;
SELECT sum(cityHash64(*)) FROM (SELECT k, count() FROM (SELECT k, v FROM t1 UNION ALL SELECT k, v FROM t2) GROUP BY k);
SELECT 'P4b', countIf(explain LIKE '%ShuffleExchange%'), countIf(explain LIKE '%GatherExchange%'), countIf(explain LIKE '%ScatterExchange%')
FROM (EXPLAIN actions = 0 SELECT count(), sum(v) FROM (SELECT k, v FROM t1 UNION ALL SELECT k, v FROM t2) SETTINGS make_distributed_plan = 1) SETTINGS make_distributed_plan = 0;
SELECT count(), sum(v) FROM (SELECT k, v FROM t1 UNION ALL SELECT k, v FROM t2);

-- P4c: reads, union, and partial aggregation share one four-task fragment.
EXPLAIN fragments = 1, optimize = 1 SELECT k, count() FROM (SELECT k, v FROM t1 UNION ALL SELECT k, v FROM t2) GROUP BY k;

-- P5: a 3-to-4 empty-key shuffle is retained.
SELECT 'P5', countIf(explain LIKE '%ShuffleExchange%'), countIf(explain LIKE '%GatherExchange%'), countIf(explain LIKE '%ScatterExchange%')
FROM (EXPLAIN actions = 0 SELECT k, count() FROM (SELECT k, v FROM t1 UNION ALL SELECT k, v FROM t2) GROUP BY k SETTINGS distributed_plan_default_reader_bucket_count = 3, make_distributed_plan = 1) SETTINGS make_distributed_plan = 0;
SELECT sum(cityHash64(*)) FROM (SELECT k, count() FROM (SELECT k, v FROM t1 UNION ALL SELECT k, v FROM t2) GROUP BY k) SETTINGS distributed_plan_default_reader_bucket_count = 3;

-- P6a/P6b/P6c: global order is unchanged; read-in-order disables the forced resize.
SELECT 'P6a', countIf(explain LIKE '%ShuffleExchange%'), countIf(explain LIKE '%GatherExchange%'), countIf(explain LIKE '%ScatterExchange%')
FROM (EXPLAIN actions = 0 SELECT k FROM (SELECT k, v FROM t1 UNION ALL SELECT k, v FROM t2) ORDER BY k LIMIT 5 SETTINGS make_distributed_plan = 1) SETTINGS make_distributed_plan = 0;
SELECT k FROM (SELECT k, v FROM t1 UNION ALL SELECT k, v FROM t2) ORDER BY k LIMIT 5;
SELECT 'P6b', countIf(explain LIKE '%ShuffleExchange%'), countIf(explain LIKE '%GatherExchange%'), countIf(explain LIKE '%ScatterExchange%')
FROM (EXPLAIN actions = 0 SELECT k FROM (SELECT k, v FROM t1 UNION ALL SELECT k, v FROM t2) ORDER BY k SETTINGS make_distributed_plan = 1) SETTINGS make_distributed_plan = 0;
SELECT k FROM (SELECT k FROM t1 UNION ALL SELECT k FROM t1) ORDER BY k LIMIT 5 SETTINGS optimize_read_in_order = 1;

-- P7: below `distributed_plan_min_rows_per_reader` rows per branch, a keyed scatter stays above the union;
-- a keyless scatter is still removed.
SELECT 'P7a', countIf(explain LIKE '%ShuffleExchange%'), countIf(explain LIKE '%GatherExchange%'), countIf(explain LIKE '%ScatterExchange%')
FROM (EXPLAIN actions = 0 SELECT count() FROM (SELECT k, v FROM t1 UNION ALL SELECT k, v FROM t2) u JOIN t3 ON u.k = t3.k SETTINGS distributed_plan_min_rows_per_reader = 5000, make_distributed_plan = 1) SETTINGS make_distributed_plan = 0;
SELECT count() FROM (SELECT k, v FROM t1 UNION ALL SELECT k, v FROM t2) u JOIN t3 ON u.k = t3.k SETTINGS distributed_plan_min_rows_per_reader = 5000;
SELECT 'P7b', countIf(explain LIKE '%ShuffleExchange%'), countIf(explain LIKE '%GatherExchange%'), countIf(explain LIKE '%ScatterExchange%')
FROM (EXPLAIN actions = 0 SELECT k, count() FROM (SELECT k, v FROM t1 UNION ALL SELECT k, v FROM t2) GROUP BY k SETTINGS distributed_plan_min_rows_per_reader = 5000, make_distributed_plan = 1) SETTINGS make_distributed_plan = 0;

-- P16: the forced resize respects stricter explicit and ratio caps, and with both disabled still resizes to `max_threads`.
SELECT count() FROM (SELECT k FROM t1 UNION ALL SELECT k FROM t1)
SETTINGS max_threads = 4, max_streams_for_union_step = 1, max_streams_for_union_step_to_max_threads_ratio = 0, log_comment = '05453_union_scatter_p16a';
SELECT count() FROM (SELECT k FROM t1 UNION ALL SELECT k FROM t1)
SETTINGS max_threads = 4, max_streams_for_union_step = 0, max_streams_for_union_step_to_max_threads_ratio = 0.25, log_comment = '05453_union_scatter_p16b';
SELECT k, count() FROM (SELECT k FROM t1 UNION ALL SELECT k FROM t1) GROUP BY k FORMAT Null
SETTINGS max_threads = 4, max_streams_for_union_step = 0, max_streams_for_union_step_to_max_threads_ratio = 0,
    max_threads_min_free_memory_per_thread = 0, distributed_plan_force_shuffle_aggregation = 1, log_comment = '05453_union_scatter_p16c';
SYSTEM FLUSH LOGS query_log, processors_profile_log;
SELECT ql.log_comment, max(ppl.streams) FROM
(
    SELECT initial_query_id, query_id, count() AS streams
    FROM system.processors_profile_log
    WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND name = 'AggregatingTransform'
        AND initial_query_id IN (SELECT query_id FROM system.query_log WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND current_database = currentDatabase() AND log_comment LIKE '05453_union_scatter_p16%' AND is_initial_query AND type = 'QueryFinish')
    GROUP BY initial_query_id, query_id
) AS ppl
JOIN (SELECT DISTINCT query_id, log_comment FROM system.query_log WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND current_database = currentDatabase() AND log_comment LIKE '05453_union_scatter_p16%' AND is_initial_query AND type = 'QueryFinish') AS ql
    ON ppl.initial_query_id = ql.query_id
GROUP BY ql.log_comment ORDER BY ql.log_comment SETTINGS make_distributed_plan = 0;

DROP TABLE t1, t2, t3, t_small;
