-- Automatic parallel replicas estimate the size of the aggregate states of every priced table: per bucket of a
-- two-level aggregation, and per batch of an aggregation in order merged from several streams. Each estimate
-- compresses a sample of the states of every aggregate function, so its buffer must be sized to the sample,
-- not to a whole compressed block (1 MiB).

SET enable_parallel_replicas=1, automatic_parallel_replicas_mode=2, parallel_replicas_local_plan=1,
    parallel_replicas_for_non_replicated_merge_tree=1, max_parallel_replicas=3, cluster_for_parallel_replicas='parallel_replicas';
SET max_bytes_before_external_group_by=0, max_bytes_ratio_before_external_group_by=0, use_query_condition_cache=0;

DROP TABLE IF EXISTS t;
CREATE TABLE t (k UInt32, v UInt64) ENGINE = MergeTree ORDER BY k;
SYSTEM STOP MERGES t;

-- Four parts, so that the aggregation in order runs in several streams and merges them batch by batch.
-- Only 200 keys: each batch of the aggregation in order is estimated, so more keys make the test slow.
-- Only two rows per key in each part: with `max_block_size = 2` every two rows are a chunk, and the thread fuzzer
-- sleeps on every chunk, so more rows make the test slow.
INSERT INTO t SELECT number % 200, number FROM numbers(400);
INSERT INTO t SELECT number % 200, number FROM numbers(400);
INSERT INTO t SELECT number % 200, number FROM numbers(400);
INSERT INTO t SELECT number % 200, number FROM numbers(400);

SELECT k, min(v), max(v), sum(v), avg(v), any(v), anyLast(v), count(), groupBitOr(v), groupBitAnd(v), groupBitXor(v)
FROM t GROUP BY k FORMAT Null
SETTINGS optimize_aggregation_in_order = 0, group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1,
         enable_adaptive_aggregator = 0, max_threads = 2, log_comment = 'ssb_two_level';

-- The functions are listed in another order, so that this query does not reuse the statistics of the previous one.
-- A tiny `max_block_size` makes the aggregation in order emit a batch every couple of keys.
SELECT k, max(v), min(v), sum(v), avg(v), any(v), anyLast(v), count(), groupBitOr(v), groupBitAnd(v), groupBitXor(v)
FROM t GROUP BY k FORMAT Null
SETTINGS optimize_aggregation_in_order = 1, optimize_read_in_order = 1, max_block_size = 2, max_threads = 2, log_comment = 'ssb_in_order';

SET enable_parallel_replicas=0, automatic_parallel_replicas_mode=0;

DROP TABLE t;

SYSTEM FLUSH LOGS query_log;

SELECT count()
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND current_database = currentDatabase()
  AND type = 'QueryFinish' AND log_comment IN ('ssb_two_level', 'ssb_in_order');

-- Both queries estimate hundreds of tables. Prints a row only if a query was not estimated, or if its IO buffers
-- averaged 256 KiB or more.
SELECT format('{} allocs={} bytes={} output={}', log_comment, allocs, bytes, output)
FROM
(
    SELECT log_comment, ProfileEvents['IOBufferAllocs'] AS allocs, ProfileEvents['IOBufferAllocBytes'] AS bytes,
           ProfileEvents['RuntimeDataflowStatisticsOutputBytes'] AS output
    FROM system.query_log
    WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND current_database = currentDatabase()
      AND type = 'QueryFinish' AND log_comment IN ('ssb_two_level', 'ssb_in_order')
)
WHERE output = 0 OR allocs < 500 OR bytes >= allocs * 262144
ORDER BY log_comment;
