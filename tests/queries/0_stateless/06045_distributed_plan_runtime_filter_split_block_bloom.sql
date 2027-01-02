-- Tags: no-old-analyzer

-- Long `String` keys overflow the exact byte bound of a transported filter, so a partial with keys is a
-- bloom filter, and the size of a sent state shows its layout.

CREATE TABLE big (bid String, v UInt64) ENGINE = MergeTree ORDER BY bid SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
CREATE TABLE small (sid String) ENGINE = MergeTree ORDER BY sid SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO big SELECT concat(repeat('k', 64), toString(number)), number FROM numbers(100000);
-- One part, so every granule of `small` has at least 8192 keys: more than the exact byte bound.
INSERT INTO small SELECT concat(repeat('k', 64), toString(number * 5)) FROM numbers(20000) SETTINGS max_insert_threads = 1;

SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, enable_parallel_replicas = 0;
SET make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_max_rows_to_broadcast = 0;
SET max_rows_to_group_by = 0, query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET distributed_plan_default_reader_bucket_count = 2, distributed_plan_default_shuffle_join_bucket_count = 2;
SET enable_join_runtime_filters_index_analysis = 0, join_runtime_filter_exact_values_limit = 10000;
-- 8193 words of a classic bloom filter, 2048 blocks of a split block one.
SET join_runtime_bloom_filter_bytes = 65544;

SELECT '-- identical results with transported filters off and on';
SELECT count() FROM big, small WHERE bid = sid SETTINGS distributed_plan_join_runtime_filters = 0;
SELECT count() FROM big, small WHERE bid = sid SETTINGS distributed_plan_join_runtime_filters = 1, log_comment = '06045_split_block_transport';

SET make_distributed_plan = 0;
SYSTEM FLUSH LOGS query_log;

SELECT '-- the largest state a build task sent';
-- A build task that reads no granule sends an empty exact state.
SELECT max(ProfileEvents['RuntimeFilterStateBytesSent'] / ProfileEvents['RuntimeFilterStatesSent'])
FROM system.query_log
WHERE type = 'QueryFinish' AND event_date >= yesterday() AND query LIKE 'stage_%'
  AND ProfileEvents['RuntimeFilterStatesSent'] > 0
  AND initial_query_id IN (
      SELECT query_id FROM system.query_log
      WHERE type = 'QueryFinish' AND is_initial_query AND event_date >= yesterday()
        AND current_database = currentDatabase() AND log_comment = '06045_split_block_transport');

DROP TABLE big;
DROP TABLE small;
