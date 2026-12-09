-- The seal that releases the gated read of the probe side is not counted as an output row of the join,
-- and `system.query_log.joins` shows the build side that a `partial_merge` join wrote to disk.

SET enable_analyzer = 1;
SET log_queries = 1;
SET log_joins = 1;
SET query_plan_join_swap_table = 0;
SET query_plan_join_shard_by_pk_ranges = 0;
-- With parallel replicas every replica logs the join for the part of the probe side it read.
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS joins_log_gate_probe;
DROP TABLE IF EXISTS joins_log_gate_build;

CREATE TABLE joins_log_gate_probe (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64 AS SELECT number FROM numbers(1000);
CREATE TABLE joins_log_gate_build (k UInt64) ENGINE = MergeTree ORDER BY k AS SELECT number * 10 FROM numbers(100);

-- Read by a pool of streams, the probe side copies the seal to the gated read of every stream.
SELECT count() FROM joins_log_gate_probe AS p INNER JOIN joins_log_gate_build AS b ON p.k = b.k
SETTINGS join_algorithm = 'hash', enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0,
    enable_join_seal_gated_reading = 1, max_threads = 4, merge_tree_min_rows_for_concurrent_read = 1,
    merge_tree_min_bytes_for_concurrent_read = 1, log_comment = '06057_seal_gated_reading';

SELECT '-- explain analyze';
SELECT extract(explain, 'actual ([0-9.]+)')
FROM
(
    EXPLAIN ANALYZE SELECT count() FROM joins_log_gate_probe AS p INNER JOIN joins_log_gate_build AS b ON p.k = b.k
    SETTINGS join_algorithm = 'hash', enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0,
        enable_join_seal_gated_reading = 1, max_threads = 4, merge_tree_min_rows_for_concurrent_read = 1,
        merge_tree_min_bytes_for_concurrent_read = 1
)
WHERE explain LIKE '%Output rows:%';

-- Read by one stream, the seal goes to the gated read directly.
SELECT extract(explain, 'actual ([0-9.]+)')
FROM
(
    EXPLAIN ANALYZE SELECT count() FROM joins_log_gate_probe AS p INNER JOIN joins_log_gate_build AS b ON p.k = b.k
    SETTINGS join_algorithm = 'hash', enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0,
        enable_join_seal_gated_reading = 1, max_threads = 1
)
WHERE explain LIKE '%Output rows:%';

-- The build side is larger than `max_bytes_in_join`, so the join sorts it into blocks on disk.
SELECT sum(b.v)
FROM (SELECT number AS k FROM numbers(200000)) AS p
INNER JOIN (SELECT number AS k, number AS v FROM numbers(200000)) AS b ON p.k = b.k
SETTINGS join_algorithm = 'partial_merge', max_bytes_in_join = 1048576, enable_join_runtime_filters = 0,
    log_comment = '06057_partial_merge_spill';

SYSTEM FLUSH LOGS query_log;

SELECT '-- seal gated reading';
SELECT output_rows, matched_output_rows / nullIf(probe_matched_rows, 0) AS fanout
FROM system.query_log
ARRAY JOIN joins.output_rows AS output_rows, joins.matched_output_rows AS matched_output_rows, joins.probe_matched_rows AS probe_matched_rows
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment = '06057_seal_gated_reading';

SELECT '-- partial merge spill';
SELECT algorithm, spilled_build_bytes > 0
FROM system.query_log
ARRAY JOIN joins.algorithm AS algorithm, joins.spilled_build_bytes AS spilled_build_bytes
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment = '06057_partial_merge_spill';

DROP TABLE joins_log_gate_probe;
DROP TABLE joins_log_gate_build;
