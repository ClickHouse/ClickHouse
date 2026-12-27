-- Index analysis of a JOIN runtime filter refines mark ranges that the static analysis already split, for
-- example by a filter on a later key column. When the filter fixes every column of a key prefix to one value,
-- the refinement takes the binary search path, which must search inside each of those ranges. The left
-- boundary probe used to start at mark 0 instead of the range's start, so every range after the matching key
-- kept a mark.

DROP TABLE IF EXISTS rf_bs_points;
DROP TABLE IF EXISTS rf_bs_key;

CREATE TABLE rf_bs_points (a UInt32, b UInt32, t UInt32) ENGINE = MergeTree ORDER BY (a, b, t)
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi';
-- 100 values of `b` with 10 granules each.
INSERT INTO rf_bs_points SELECT 1, intDiv(number, 1000), number % 1000 FROM numbers(100000);
OPTIMIZE TABLE rf_bs_points FINAL;

CREATE TABLE rf_bs_key (a UInt32, b UInt32) ENGINE = MergeTree ORDER BY (a, b);
INSERT INTO rf_bs_key VALUES (1, 10);

-- Runtime filters need the analyzer and a hash join, and they prune granules only in a local read.
SET enable_analyzer = 1;
SET join_algorithm = 'hash';
SET make_distributed_plan = 0;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 1;
SET enable_join_runtime_filters_index_analysis = 1;
SET use_skip_indexes_on_data_read = 1;
SET join_runtime_filter_min_probe_rows = 0;
-- The key table must stay on the build side.
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 'false';
-- Keep the read independent of earlier runs.
SET use_query_condition_cache = 0;

-- The filter on `t` splits the part into one range per value of `b`. The runtime filter fixes (a, b).
SELECT count() FROM rf_bs_points AS p INNER JOIN rf_bs_key AS k ON p.a = k.a AND p.b = k.b
WHERE p.t >= 500 AND p.t < 530
SETTINGS log_comment = '06300_split_ranges';

SYSTEM FLUSH LOGS query_log;

-- Only the two granules of b = 10 around t in [500, 530) can match, 200 rows. Before the fix, every range after
-- b = 10 kept a granule, about 18,000 rows.
SELECT read_rows < 1000
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '06300_split_ranges' AND type = 'QueryFinish'
ORDER BY event_time_microseconds DESC
LIMIT 1;

DROP TABLE rf_bs_points;
DROP TABLE rf_bs_key;
