-- `countIf` visits only the stored values of a sparse condition. `materialize` makes the same condition a full column.
DROP TABLE IF EXISTS sparse_flag;
CREATE TABLE sparse_flag (x UInt64, c UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5, index_granularity = 1000;

-- The values that pass the condition are not only 1.
INSERT INTO sparse_flag SELECT number, if(number % 41 = 0, 1 + number % 255, 0) FROM numbers(100000);

SELECT DISTINCT serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table = 'sparse_flag' AND active AND column = 'c';

SELECT x % 3 AS key, countIf(c), countIf(materialize(c)) FROM sparse_flag GROUP BY key ORDER BY key;

-- The rows of the keys that did not fit have no state.
SELECT sum(a) BETWEEN 1 AND 2439, countIf(a != b) FROM (SELECT x % 20000 AS key, countIf(c) AS a, countIf(materialize(c)) AS b
    FROM sparse_flag GROUP BY key)
SETTINGS max_rows_to_group_by = 1000, group_by_overflow_mode = 'any', max_block_size = 1000, max_threads = 1;

-- The adaptive aggregation adds a block in parts until its table is frozen. Then only some rows have a state.
SELECT sum(a), countIf(a != b) FROM (SELECT intDiv(x, 4) AS key, countIf(c) AS a, countIf(materialize(c)) AS b
    FROM sparse_flag GROUP BY key)
SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 10000, optimize_aggregation_in_order = 0,
    collect_hash_table_stats_during_aggregation = 0, max_block_size = 65536, max_threads = 1, enable_parallel_replicas = 0,
    log_comment = '06580_adaptive';

SYSTEM FLUSH LOGS query_log;
SELECT 'frozen', ProfileEvents['AdaptiveAggregationLocalFreezes'] > 0 FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND log_comment = '06580_adaptive';

DROP TABLE sparse_flag;
