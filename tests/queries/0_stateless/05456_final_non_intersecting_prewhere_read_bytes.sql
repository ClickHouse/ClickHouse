-- With `optimize_move_to_prewhere_if_final_non_intersecting`, FINAL reads the other columns only for the rows that pass a
-- condition on a column outside the sorting key, on the key ranges that it reads without merging.

DROP TABLE IF EXISTS t_final_prewhere_bytes;
CREATE TABLE t_final_prewhere_bytes (key UInt64, v UInt64, payload String, ver UInt64)
ENGINE = ReplacingMergeTree(ver) ORDER BY key
SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0;
SYSTEM STOP MERGES t_final_prewhere_bytes;
-- With `optimize_on_insert`, the insert creates a merged part (level 1).
INSERT INTO t_final_prewhere_bytes SELECT number, number % 1000, repeat(toString(number), 20), 1 FROM numbers(100000) SETTINGS optimize_on_insert = 1;
INSERT INTO t_final_prewhere_bytes SELECT number, number % 1000, 'new', 2 FROM numbers(50000, 1000);

SET optimize_move_to_prewhere = 1, optimize_move_to_prewhere_if_final = 1, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0;
-- Read the whole `payload`, not only `payload.size`.
SET optimize_functions_to_subcolumns = 0;

SELECT count(), sum(length(payload)) FROM t_final_prewhere_bytes FINAL WHERE v = 7
SETTINGS optimize_move_to_prewhere_if_final_non_intersecting = 0, log_comment = '05456_off';
SELECT count(), sum(length(payload)) FROM t_final_prewhere_bytes FINAL WHERE v = 7
SETTINGS optimize_move_to_prewhere_if_final_non_intersecting = 1, log_comment = '05456_on';

SYSTEM FLUSH LOGS query_log;

SELECT maxIf(read_bytes, log_comment = '05456_on') * 5 < maxIf(read_bytes, log_comment = '05456_off')
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday();

DROP TABLE t_final_prewhere_bytes;
