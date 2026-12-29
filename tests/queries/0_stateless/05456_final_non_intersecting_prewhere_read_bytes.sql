-- With `optimize_move_to_prewhere_if_final_non_intersecting`, a FINAL query with a selective condition on a column outside
-- the sorting key reads the other columns only for the rows that pass it, on the key ranges that FINAL reads without merging.

DROP TABLE IF EXISTS t_final_prewhere_bytes;
CREATE TABLE t_final_prewhere_bytes (key UInt64, v UInt64, payload String, ver UInt64)
ENGINE = ReplacingMergeTree(ver) ORDER BY key
SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0;
SYSTEM STOP MERGES t_final_prewhere_bytes;
-- With `optimize_on_insert`, the insert already creates a merged part (level 1).
INSERT INTO t_final_prewhere_bytes SELECT number, number % 1000, repeat(toString(number), 20), 1 FROM numbers(100000)
SETTINGS optimize_on_insert = 1;
INSERT INTO t_final_prewhere_bytes SELECT number, number % 1000, 'new', 2 FROM numbers(50000, 1000);

-- `optimize_functions_to_subcolumns` would read only `payload.size` for `length(payload)`.
SET optimize_move_to_prewhere = 1, optimize_move_to_prewhere_if_final = 1, use_query_condition_cache = 0, optimize_functions_to_subcolumns = 0;

SELECT count(), sum(length(payload)) FROM t_final_prewhere_bytes FINAL WHERE v = 7
SETTINGS optimize_move_to_prewhere_if_final_non_intersecting = 0, log_comment = '05456_off';
SELECT count(), sum(length(payload)) FROM t_final_prewhere_bytes FINAL WHERE v = 7
SETTINGS optimize_move_to_prewhere_if_final_non_intersecting = 1, log_comment = '05456_on';

-- The cheap condition is applied before the heavy one in front of it, like in the WHERE, so the heavy one reads `payload`
-- only for the rows that pass `v = 7`. It needs separate PREWHERE steps for the two conditions.
SELECT count(), sum(length(payload)) FROM t_final_prewhere_bytes FINAL WHERE startsWithCaseInsensitive(payload, '1') AND v = 7
SETTINGS optimize_move_to_prewhere_if_final_non_intersecting = 0, log_comment = '05456_reorder_off';
SELECT count(), sum(length(payload)) FROM t_final_prewhere_bytes FINAL WHERE startsWithCaseInsensitive(payload, '1') AND v = 7
SETTINGS optimize_move_to_prewhere_if_final_non_intersecting = 1, enable_multiple_prewhere_read_steps = 1, log_comment = '05456_reorder_on';

SYSTEM FLUSH LOGS query_log;

SELECT
    on.read_bytes * 5 < off.read_bytes,
    on.marks_non_intersecting > 0 AND on.marks_non_intersecting = off.marks_non_intersecting,
    on.marks_merged > 0 AND on.marks_merged = off.marks_merged
FROM
(
    SELECT read_bytes, ProfileEvents['SelectedMarksFinalNonIntersecting'] AS marks_non_intersecting,
        ProfileEvents['SelectedMarksFinalMerged'] AS marks_merged
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05456_on' AND event_date >= yesterday()
) AS on,
(
    SELECT read_bytes, ProfileEvents['SelectedMarksFinalNonIntersecting'] AS marks_non_intersecting,
        ProfileEvents['SelectedMarksFinalMerged'] AS marks_merged
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05456_off' AND event_date >= yesterday()
) AS off;

SELECT on.read_bytes * 5 < off.read_bytes
FROM
(
    SELECT read_bytes FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05456_reorder_on' AND event_date >= yesterday()
) AS on,
(
    SELECT read_bytes FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05456_reorder_off' AND event_date >= yesterday()
) AS off;

DROP TABLE t_final_prewhere_bytes;

-- On the ranges that FINAL merges, the WHERE filters in steps as without the setting: the comparison of arrays, which `and`
-- does not evaluate lazily, runs only on the rows that pass `v = 0` before it, so no block without such rows executes it.
DROP TABLE IF EXISTS t_final_prewhere_staged;
CREATE TABLE t_final_prewhere_staged (k UInt64, v UInt64, a Array(UInt64)) ENGINE = ReplacingMergeTree ORDER BY k;
SYSTEM STOP MERGES t_final_prewhere_staged;
-- Two parts with the same keys: FINAL merges all ranges.
INSERT INTO t_final_prewhere_staged SELECT number, number, [number] FROM numbers(100000);
INSERT INTO t_final_prewhere_staged SELECT number, number, [number + 2] FROM numbers(100000);

SELECT sum(k) FROM t_final_prewhere_staged FINAL WHERE v = 0 AND a != [toUInt64(1)]
SETTINGS optimize_move_to_prewhere_if_final_non_intersecting = 0, max_threads = 1, query_plan_optimize_lazy_final = 0,
    compile_expressions = 0, log_comment = '05456_staged_off';
SELECT sum(k) FROM t_final_prewhere_staged FINAL WHERE v = 0 AND a != [toUInt64(1)]
SETTINGS optimize_move_to_prewhere_if_final_non_intersecting = 1, max_threads = 1, query_plan_optimize_lazy_final = 0,
    compile_expressions = 0, log_comment = '05456_staged_on';

SYSTEM FLUSH LOGS query_log;

SELECT on.function_executions = off.function_executions
FROM
(
    SELECT ProfileEvents['FunctionExecute'] AS function_executions FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05456_staged_on' AND event_date >= yesterday()
) AS on,
(
    SELECT ProfileEvents['FunctionExecute'] AS function_executions FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05456_staged_off' AND event_date >= yesterday()
) AS off;

DROP TABLE t_final_prewhere_staged;
