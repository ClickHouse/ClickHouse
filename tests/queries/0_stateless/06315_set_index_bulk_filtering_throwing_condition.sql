-- Tags: no-parallel-replicas
-- Random settings limits: compile_expressions=(0, 0)
-- With `use_skip_indexes_for_disjunctions`, a set index condition that throws on the values of one granule keeps only that granule in bulk too, as per granule.
DROP TABLE IF EXISTS tbulk_fail;
CREATE TABLE tbulk_fail (a UInt32, b UInt8, INDEX ia a TYPE set(0) GRANULARITY 1, INDEX ib b TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 64, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0;
-- Granule g holds 0 only (g % 4 = 0, dropped by the min/max pre-check of `a != 0`), 0 to 2 (g % 4 = 1, `modulo(10, 0)` throws),
-- 1 and 2 (g % 4 = 2, `modulo(10, a) = 0`) or 1 and 6 (g % 4 = 3, `modulo(10, 6) = 4`).
INSERT INTO tbulk_fail SETTINGS max_insert_threads = 1
SELECT multiIf(intDiv(number, 64) % 4 = 0, 0, intDiv(number, 64) % 4 = 1, number % 3, intDiv(number, 64) % 4 = 2, 1 + number % 2, number % 2 ? 6 : 1), number % 3
FROM numbers(2048);

SET use_query_condition_cache = 0, max_threads = 1, use_skip_indexes = 1, use_skip_indexes_for_disjunctions = 1, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0;

SELECT count() FROM tbulk_fail WHERE a != 0 AND modulo(10, a) = 4 AND (b = 1 OR b = 2) SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_fail WHERE a != 0 AND modulo(10, a) = 4 AND (b = 1 OR b = 2) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '06315_dr0_b0';
SELECT count() FROM tbulk_fail WHERE a != 0 AND modulo(10, a) = 4 AND (b = 1 OR b = 2) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '06315_dr0_b1';
SELECT count() FROM tbulk_fail WHERE a != 0 AND modulo(10, a) = 4 AND (b = 1 OR b = 2) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '06315_dr1_b0';
SELECT count() FROM tbulk_fail WHERE a != 0 AND modulo(10, a) = 4 AND (b = 1 OR b = 2) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '06315_dr1_b1';

SYSTEM FLUSH LOGS query_log;

-- Per path: the marks selected per granule, whether bulk selected the same, and whether bulk evaluated the batch before the granules.
SELECT dr, maxIf(sm, bulk = 0) AS marks, maxIf(sm, bulk = 0) = maxIf(sm, bulk = 1) AS same_marks, maxIf(fe, bulk = 1) > maxIf(fe, bulk = 0) AS bulk_evaluated
FROM
(
    SELECT
        toUInt8(extract(log_comment, '_dr([01])_')) AS dr,
        toUInt8(extract(log_comment, '_b([01])$')) AS bulk,
        ProfileEvents['SelectedMarks'] AS sm,
        ProfileEvents['FunctionExecute'] AS fe
    FROM system.query_log
    WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND event_date >= yesterday() AND match(log_comment, '^06315_dr[01]_b[01]$')
)
GROUP BY dr
ORDER BY dr;

DROP TABLE tbulk_fail;
