-- Tags: no-parallel-replicas
-- Random settings limits: compile_expressions=(0, 0)
-- With `use_skip_indexes_for_disjunctions`, the set index is evaluated in bulk too, with the same result as per granule.
DROP TABLE IF EXISTS tbulk_or;
CREATE TABLE tbulk_or (k UInt64, a UInt32, b UInt64, c UInt64, s String,
    INDEX ia a TYPE set(0) GRANULARITY 1, INDEX ib b TYPE bloom_filter GRANULARITY 1, INDEX ic c TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0;
-- Every granule holds `a = 0` and `a = 99`, so the set's min/max pre-check prunes nothing.
INSERT INTO tbulk_or SETTINGS max_insert_threads = 1 SELECT number, multiIf(number % 8 = 0, 0, number % 8 = 1, 99, intHash32(number) % 100), intHash64(number) % 100, intHash64(number + 1) % 100, toString(number) FROM numbers(8000);
SELECT sum(marks) FROM system.parts WHERE database = currentDatabase() AND table = 'tbulk_or' AND active;

SET use_query_condition_cache = 0, max_threads = 1, use_skip_indexes = 1, use_skip_indexes_for_disjunctions = 1, use_skip_indexes_for_disjunctions_max_rpn_elements = 128, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0;

-- The `OR` holds no index leaf.
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND b = 7 AND (s LIKE '%72%' OR s LIKE '%11%') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND b = 7 AND (s LIKE '%72%' OR s LIKE '%11%') SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '05978_q1_dr0_b0';
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND b = 7 AND (s LIKE '%72%' OR s LIKE '%11%') SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '05978_q1_dr0_b1';
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND b = 7 AND (s LIKE '%72%' OR s LIKE '%11%') SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '05978_q1_dr1_b0';
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND b = 7 AND (s LIKE '%72%' OR s LIKE '%11%') SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '05978_q1_dr1_b1';

-- An `OR` across two other indexes, the set leaf is a conjunct.
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '05978_q2_dr0_b0';
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '05978_q2_dr0_b1';
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '05978_q2_dr1_b0';
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '05978_q2_dr1_b1';
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS use_skip_indexes_for_disjunctions = 0, secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '05978_q2nodisj';

-- The set leaves are inside the `OR`.
SELECT count() FROM tbulk_or WHERE (a IN (1, 2, 3) AND b = 7) OR (a = 50 AND c = 9) SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_or WHERE (a IN (1, 2, 3) AND b = 7) OR (a = 50 AND c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '05978_q3_dr0_b0';
SELECT count() FROM tbulk_or WHERE (a IN (1, 2, 3) AND b = 7) OR (a = 50 AND c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '05978_q3_dr0_b1';
SELECT count() FROM tbulk_or WHERE (a IN (1, 2, 3) AND b = 7) OR (a = 50 AND c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '05978_q3_dr1_b0';
SELECT count() FROM tbulk_or WHERE (a IN (1, 2, 3) AND b = 7) OR (a = 50 AND c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '05978_q3_dr1_b1';

-- A non-zero seek gap.
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS merge_tree_min_rows_for_seek = 64, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '05978_q2s_dr0_b0';
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS merge_tree_min_rows_for_seek = 64, secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '05978_q2s_dr0_b1';
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS merge_tree_min_rows_for_seek = 64, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '05978_q2s_dr1_b0';
SELECT count() FROM tbulk_or WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS merge_tree_min_rows_for_seek = 64, secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '05978_q2s_dr1_b1';

-- A bounded `set(N)` index is still evaluated per granule with an `OR`. 8 rows per granule, so it never overflows.
DROP TABLE IF EXISTS tbulk_or_n;
CREATE TABLE tbulk_or_n (k UInt64, a UInt32, b UInt64, c UInt64,
    INDEX ia a TYPE set(100) GRANULARITY 1, INDEX ib b TYPE bloom_filter GRANULARITY 1, INDEX ic c TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0;
INSERT INTO tbulk_or_n SETTINGS max_insert_threads = 1 SELECT number, multiIf(number % 8 = 0, 0, number % 8 = 1, 99, intHash32(number) % 100), intHash64(number) % 100, intHash64(number + 1) % 100 FROM numbers(3000);

SELECT count() FROM tbulk_or_n WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_or_n WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '05978_n2_dr0_b0';
SELECT count() FROM tbulk_or_n WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '05978_n2_dr0_b1';
SELECT count() FROM tbulk_or_n WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '05978_n2_dr1_b0';
SELECT count() FROM tbulk_or_n WHERE a IN (1, 2, 3) AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '05978_n2_dr1_b1';

SYSTEM FLUSH LOGS query_log;

-- Per query and path: whether bulk filtering ran, and whether it selected the same marks.
SELECT q, dr,
    maxIf(fe, bulk = 0) - maxIf(fe, bulk = 1) >= 100 AS bulk_mode,
    maxIf(sm, bulk = 0) = maxIf(sm, bulk = 1) AS same_marks
FROM
(
    SELECT
        extract(log_comment, '^05978_(q[0-9a-z]+)_') AS q,
        toUInt8(extract(log_comment, '_dr([01])_')) AS dr,
        toUInt8(extract(log_comment, '_b([01])$')) AS bulk,
        ProfileEvents['FunctionExecute'] AS fe,
        ProfileEvents['SelectedMarks'] AS sm
    FROM system.query_log
    WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND event_date >= yesterday() AND match(log_comment, '^05978_q[0-9a-z]+_dr[01]_b[01]$')
)
GROUP BY q, dr
ORDER BY q, dr;

SELECT q, dr,
    maxIf(fe, bulk = 0) = maxIf(fe, bulk = 1) AS per_granule,
    maxIf(sm, bulk = 0) = maxIf(sm, bulk = 1) AS same_marks
FROM
(
    SELECT
        extract(log_comment, '^05978_(n[0-9])_') AS q,
        toUInt8(extract(log_comment, '_dr([01])_')) AS dr,
        toUInt8(extract(log_comment, '_b([01])$')) AS bulk,
        ProfileEvents['FunctionExecute'] AS fe,
        ProfileEvents['SelectedMarks'] AS sm
    FROM system.query_log
    WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND event_date >= yesterday() AND match(log_comment, '^05978_n[0-9]_dr[01]_b[01]$')
)
GROUP BY q, dr
ORDER BY q, dr;

-- The disjunction analysis still prunes while the set index is in bulk mode.
SELECT maxIf(ProfileEvents['SelectedMarks'], log_comment = '05978_q2nodisj') > maxIf(ProfileEvents['SelectedMarks'], log_comment = '05978_q2_dr0_b1')
FROM system.query_log
WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND event_date >= yesterday() AND log_comment IN ('05978_q2nodisj', '05978_q2_dr0_b1');

DROP TABLE tbulk_or;
DROP TABLE tbulk_or_n;
