-- Pruning by the dictionaries of `LowCardinality` columns must not substitute the values of a column
-- for the values of an expression named like the column.

SET use_low_cardinality_dictionaries_for_part_pruning = 1;
SET min_marks_per_part_to_load_statistics = 0;
SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_lc_expression_name;
CREATE TABLE t_lc_expression_name
(
    id UInt64,
    s LowCardinality(String),
    `lower(s)` LowCardinality(String)
)
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '', write_low_cardinality_complete_dictionaries_marker = 1;
INSERT INTO t_lc_expression_name VALUES (1, 'A', 'z');

SELECT count() FROM t_lc_expression_name WHERE lower(s) = 'a' AND `lower(s)` = 'z';
SELECT count() FROM t_lc_expression_name WHERE lower(s) = 'a' AND `lower(s)` = 'z' SETTINGS use_skip_indexes_on_data_read = 0;
SELECT count() FROM t_lc_expression_name WHERE lower(s) = 'a' SETTINGS use_skip_indexes_on_data_read = 0;

-- The parts are still pruned by the column when the filter has no expression named like it, and not pruned when it has.
SELECT 'plain column', sum(parts) FROM (EXPLAIN ESTIMATE SELECT id FROM t_lc_expression_name WHERE `lower(s)` = 'a');
SELECT 'expression named like the column', sum(parts) FROM (EXPLAIN ESTIMATE SELECT id FROM t_lc_expression_name WHERE lower(s) = 'a' AND `lower(s)` = 'z');

DROP TABLE t_lc_expression_name;
