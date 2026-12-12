-- Pruning by the dictionaries of `LowCardinality` columns must not substitute the values of a column
-- for the values of an expression named like the column.

SET use_low_cardinality_dictionaries_for_part_pruning = 1;
SET min_marks_per_part_to_load_statistics = 0;
SET use_query_condition_cache = 0;
SET allow_suspicious_low_cardinality_types = 1;
SET optimize_use_implicit_projections = 0;

DROP TABLE IF EXISTS t_lc_expression_name;
CREATE TABLE t_lc_expression_name
(
    id UInt64,
    s LowCardinality(String),
    `lower(s)` LowCardinality(String),
    `notEmpty(s)` LowCardinality(UInt8),
    `startsWith(s, 'A')` LowCardinality(UInt8)
)
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '', write_low_cardinality_complete_dictionaries_marker = 1;
INSERT INTO t_lc_expression_name VALUES (1, 'A', 'z', 0, 0);

SELECT count() FROM t_lc_expression_name WHERE lower(s) = 'a' AND `lower(s)` = 'z';
SELECT count() FROM t_lc_expression_name WHERE lower(s) = 'a' AND `lower(s)` = 'z' SETTINGS use_skip_indexes_on_data_read = 0;
SELECT count() FROM t_lc_expression_name WHERE lower(s) = 'a' SETTINGS use_skip_indexes_on_data_read = 0;

-- The index condition normalizes `not(empty(s))` to `notEmpty(s)`.
SELECT count() FROM t_lc_expression_name WHERE NOT empty(s) AND `notEmpty(s)` = 0;
SELECT count() FROM t_lc_expression_name WHERE NOT empty(s) AND `notEmpty(s)` = 0 SETTINGS use_skip_indexes_on_data_read = 0;

-- The name of a constant can be written differently.
SELECT count() FROM t_lc_expression_name WHERE startsWith(s, 'A') AND `startsWith(s, 'A')` = 0;
SELECT count() FROM t_lc_expression_name WHERE startsWith(s, 'A') AND `startsWith(s, 'A')` = 0 SETTINGS use_skip_indexes_on_data_read = 0;

-- The parts are still pruned by a column with an ordinary name, and never by a column named like an expression.
SELECT 'plain column', sum(parts) FROM (EXPLAIN ESTIMATE SELECT id FROM t_lc_expression_name WHERE s = 'B');
SELECT 'column named like an expression', sum(parts) FROM (EXPLAIN ESTIMATE SELECT id FROM t_lc_expression_name WHERE `lower(s)` = 'a');

DROP TABLE t_lc_expression_name;
