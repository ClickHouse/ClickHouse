-- Primary key analysis over a space-filling curve whose arguments are expressions, such as `toUnixTimestamp(t)`.
-- A condition on an argument expression prunes granules the same way as a condition on an argument column.

SET parallel_replicas_index_analysis_only_on_coordinator = 0;
SET use_primary_key = 1, analyze_index_with_space_filling_curves = 1, max_streams_for_merge_tree_reading = 1;

DROP TABLE IF EXISTS t_curve_expression_arguments;

CREATE TABLE t_curve_expression_arguments (x UInt32, t DateTime('UTC'))
ENGINE = MergeTree ORDER BY hilbertEncode(x, toUnixTimestamp(t))
SETTINGS index_granularity = 1;

INSERT INTO t_curve_expression_arguments SELECT number DIV 32, toDateTime(number % 32, 'UTC') FROM numbers(1024);

SET force_primary_key = 1;
SELECT count() FROM t_curve_expression_arguments WHERE x >= 10 AND x <= 20 AND toUnixTimestamp(t) >= 20 AND toUnixTimestamp(t) <= 30 SETTINGS max_rows_to_read = 200;
SELECT count() FROM t_curve_expression_arguments WHERE toUnixTimestamp(t) = 10 SETTINGS max_rows_to_read = 50;
SELECT count() FROM t_curve_expression_arguments WHERE x = 10 AND toUnixTimestamp(t) < 10 SETTINGS max_rows_to_read = 15;

-- A condition on `t` doesn't match the argument `toUnixTimestamp(t)`, so it doesn't prune, but the result is right.
SET force_primary_key = 0;
SELECT count() FROM t_curve_expression_arguments WHERE t >= toDateTime(20, 'UTC') AND t <= toDateTime(30, 'UTC');

DROP TABLE t_curve_expression_arguments;

-- The same for `mortonEncode` with two argument expressions.

DROP TABLE IF EXISTS t_curve_two_expression_arguments;

CREATE TABLE t_curve_two_expression_arguments (x UInt32, t DateTime('UTC'))
ENGINE = MergeTree ORDER BY mortonEncode(intDiv(x, 2), toUnixTimestamp(t))
SETTINGS index_granularity = 1;

INSERT INTO t_curve_two_expression_arguments SELECT number DIV 32, toDateTime(number % 32, 'UTC') FROM numbers(1024);

SET force_primary_key = 1;
-- Both matching modes must recognize an argument with a typed constant in the key expression.
SELECT count() FROM t_curve_two_expression_arguments WHERE intDiv(x, 2) = 3 AND toUnixTimestamp(t) >= 20
SETTINGS analyze_index_match_key_by_structure = 0, max_rows_to_read = 40;
SELECT count() FROM t_curve_two_expression_arguments WHERE intDiv(x, 2) >= 8 AND toUnixTimestamp(t) < 4
SETTINGS analyze_index_match_key_by_structure = 1, max_rows_to_read = 100;

DROP TABLE t_curve_two_expression_arguments;

-- A curve with a range mask expression, like `tuple(m)`, encodes only the arguments after the mask, so it isn't analyzed.

SET force_primary_key = 0;

DROP TABLE IF EXISTS t_curve_mask_expression;

CREATE TABLE t_curve_mask_expression (m UInt8, x UInt32, INDEX idx mortonEncode(tuple(m), x) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY mortonEncode(tuple(m), x) PARTITION BY mortonEncode(tuple(m), x)
SETTINGS index_granularity = 1;
INSERT INTO t_curve_mask_expression SELECT 1, toUInt32(number) FROM numbers(16);

SELECT count() FROM t_curve_mask_expression WHERE x = 10;
SELECT count() FROM t_curve_mask_expression WHERE x = 10 SETTINGS use_primary_key = 0;
SELECT count() FROM t_curve_mask_expression WHERE x = 10 SETTINGS use_primary_key = 0, use_skip_indexes = 0;

DROP TABLE t_curve_mask_expression;
