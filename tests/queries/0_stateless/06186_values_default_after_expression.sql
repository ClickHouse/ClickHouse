-- `DEFAULT` in a column whose previous row was read as an expression.
DROP TABLE IF EXISTS t_values_default_after_expression;
CREATE TABLE t_values_default_after_expression (k UInt8, x UInt64 DEFAULT 42, y UInt64 DEFAULT 43, e Enum8('a' = 1, 'b' = 2)) ENGINE = MergeTree ORDER BY k;

INSERT INTO t_values_default_after_expression VALUES (1, 1 + 1, 2 + 2, 1 + 1), (2, DEFAULT, default, DEFAULT), (3, 3 + 3, 4 + 4, 1 + 1), (4, Default, DEFAULT, DEFAULT,), (5, 7, 8, 'b');
INSERT INTO t_values_default_after_expression SETTINGS input_format_values_deduce_templates_of_expressions = 0 VALUES (11, 1 + 1, 2 + 2, 1 + 1), (12, DEFAULT, DEFAULT, DEFAULT);
INSERT INTO t_values_default_after_expression SETTINGS input_format_values_interpret_expressions = 0 VALUES (21, 1 + 1, 2 + 2, 1 + 1), (22, DEFAULT, DEFAULT, DEFAULT);

SELECT * FROM t_values_default_after_expression ORDER BY k;
DROP TABLE t_values_default_after_expression;
