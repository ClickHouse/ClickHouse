-- The template of an expression in `INSERT ... VALUES` must see the settings of the query: `rewrite_in_to_join`
-- does not apply to `IN` with a constant expression on its right side, so it is not changed for it.

SET rewrite_in_to_join = 1;

DROP TABLE IF EXISTS t_values_in_constant_expression;
CREATE TABLE t_values_in_constant_expression (x Bool) ENGINE = Memory;

INSERT INTO t_values_in_constant_expression VALUES ((1 IN range(3)) AND getSetting('rewrite_in_to_join'));
INSERT INTO t_values_in_constant_expression VALUES ((1 IN CAST([1, 2], 'Array(UInt8)')) AND getSetting('rewrite_in_to_join'));
INSERT INTO t_values_in_constant_expression SETTINGS input_format_values_deduce_templates_of_expressions = 0 VALUES ((1 IN range(3)) AND getSetting('rewrite_in_to_join'));

SELECT x FROM t_values_in_constant_expression;

DROP TABLE t_values_in_constant_expression;
