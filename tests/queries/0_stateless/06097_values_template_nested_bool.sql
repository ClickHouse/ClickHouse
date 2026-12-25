SET input_format_values_deduce_templates_of_expressions = 1;

CREATE TABLE t_values_template_bool (v Tuple(String, UInt8), a Array(String)) ENGINE = Memory;
INSERT INTO t_values_template_bool VALUES ((true, 1), [true, false]), ((false, 2), [false]), ((1, 3), [1]);
INSERT INTO t_values_template_bool VALUES ((4, 4), [4]), ((true, 5), [true]);
SELECT * FROM t_values_template_bool ORDER BY v.2;
DROP TABLE t_values_template_bool;
