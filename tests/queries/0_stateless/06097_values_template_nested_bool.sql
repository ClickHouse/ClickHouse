SET input_format_values_deduce_templates_of_expressions = 1;

CREATE TABLE t_values_template_bool (v Tuple(String, UInt8), a Array(String)) ENGINE = Memory;
INSERT INTO t_values_template_bool VALUES ((true, 1), [true, false]), ((false, 2), [false]), ((1, 3), [1]);
INSERT INTO t_values_template_bool VALUES ((4, 4), [4]), ((true, 5), [true]);
SELECT * FROM t_values_template_bool ORDER BY v.2;
DROP TABLE t_values_template_bool;

SET input_format_values_accurate_types_of_literals = 0;

CREATE TABLE t_values_template_bool (v Tuple(String, UInt8), a Array(String)) ENGINE = Memory;
INSERT INTO t_values_template_bool VALUES ((true, 1), [true]), ((1, 2), [0]), (('yes', 3), ['off']);
INSERT INTO t_values_template_bool VALUES ((false, 4), [false]), (('yes', 5), ['off']);
SELECT * FROM t_values_template_bool ORDER BY v.2;
DROP TABLE t_values_template_bool;

CREATE TABLE t_values_template_deep (v Tuple(Tuple(String, UInt8), UInt8), a Array(Array(String))) ENGINE = Memory;
INSERT INTO t_values_template_deep VALUES (((true, 1), 1), [[true]]), (((0, 2), 2), [['Y']]);
SELECT * FROM t_values_template_deep ORDER BY v.2;
DROP TABLE t_values_template_deep;
