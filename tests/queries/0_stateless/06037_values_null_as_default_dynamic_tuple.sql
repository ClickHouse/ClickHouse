SET input_format_values_deduce_templates_of_expressions = 0, input_format_null_as_default = 1;

DROP TABLE IF EXISTS t_values_null_dynamic;
CREATE TABLE t_values_null_dynamic (x Tuple(a Dynamic, b UInt8), y Array(Tuple(c Dynamic, d UInt8))) ENGINE = Memory;

INSERT INTO t_values_null_dynamic VALUES (CAST((1, NULL), 'Tuple(a UInt8, b Nullable(Nothing))'), [CAST((2, NULL), 'Tuple(c UInt8, d Nullable(Nothing))')]);
INSERT INTO t_values_null_dynamic VALUES (CAST((3, 4), 'Tuple(a UInt8, b UInt8)'), [CAST((5, 6), 'Tuple(c UInt8, d UInt8)')]);

SELECT x, dynamicType(x.a), y, dynamicType(y[1].c) FROM t_values_null_dynamic ORDER BY x.b;

DROP TABLE t_values_null_dynamic;
