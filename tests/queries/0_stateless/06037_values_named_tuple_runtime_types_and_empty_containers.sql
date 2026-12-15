-- The interpreted `VALUES` path must store the same value as `INSERT ... SELECT` for named tuples:
-- 1. when an empty container or a `NULL` follows a converted named tuple (the type of the converted
--    value must not depend on the last element of a container);
-- 2. when the named tuple is carried by `Dynamic` or `Variant` (its names are not known from the declared type).

SET allow_experimental_dynamic_type = 1, allow_experimental_variant_type = 1;

DROP TABLE IF EXISTS t_values_named_tuple_empty;
CREATE TABLE t_values_named_tuple_empty (src String, x Array(Array(Tuple(a Dynamic, b Dynamic)))) ENGINE = Memory;
INSERT INTO t_values_named_tuple_empty SETTINGS input_format_values_deduce_templates_of_expressions = 0 VALUES ('VALUES', [[tuple('b', 'a')(1, 2)], []]);
INSERT INTO t_values_named_tuple_empty SELECT 'SELECT', [[tuple('b', 'a')(1, 2)], []];
SELECT src, x FROM t_values_named_tuple_empty ORDER BY src;
DROP TABLE t_values_named_tuple_empty;

DROP TABLE IF EXISTS t_values_named_tuple_empty_map;
CREATE TABLE t_values_named_tuple_empty_map (src String, x Array(Map(String, Tuple(a Dynamic, b Dynamic)))) ENGINE = Memory;
INSERT INTO t_values_named_tuple_empty_map SETTINGS input_format_values_deduce_templates_of_expressions = 0 VALUES ('VALUES', [map('k', tuple('b', 'a')(1, 2)), map()]);
INSERT INTO t_values_named_tuple_empty_map SELECT 'SELECT', [map('k', tuple('b', 'a')(1, 2)), map()];
SELECT src, x FROM t_values_named_tuple_empty_map ORDER BY src;
DROP TABLE t_values_named_tuple_empty_map;

DROP TABLE IF EXISTS t_values_named_tuple_null;
CREATE TABLE t_values_named_tuple_null (src String, x Array(Nullable(Tuple(a Dynamic, b Dynamic)))) ENGINE = Memory;
INSERT INTO t_values_named_tuple_null SETTINGS input_format_values_deduce_templates_of_expressions = 0 VALUES ('VALUES', [tuple('b', 'a')(1, 2), NULL]);
INSERT INTO t_values_named_tuple_null SELECT 'SELECT', [tuple('b', 'a')(1, 2), NULL];
SELECT src, x FROM t_values_named_tuple_null ORDER BY src;
DROP TABLE t_values_named_tuple_null;

DROP TABLE IF EXISTS t_values_named_tuple_runtime;
CREATE TABLE t_values_named_tuple_runtime (src String, x Tuple(a UInt8, b UInt8)) ENGINE = Memory;
INSERT INTO t_values_named_tuple_runtime SETTINGS input_format_values_deduce_templates_of_expressions = 0 VALUES ('VALUES Dynamic', CAST(tuple('b', 'a')(1, 2), 'Dynamic'));
INSERT INTO t_values_named_tuple_runtime SELECT 'SELECT Dynamic', CAST(tuple('b', 'a')(1, 2), 'Dynamic');
INSERT INTO t_values_named_tuple_runtime SETTINGS input_format_values_deduce_templates_of_expressions = 0 VALUES ('VALUES Variant', CAST(tuple('b', 'a')(1, 2), 'Variant(Tuple(b UInt8, a UInt8), String)'));
INSERT INTO t_values_named_tuple_runtime SETTINGS input_format_values_deduce_templates_of_expressions = 1 VALUES ('VALUES Variant template', CAST(tuple('b', 'a')(1, 2), 'Variant(Tuple(b UInt8, a UInt8), String)'));
INSERT INTO t_values_named_tuple_runtime SELECT 'SELECT Variant', CAST(tuple('b', 'a')(1, 2), 'Variant(Tuple(b UInt8, a UInt8), String)');
SELECT src, x FROM t_values_named_tuple_runtime ORDER BY src;

SELECT 'guard';
INSERT INTO t_values_named_tuple_runtime SETTINGS input_format_values_deduce_templates_of_expressions = 0 VALUES ('VALUES Dynamic', CAST(tuple('b2', 'a')(1, 2), 'Dynamic')); -- { error CANNOT_CONVERT_TYPE }
INSERT INTO t_values_named_tuple_runtime SELECT 'SELECT Dynamic', CAST(tuple('b2', 'a')(1, 2), 'Dynamic'); -- { error CANNOT_CONVERT_TYPE }
SELECT count() FROM t_values_named_tuple_runtime;
DROP TABLE t_values_named_tuple_runtime;
