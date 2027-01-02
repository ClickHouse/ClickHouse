-- A VALUES item that is not a literal is parsed by the expression fallback of the Values
-- format (ValuesBlockInputFormat::parseExpression), which replaces the null fields of a
-- Tuple/Array/Map value with type defaults when input_format_null_as_default = 1.
-- Expected behaviour: the declaration of input_format_null_as_default in
-- src/Core/FormatFactorySettings.h -- "NULL fields are initialized with default column
-- values" when the type is not Nullable, and "If column type is nullable, then NULL values
-- are inserted as is, regardless of this setting". Every value below is a function call, so
-- the streaming parser cannot take it and the fallback runs.

SET input_format_null_as_default = 1;
SET input_format_values_interpret_expressions = 1;

DROP TABLE IF EXISTS t_values_tuple_arity;
DROP TABLE IF EXISTS t_values_map_null_field;
DROP TABLE IF EXISTS t_values_map_null_value;
DROP TABLE IF EXISTS t_values_map_nullable_value;

CREATE TABLE t_values_tuple_arity (v Tuple(UInt8, UInt8)) ENGINE = Memory;
CREATE TABLE t_values_map_null_field (v Map(String, UInt8)) ENGINE = Memory;
CREATE TABLE t_values_map_null_value (v Map(String, UInt8)) ENGINE = Memory;
CREATE TABLE t_values_map_nullable_value (v Map(String, Nullable(UInt8))) ENGINE = Memory;

SELECT 'a tuple with more elements than the column type is rejected';
-- Not a value of Tuple(UInt8, UInt8): the missing elements are not filled with defaults.
INSERT INTO t_values_tuple_arity VALUES (tuple(1, NULL, 3)); -- { error TYPE_MISMATCH }
SELECT count() FROM t_values_tuple_arity;

SELECT 'NULL for the whole Map column becomes the column default';
INSERT INTO t_values_map_null_field VALUES (NULL + 1);
SELECT count(), v FROM t_values_map_null_field GROUP BY v;

SELECT 'NULL as a Map value becomes the default of a not nullable value type';
INSERT INTO t_values_map_null_value VALUES (map('a', NULL));
SELECT count(), v FROM t_values_map_null_value GROUP BY v;

SELECT 'NULL as a Map value stays NULL for a nullable value type';
INSERT INTO t_values_map_nullable_value VALUES (map('a', NULL));
SELECT count(), v FROM t_values_map_nullable_value GROUP BY v;

DROP TABLE t_values_tuple_arity;
DROP TABLE t_values_map_null_field;
DROP TABLE t_values_map_null_value;
DROP TABLE t_values_map_nullable_value;
