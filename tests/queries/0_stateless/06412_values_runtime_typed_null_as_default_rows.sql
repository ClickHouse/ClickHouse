-- With `input_format_null_as_default`, the interpreted `VALUES` path for runtime-typed values substitutes the
-- defaults of the destination types for nested NULLs, also in arrays and maps of several elements, and for a
-- named tuple compared with a set of `Dynamic` values the element names are kept.

SET input_format_values_deduce_templates_of_expressions = 0;
SET input_format_null_as_default = 1;

-- The value beneath a NULL is not persisted.
CREATE TABLE t_tuple (x Tuple(UInt8, Dynamic)) ENGINE = Memory;
INSERT INTO t_tuple VALUES (tuple(nullIf(toUInt8(42), toUInt8(42)), CAST(2, 'Dynamic')));
SELECT x FROM t_tuple;

-- The default of the destination type, not of the source type, and the value beneath a NULL is not converted.
CREATE TABLE t_enum (x Tuple(Enum8('a' = 1, 'b' = 2), Dynamic)) ENGINE = Memory;
INSERT INTO t_enum VALUES (tuple(nullIf(toInt8(7), toInt8(7)), CAST(1, 'Dynamic')));
SELECT x FROM t_enum;

-- Arrays and maps of runtime-typed elements, including empty ones and elements of different types.
CREATE TABLE t_array (n UInt8, x Array(UInt8)) ENGINE = Memory;
INSERT INTO t_array VALUES (1, CAST([NULL, 2], 'Array(Dynamic)'));
INSERT INTO t_array VALUES (2, CAST([], 'Array(Dynamic)'));
INSERT INTO t_array VALUES (3, CAST([NULL, 2, 3::UInt16, '4'::String], 'Array(Dynamic)'));
SELECT n, x FROM t_array ORDER BY n;

CREATE TABLE t_map (n UInt8, x Map(String, UInt8)) ENGINE = Memory;
INSERT INTO t_map VALUES (1, CAST(map('k', NULL, 'm', 5), 'Map(String, Dynamic)'));
INSERT INTO t_map VALUES (2, CAST(map(), 'Map(String, Dynamic)'));
SELECT n, x FROM t_map ORDER BY n;

-- The same for named tuples matched by name: the rows of the array have different actual types.
CREATE TABLE t_array_tuple (n UInt8, x Array(Tuple(a UInt8, b String))) ENGINE = Memory;
INSERT INTO t_array_tuple VALUES (1, CAST([NULL, CAST(('x', 2), 'Tuple(b String, a UInt8)'), CAST((3, 'y'), 'Tuple(a UInt8, b String)')], 'Array(Dynamic)'));
INSERT INTO t_array_tuple VALUES (2, CAST([], 'Array(Dynamic)'));
INSERT INTO t_array_tuple VALUES (3, [CAST(tuple(nullIf(toUInt8(42), toUInt8(42)), 'z'), 'Tuple(a Nullable(UInt8), b String)')::Dynamic]);
SELECT n, x FROM t_array_tuple ORDER BY n;

-- A named tuple inside `Dynamic` keeps its names for `IN`.
CREATE TABLE t_in (v Tuple(a UInt8, b UInt8)) ENGINE = Memory;
INSERT INTO t_in VALUES ((1, 2));
SELECT
    v IN (SELECT CAST(CAST((1, 2), 'Tuple(a UInt8, b UInt8)'), 'Dynamic')),
    v NOT IN (SELECT CAST(CAST((1, 2), 'Tuple(a UInt8, b UInt8)'), 'Dynamic'))
FROM t_in;

DROP TABLE t_tuple;
DROP TABLE t_enum;
DROP TABLE t_array;
DROP TABLE t_map;
DROP TABLE t_in;
DROP TABLE t_array_tuple;
