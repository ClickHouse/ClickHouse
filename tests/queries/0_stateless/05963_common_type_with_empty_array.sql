-- An empty array next to a geometry type keeps the geometry type in the common type.

SELECT toTypeName(if(number = 0, [(0., 0.), (1., 1.)]::LineString, [])), wkt(if(number = 0, [(0., 0.), (1., 1.)]::LineString, [])) FROM numbers(2);
SELECT toTypeName(if(number = 0, [], [(0., 0.), (1., 1.)]::LineString)), wkt(if(number = 0, [], [(0., 0.), (1., 1.)]::LineString)) FROM numbers(2);
SELECT toTypeName(if(number = 0, [(0., 0.), (1., 1.)]::MultiPoint, [])), wkt(if(number = 0, [(0., 0.), (1., 1.)]::MultiPoint, [])) FROM numbers(2);
SELECT toTypeName(if(number = 0, [[(0., 0.), (1., 1.)]]::MultiLineString, [])), wkt(if(number = 0, [[(0., 0.), (1., 1.)]]::MultiLineString, [])) FROM numbers(2);
SELECT toTypeName(if(number = 0, [[(0., 0.), (1., 1.)]]::MultiLineString, [[]])), wkt(if(number = 0, [[(0., 0.), (1., 1.)]]::MultiLineString, [[]])) FROM numbers(2);
SELECT toTypeName(if(number = 0, [[[(0., 0.), (1., 0.), (1., 1.)]]]::MultiPolygon, [])), wkt(if(number = 0, [[[(0., 0.), (1., 0.), (1., 1.)]]]::MultiPolygon, [])) FROM numbers(2);
SELECT toTypeName(if(number = 0, [[[(0., 0.), (1., 0.), (1., 1.)]]]::MultiPolygon, [[[]]])), wkt(if(number = 0, [[[(0., 0.), (1., 0.), (1., 1.)]]]::MultiPolygon, [[[]]])) FROM numbers(2);
SELECT toTypeName(if(number = 0, [(0., 0.)]::Ring, [])), toTypeName(if(number = 0, [[(0., 0.)]]::Polygon, [])), toTypeName(if(number = 0, [[[(0., 0.)]]]::MultiPolygon, [[]])) FROM numbers(1);

SELECT toTypeName(multiIf(number = 0, [], number = 1, [(0., 0.), (1., 1.)]::LineString, [])), wkt(multiIf(number = 0, [], number = 1, [(0., 0.), (1., 1.)]::LineString, [])) FROM numbers(3);
SELECT toTypeName(multiIf(number = 0, [(0., 0.)]::LineString, number = 1, [(1., 1.)]::LineString, [])) FROM numbers(1);
SELECT toTypeName(arrayConcat([], [(0., 0.), (1., 1.)]::LineString)), wkt(arrayConcat([], [(0., 0.), (1., 1.)]::LineString));
SELECT toTypeName([[(0., 0.), (1., 1.)]::LineString, []]);
SELECT toTypeName(x), length(x) FROM (SELECT [(0., 0.), (1., 1.)]::LineString AS x UNION ALL SELECT []) ORDER BY length(x);
SELECT toTypeName(if(number = 0, tuple([(0., 0.)]::LineString, 1), tuple([], 2))), toTypeName(if(number = 0, map(1, [(0., 0.)]::LineString), map(1, []))) FROM numbers(1);
SELECT toTypeName(if(number = 0, [(0., 0.), (1., 1.)]::LineString, [])) FROM numbers(1) SETTINGS use_variant_as_common_type = 0;
SELECT toTypeName(if(number = 0, [(0., 0.), (1., 1.)]::LineString, [])) FROM numbers(1) SETTINGS use_variant_as_common_type = 1;

-- Unchanged: no custom name on the array level, or an empty array that cannot be cast to the other type.
SELECT toTypeName(if(number = 0, [1], [])) AS t1, toTypeName(if(number = 0, [true], [])) AS t2, toTypeName(if(number = 0, [], [[]])) AS t3 FROM numbers(1);
SELECT toTypeName(if(number = 0, [[]], [1])) FROM numbers(1) SETTINGS use_variant_as_common_type = 1;
SELECT if(number = 0, [[]], [1]) FROM numbers(1) SETTINGS use_variant_as_common_type = 0; -- { serverError NO_COMMON_TYPE }
SELECT toTypeName(multiIf(number = 0, [], number = 1, NULL, [(0., 0.)]::LineString)) FROM numbers(1) SETTINGS use_variant_as_common_type = 1;

-- Unchanged: several different names next to an empty array, in either order.
WITH [(0., 0.), (1., 0.), (1., 1.), (0., 0.)] AS shape
SELECT toTypeName(multiIf(number = 0, shape::LineString, number = 1, shape::Ring, [])), wkt(multiIf(number = 0, shape::LineString, number = 1, shape::Ring, [])), wkt(multiIf(number = 1, shape::Ring, number = 0, shape::LineString, [])) FROM numbers(2);
SELECT toTypeName(multiIf(number = 0, [[(0., 0.)]::LineString], number = 1, [[(0., 0.)]::Ring], [[]])), toTypeName(multiIf(number = 0, [(0., 0.)]::LineString, number = 1, [(0., 0.)]::Array(Point), [])) FROM numbers(1);

-- Unchanged: array-level names that are not geometry types, and the `Quantized` codec.
SET flatten_nested = 0;
DROP TABLE IF EXISTS t_common_type_empty_array;
CREATE TABLE t_common_type_empty_array (n Nested(a UInt32), s SimpleAggregateFunction(groupArrayArray, Array(UInt64))) ENGINE = Memory;
INSERT INTO t_common_type_empty_array VALUES ([(1)], [1, 2]);
SELECT toTypeName(if(number = 0, n, [])), toTypeName(if(number = 0, s, [])), if(number = 0, s, []) FROM t_common_type_empty_array, numbers(2) ORDER BY number;
DROP TABLE t_common_type_empty_array;

SET flatten_nested = 1;
DROP TABLE IF EXISTS t_common_type_empty_array_nested;
CREATE TABLE t_common_type_empty_array_nested (id UInt8, n DEFAULT if(id = 0, [(1,)]::Nested(a UInt32), [])) ENGINE = Memory;
INSERT INTO t_common_type_empty_array_nested (id) VALUES (0), (1);
SELECT * FROM t_common_type_empty_array_nested ORDER BY id;
DROP TABLE t_common_type_empty_array_nested;

SET enable_quantized_codec = 1;
DROP TABLE IF EXISTS t_common_type_empty_array_quantized;
CREATE TABLE t_common_type_empty_array_quantized (v Array(Float32) CODEC(Quantized('rabitq', 8))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_common_type_empty_array_quantized VALUES ([1., 2., 3., 4., 5., 6., 7., 8.]);
SELECT blockSerializedSize(groupArray(if(number = 0, v, []))) FROM t_common_type_empty_array_quantized, numbers(2);
SELECT blockSerializedSize(groupArray(if(number = 0, [v], [[]]))) FROM t_common_type_empty_array_quantized, numbers(2);
DROP TABLE t_common_type_empty_array_quantized;
