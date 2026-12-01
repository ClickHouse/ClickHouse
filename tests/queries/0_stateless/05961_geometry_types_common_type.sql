-- Ring, LineString and MultiPoint are all Array(Point); Polygon (Array(Ring)) and MultiLineString (Array(LineString)) share a layout too.
-- Different geometry types with the same layout have no common type, and Geometry when a Variant may be the common type.

SET use_variant_as_common_type = 1;

SELECT 'issue #135260';
SELECT 'ring_first', any(toTypeName(x)), arraySort(groupArray((id, geometryIntersectCartesian(x, CAST((1., 1.), 'Point')))))
FROM
(
    SELECT 1 AS id, CAST([(0., 0.), (0., 2.), (2., 2.), (2., 0.), (0., 0.)], 'Ring') AS x
    UNION ALL
    SELECT 2 AS id, CAST([(0., 0.), (0., 2.), (2., 2.), (2., 0.), (0., 0.)], 'LineString') AS x
);
SELECT 'line_first', any(toTypeName(x)), arraySort(groupArray((id, geometryIntersectCartesian(x, CAST((1., 1.), 'Point')))))
FROM
(
    SELECT 2 AS id, CAST([(0., 0.), (0., 2.), (2., 2.), (2., 0.), (0., 0.)], 'LineString') AS x
    UNION ALL
    SELECT 1 AS id, CAST([(0., 0.), (0., 2.), (2., 2.), (2., 0.), (0., 0.)], 'Ring') AS x
);
SELECT 'materialized', any(toTypeName(x)), arraySort(groupArray((id, geometryIntersectCartesian(x, CAST((1., 1.), 'Point')))))
FROM
(
    SELECT 2 AS id, materialize(CAST([(0., 0.), (0., 2.), (2., 2.), (2., 0.), (0., 0.)], 'LineString')) AS x
    UNION ALL
    SELECT 1 AS id, materialize(CAST([(0., 0.), (0., 2.), (2., 2.), (2., 0.), (0., 0.)], 'Ring')) AS x
);

SELECT 'if';
SELECT number, toTypeName(g), wkt(g) FROM (SELECT number, if(number = 0, [(0., 0.), (1., 1.)]::Ring, [(2., 2.), (3., 3.)]::LineString) AS g FROM numbers(2)) ORDER BY number;
SELECT number, toTypeName(g), wkt(g) FROM (SELECT number, if(number = 0, [(2., 2.), (3., 3.)]::LineString, [(0., 0.), (1., 1.)]::Ring) AS g FROM numbers(2)) ORDER BY number;

SELECT 'multiIf';
SELECT number, toTypeName(g), wkt(g)
FROM (SELECT number, multiIf(number = 0, [(0., 0.), (1., 1.)]::Ring, number = 1, [(2., 2.), (3., 3.)]::LineString, [(4., 4.), (5., 5.)]::MultiPoint) AS g FROM numbers(3))
ORDER BY number;
SELECT number, toTypeName(g), wkt(g)
FROM (SELECT number, multiIf(number = 0, [(4., 4.), (5., 5.)]::MultiPoint, number = 1, [(2., 2.), (3., 3.)]::LineString, [(0., 0.), (1., 1.)]::Ring) AS g FROM numbers(3))
ORDER BY number;

SELECT 'CASE';
SELECT number, toTypeName(g), wkt(g) FROM (SELECT number, CASE WHEN number = 0 THEN [(0., 0.), (1., 1.)]::Ring ELSE [(2., 2.), (3., 3.)]::LineString END AS g FROM numbers(2)) ORDER BY number;
SELECT number, toTypeName(g), wkt(g) FROM (SELECT number, CASE WHEN number = 0 THEN [(2., 2.), (3., 3.)]::LineString ELSE [(0., 0.), (1., 1.)]::Ring END AS g FROM numbers(2)) ORDER BY number;
SELECT number, toTypeName(g), wkt(g) FROM (SELECT number, CASE number WHEN 0 THEN [(0., 0.), (1., 1.)]::Ring ELSE [(2., 2.), (3., 3.)]::LineString END AS g FROM numbers(2)) ORDER BY number;
SELECT number, toTypeName(g), wkt(g) FROM (SELECT number, CASE number WHEN 0 THEN [(2., 2.), (3., 3.)]::LineString ELSE [(0., 0.), (1., 1.)]::Ring END AS g FROM numbers(2)) ORDER BY number;

SELECT 'array';
SELECT toTypeName(a), arrayMap(g -> wkt(g), a) FROM (SELECT [[(0., 0.), (1., 1.)]::Ring, [(2., 2.), (3., 3.)]::LineString] AS a);
SELECT toTypeName(a), arrayMap(g -> wkt(g), a) FROM (SELECT [[(2., 2.), (3., 3.)]::LineString, [(0., 0.), (1., 1.)]::Ring] AS a);

SELECT 'Polygon and MultiLineString';
SELECT id, toTypeName(g), wkt(g) FROM (SELECT 1 AS id, [[(0., 0.), (1., 0.), (1., 1.), (0., 0.)]]::Polygon AS g UNION ALL SELECT 2, [[(2., 2.), (3., 3.)]]::MultiLineString) ORDER BY id;
SELECT id, toTypeName(g), wkt(g) FROM (SELECT 2 AS id, [[(2., 2.), (3., 3.)]]::MultiLineString AS g UNION ALL SELECT 1, [[(0., 0.), (1., 0.), (1., 1.), (0., 0.)]]::Polygon) ORDER BY id;

SELECT 'same geometry type';
SELECT id, toTypeName(g), wkt(g) FROM (SELECT 1 AS id, [(0., 0.), (1., 1.)]::Ring AS g UNION ALL SELECT 2, [(2., 2.), (3., 3.)]::Ring) ORDER BY id;

SELECT 'nested';
SELECT toTypeName(a), variantType(a) FROM (SELECT [[(0., 0.), (1., 1.)]::Ring] AS a UNION ALL SELECT [[(2., 2.), (3., 3.)]::LineString]) ORDER BY 2;
SELECT toTypeName(a), variantType(a) FROM (SELECT [[(2., 2.), (3., 3.)]::LineString] AS a UNION ALL SELECT [[(0., 0.), (1., 1.)]::Ring]) ORDER BY 2;

SELECT 'nested in Tuple and Map';
SELECT toTypeName(t), variantType(t) FROM (SELECT tuple([(0., 0.)]::Ring) AS t UNION ALL SELECT tuple([(1., 1.)]::LineString)) ORDER BY 2;
SELECT toTypeName(t), variantType(t) FROM (SELECT tuple([(1., 1.)]::LineString) AS t UNION ALL SELECT tuple([(0., 0.)]::Ring)) ORDER BY 2;
SELECT toTypeName(m), variantType(m) FROM (SELECT map('k', [(0., 0.)]::Ring) AS m UNION ALL SELECT map('k', [(1., 1.)]::LineString)) ORDER BY 2;
SELECT toTypeName(m), variantType(m) FROM (SELECT map('k', [(1., 1.)]::LineString) AS m UNION ALL SELECT map('k', [(0., 0.)]::Ring)) ORDER BY 2;

SELECT 'no common type';
SELECT * FROM (SELECT [(0., 0.)]::Ring AS g UNION ALL SELECT [(1., 1.)]::LineString) SETTINGS use_variant_as_common_type = 0; -- { serverError NO_COMMON_TYPE }
SELECT arrayConcat([(0., 0.)]::Ring, [(1., 1.)]::LineString); -- { serverError NO_COMMON_TYPE }
SELECT [(0., 0.)]::Ring::Variant(LineString, Ring); -- { serverError ILLEGAL_COLUMN }

SELECT 'JOIN USING, recursive CTE and has';
SELECT * FROM (SELECT [(0., 0.)]::Ring AS g) AS l LEFT JOIN (SELECT [(0., 0.)]::LineString AS g) AS r USING (g); -- { serverError NO_COMMON_TYPE }
WITH RECURSIVE t AS (SELECT [(0., 0.)]::Ring AS g, 0 AS n UNION ALL SELECT [(1., 1.)]::LineString, n + 1 FROM t WHERE n < 1) SELECT n, wkt(g) FROM t; -- { serverError NO_COMMON_TYPE }
SELECT has([[(0., 0.)]::Ring], [(0., 0.)]::LineString); -- { serverError NO_COMMON_TYPE }

SELECT 'IN casts the right side to the left side type';
SELECT [(0., 0.)]::LineString IN ([(0., 0.)]::Ring, [(1., 1.)]::LineString), [(0., 0.)]::LineString IN ([(0., 0.)]::Ring, materialize([(1., 1.)]::LineString));
SELECT [(0., 0.)]::LineString IN ([(0., 0.)]::Ring, materialize([(1., 1.)]::Ring)), [(0., 0.)]::Ring NOT IN ([(0., 0.)]::LineString, materialize([(1., 1.)]::Ring));
SELECT [(0., 0.)]::LineString IN ([(0., 0.)]::Ring, materialize([(1., 1.)]::LineString)) SETTINGS use_variant_as_common_type = 0;

SELECT 'constants of a Variant or Dynamic in UNION';
SELECT id, variantType(x) FROM (SELECT 1 AS id, [(0., 0.)]::LineString::Geometry AS x UNION ALL SELECT 2, [(0., 0.)]::Ring::Geometry) ORDER BY id;
SELECT id, variantType(t.1) FROM (SELECT 1 AS id, tuple([(0., 0.)]::LineString::Geometry) AS t UNION ALL SELECT 2, tuple([(0., 0.)]::Ring::Geometry)) ORDER BY id;
SELECT id, dynamicType(x) FROM (SELECT 1 AS id, 1::UInt8::Dynamic AS x UNION ALL SELECT 2, 1::UInt16::Dynamic) ORDER BY id;
SELECT count() FROM (SELECT [(0., 0.)]::Ring::Geometry AS x UNION DISTINCT SELECT [(0., 0.)]::LineString::Geometry);
SELECT toTypeName(x), isConstant(x) FROM (SELECT [(0., 0.)]::Ring::Geometry AS x UNION ALL SELECT [(0., 0.)]::Ring::Geometry);
SELECT finalizeAggregation(CAST(x, 'AggregateFunction(sum, UInt64)')) AS v
FROM (SELECT arrayReduce('sumState', [1::UInt64])::Dynamic(max_types = 0) AS x UNION ALL SELECT arrayReduce('sumState', [2::UInt64])::Dynamic(max_types = 0))
ORDER BY v;

SELECT 'Variant alternatives';
SELECT toTypeName(x), variantType(x)
FROM (SELECT CAST([[(0., 0.), (1., 1.)]::Ring], 'Variant(Array(Ring), String)') AS x UNION ALL SELECT CAST([[(2., 2.), (3., 3.)]::LineString], 'Variant(Array(LineString), String)'))
ORDER BY 2;
SELECT toTypeName(x), variantType(x)
FROM (SELECT CAST([[(2., 2.), (3., 3.)]::LineString], 'Variant(Array(LineString), String)') AS x UNION ALL SELECT CAST([[(0., 0.), (1., 1.)]::Ring], 'Variant(Array(Ring), String)'))
ORDER BY 2;

SELECT 'JSON typed paths';
SELECT toTypeName(j), dynamicType(j.a) FROM (SELECT '{"a" : [[0, 0], [1, 1]]}'::JSON(a Ring) AS j UNION ALL SELECT '{"a" : [[2, 2], [3, 3]]}'::JSON(a LineString)) ORDER BY ALL;
SELECT toTypeName(j), dynamicType(j.a) FROM (SELECT '{"a" : [[2, 2], [3, 3]]}'::JSON(a LineString) AS j UNION ALL SELECT '{"a" : [[0, 0], [1, 1]]}'::JSON(a Ring)) ORDER BY ALL;
SELECT * FROM (SELECT '{"a" : [[0, 0], [1, 1]]}'::JSON(a Ring) AS j UNION ALL SELECT '{"a" : [[2, 2], [3, 3]]}'::JSON(a LineString)) SETTINGS use_variant_as_common_type = 0; -- { serverError NO_COMMON_TYPE }
SELECT toTypeName(j) FROM (SELECT '{"a" : [[0, 0]], "b" : 1}'::JSON(a Ring, b UInt8) AS j UNION ALL SELECT '{"a" : [[0, 0]], "b" : 1}'::JSON(a LineString, b UInt16)) ORDER BY ALL;
SELECT toTypeName(j) FROM (SELECT '{"a" : [[0, 0]], "b" : 1}'::JSON(a LineString, b UInt16) AS j UNION ALL SELECT '{"a" : [[0, 0]], "b" : 1}'::JSON(a Ring, b UInt8)) ORDER BY ALL;
SELECT DISTINCT toTypeName(j) FROM (SELECT '{"a" : [[0, 0]]}'::JSON(a Ring) AS j UNION ALL SELECT '{"b" : 1}'::JSON(b UInt8) UNION ALL SELECT '{"a" : [[1, 1]]}'::JSON(a LineString));
SELECT DISTINCT toTypeName(j) FROM (SELECT '{"a" : [[0, 0]]}'::JSON(a Ring) AS j UNION ALL SELECT '{"a" : [[1, 1]]}'::JSON(a LineString) UNION ALL SELECT '{"b" : 1}'::JSON(b UInt8));
SELECT DISTINCT toTypeName(j) FROM (SELECT '{"a" : [[0, 0]]}'::JSON(a Geometry) AS j UNION ALL SELECT '{"a" : [[0, 0]]}'::JSON(a Ring) UNION ALL SELECT '{"a" : [[1, 1]]}'::JSON(a LineString));
SELECT DISTINCT toTypeName(j) FROM (SELECT '{"a" : [[0, 0]]}'::JSON(a Ring) AS j UNION ALL SELECT '{"a" : [[1, 1]]}'::JSON(a LineString) UNION ALL SELECT '{"a" : [[0, 0]]}'::JSON(a Geometry));
SELECT toTypeName(j), dynamicType(j.a) FROM (SELECT '{"a" : [[0, 0]]}'::JSON(a Ring) AS j UNION ALL SELECT '{"a" : [[1, 1]]}'::JSON(a Geometry)) ORDER BY ALL;
SELECT toTypeName(j), dynamicType(j.a) FROM (SELECT '{"a" : [[1, 1]]}'::JSON(a Geometry) AS j UNION ALL SELECT '{"a" : [[0, 0]]}'::JSON(a Ring)) ORDER BY ALL;
SELECT DISTINCT toTypeName(j) FROM (SELECT '{"a" : [[0, 0]], "b" : 1}'::JSON(a Geometry, b UInt8) AS j UNION ALL SELECT '{"a" : [[0, 0]], "b" : 1}'::JSON(a Geometry, b UInt16));
SELECT DISTINCT toTypeName(j) FROM (SELECT '{"a" : [[0, 0]]}'::JSON(a Geometry) AS j UNION ALL SELECT '{"a" : [[0, 0]]}'::JSON(a Dynamic));
SELECT DISTINCT toTypeName(j) FROM (SELECT '{"a" : [[0, 0]]}'::JSON(a Dynamic) AS j UNION ALL SELECT '{"a" : [[0, 0]]}'::JSON(a Geometry)) SETTINGS use_variant_as_common_type = 0;
SELECT DISTINCT toTypeName(j) FROM (SELECT '{"a" : [[[0, 0]], [[1, 1]]]}'::JSON(a Tuple(Ring, Geometry)) AS j UNION ALL SELECT '{"a" : [[[0, 0]], 1]}'::JSON(a Tuple(Geometry, Dynamic)));
SELECT * FROM (SELECT '{"a" : [[[0, 0]], 1]}'::JSON(a Tuple(Geometry, Dynamic)) AS j UNION ALL SELECT '{"a" : [[[0, 0]], [[1, 1]]]}'::JSON(a Tuple(Ring, Geometry))) SETTINGS use_variant_as_common_type = 0; -- { serverError NO_COMMON_TYPE }

SELECT 'Aggregate states';
SELECT id, toTypeName(s), variantType(finalizeAggregation(s)) FROM (SELECT 1 AS id, groupArrayState(materialize([(0., 0.), (1., 1.)]::Ring)) AS s UNION ALL SELECT 2, groupArrayState(materialize([(0., 0.), (1., 1.)]::LineString))) ORDER BY id;
SELECT id, toTypeName(s), variantType(finalizeAggregation(s)) FROM (SELECT 1 AS id, groupArrayState(materialize([(0., 0.), (1., 1.)]::LineString)) AS s UNION ALL SELECT 2, groupArrayState(materialize([(0., 0.), (1., 1.)]::Ring))) ORDER BY id;
SELECT * FROM (SELECT groupArrayState(materialize([(0., 0.)]::Ring)) AS s UNION ALL SELECT groupArrayState(materialize([(0., 0.)]::LineString))) SETTINGS use_variant_as_common_type = 0; -- { serverError NO_COMMON_TYPE }

SELECT 'Geometry with its alternatives';
SELECT number, toTypeName(g), wkt(g) FROM (SELECT number, if(number < 2, if(number = 0, [(0., 0.), (1., 1.)]::Ring, [(2., 2.), (3., 3.)]::LineString), [(4., 4.), (5., 5.)]::Ring) AS g FROM numbers(3)) ORDER BY number;
SELECT number, toTypeName(g), wkt(g) FROM (SELECT number, if(number = 0, [(4., 4.), (5., 5.)]::Ring, if(number = 1, [(2., 2.), (3., 3.)]::LineString, [(0., 0.), (1., 1.)]::Ring)) AS g FROM numbers(3)) ORDER BY number;
SELECT toTypeName(if(number = 0, [(0., 0.)]::Ring::Geometry, [(1., 1.)]::LineString)) FROM numbers(1);
SELECT toTypeName(if(number = 0, [(1., 1.)]::LineString, [(0., 0.)]::Ring::Geometry)) FROM numbers(1);
SELECT toTypeName(if(number = 0, [(0., 0.)]::Ring::Geometry, [(1., 1.)]::LineString)) FROM numbers(1) SETTINGS use_variant_as_common_type = 0;
SELECT toTypeName(if(number = 0, [(1., 1.)]::LineString, [(0., 0.)]::Ring::Geometry)) FROM numbers(1) SETTINGS use_variant_as_common_type = 0;
SELECT has([[(0., 0.)]::Ring, [(1., 1.)]::LineString], [(1., 1.)]::LineString), has([[(0., 0.)]::Ring, [(1., 1.)]::LineString], [(9., 9.)]::Ring);
DROP TABLE IF EXISTS t_05961_nested;
CREATE TABLE t_05961_nested ENGINE = Memory AS SELECT if(number < 2, if(number = 0, [(0., 0.)]::Ring, [(1., 1.)]::LineString), [(2., 2.)]::Ring) AS g FROM numbers(3);
SELECT toTypeName(g), variantType(g) FROM t_05961_nested ORDER BY ALL;
DROP TABLE t_05961_nested;
WITH RECURSIVE t AS (SELECT [(0., 0.)]::Ring::Geometry AS g, 0 AS n UNION ALL SELECT [(1., 1.)]::LineString, n + 1 FROM t WHERE n < 1) SELECT n, variantType(g) FROM t ORDER BY n;

SELECT 'CAST into arrays of Geometry';
SELECT id, toTypeName(a), arrayMap(x -> variantType(x), a) FROM (SELECT 1 AS id, [[(0., 0.)]::Ring::Geometry] AS a UNION ALL SELECT 2, [[(1., 1.)]::LineString]) ORDER BY id;
SELECT id, toTypeName(a), arrayMap(x -> variantType(x), a) FROM (SELECT 1 AS id, materialize([[(0., 0.)]::Ring::Geometry]) AS a UNION ALL SELECT 2, materialize([[(1., 1.)]::LineString])) ORDER BY id;
SELECT number, toTypeName(a), arrayMap(x -> variantType(x), a) FROM (SELECT number, if(number = 0, materialize([[(0., 0.)]::Ring::Geometry]), materialize([[(1., 1.)]::LineString])) AS a FROM numbers(2)) ORDER BY number;
SELECT number, toTypeName(a), arrayMap(x -> variantType(x), a) FROM (SELECT number, if(number = 0, [[(0., 0.)]::Ring, [(1., 1.)]::LineString], [[(2., 2.)]::Ring]) AS a FROM numbers(2)) ORDER BY number;
SELECT toTypeName(a), arrayMap(x -> arrayMap(y -> variantType(y), x), a) FROM (SELECT [[[(0., 0.)]::Ring::Geometry], [[(1., 1.)]::LineString]] AS a);
SELECT arrayMap(x -> variantType(x), arrayConcat([[(0., 0.)]::Ring::Geometry], [[(1., 1.)]::LineString]));
SELECT arrayMap(x -> variantType(x), [[(1., 1.)]::LineString]::Array(Geometry)), arrayMap(x -> variantType(x), [[[(1., 1.)]]::Polygon]::Array(Geometry)), arrayMap(x -> variantType(x), [[[[(1., 1.)]]]::MultiPolygon]::Array(Geometry));
SELECT CAST([[['a']]], 'Array(Variant(Array(String), UInt64))'); -- { serverError TYPE_MISMATCH }
SELECT [[[(1., 1.)]::LineString]]::Array(Geometry); -- { serverError CANNOT_CONVERT_TYPE }
SELECT CAST(['[1, 2]'], 'Array(Variant(Array(UInt64), Array(String)))') AS a, toTypeName(a), arrayMap(x -> variantType(x), a);
SELECT CAST([[1]::Array(UInt64)], 'Array(Variant(Array(UInt64), String))') AS a, toTypeName(a), arrayMap(x -> variantType(x), a);
SELECT id, toTypeName(a), arrayMap(x -> variantType(x), a) FROM (SELECT 1 AS id, [[(0., 0.)]::Ring::Geometry] AS a UNION ALL SELECT 2, [[(1., 1.)]::LineString]) ORDER BY id SETTINGS use_variant_as_common_type = 0;

SELECT 'different layouts and NULL';
SELECT DISTINCT toTypeName(g) FROM (SELECT (0., 0.)::Point AS g UNION ALL SELECT [(0., 0.)]::Ring UNION ALL SELECT [(0., 0.)]::LineString);
SELECT number, toTypeName(g), variantType(g)
FROM (SELECT number, multiIf(number = 0, [(0., 0.)]::Ring, number = 1, [(1., 1.)]::LineString, NULL) AS g FROM numbers(3))
ORDER BY number;
