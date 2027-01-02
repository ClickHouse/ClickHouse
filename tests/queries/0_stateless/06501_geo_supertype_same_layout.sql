-- Distinct Geo types with the same storage layout are unified into `Geometry` and keep their kinds.
WITH [[(0., 0.), (1., 1.)]::LineString, [(0., 0.), (1., 0.), (1., 1.), (0., 0.)]::Ring] AS a
SELECT toTypeName(a), arrayMap(g -> wkt(g), a);
WITH [[(0., 0.), (1., 1.)]::LineString, [(0., 0.), (1., 0.)]::MultiPoint] AS a
SELECT toTypeName(a), arrayMap(g -> wkt(g), a);
WITH [[[(0., 0.), (1., 0.), (1., 1.), (0., 0.)]]::Polygon, [[(0., 0.), (1., 1.)]]::MultiLineString] AS a
SELECT toTypeName(a), arrayMap(g -> wkt(g), a);
SELECT toTypeName(if(number = 0, [(0., 0.), (1., 1.)]::LineString, [(0., 0.), (1., 0.), (1., 1.), (0., 0.)]::Ring)) FROM numbers(1);

-- The same inside arrays.
WITH [[[(0., 0.), (1., 1.)]::LineString], [[(0., 0.), (1., 0.), (1., 1.), (0., 0.)]::Ring]] AS a
SELECT toTypeName(a), arrayMap(x -> arrayMap(g -> wkt(g), x), a);
WITH [[(1., 2.)::Point], [[[(0., 0.), (1., 0.), (1., 1.), (0., 0.)]]::Polygon]] AS a
SELECT toTypeName(a), arrayMap(x -> arrayMap(g -> wkt(g), x), a);

-- The same Geo type is kept.
SELECT toTypeName([[(0., 0.), (1., 1.)]::LineString, [(2., 2.)]::LineString]);

-- The same Geo type with different nullability keeps the name of the type.
SELECT toTypeName([NULL::Nullable(Point), (1., 2.)::Point]);
SELECT arrayMap(x -> CAST(x AS Geometry), [NULL::Nullable(Point), (1., 2.)::Point]);
SELECT toTypeName([NULL, (1., 2.)::Point]);

-- `Variant` of compound types with distinct Geo types inside is not suspicious.
DROP TABLE IF EXISTS geo_nested_variant;
CREATE TABLE geo_nested_variant
(
    a Variant(Array(Polygon), Array(MultiPolygon)),
    t Variant(Tuple(Polygon, UInt8), Tuple(MultiPolygon, UInt8)),
    m Variant(Map(String, Polygon), Map(String, MultiPolygon))
)
ENGINE = Memory;
INSERT INTO geo_nested_variant SELECT [[[(0., 0.)]]]::Array(Polygon), ([[(0., 0.)]], 1)::Tuple(Polygon, UInt8), map('a', [[(0., 0.)]])::Map(String, Polygon);
SELECT a, variantType(a), t, variantType(t), m, variantType(m) FROM geo_nested_variant;
DROP TABLE geo_nested_variant;

-- `CAST` of arrays into arrays of `Variant` or `Dynamic` with nested arrays.
SELECT CAST([[1]] AS Array(Dynamic)) AS x, toTypeName(x);
SELECT CAST([[1]] AS Array(Variant(Array(UInt8), String))) AS x, toTypeName(x);
SELECT CAST(['a'] AS Array(Array(String))); -- { serverError TYPE_MISMATCH }
