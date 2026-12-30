-- The common supertype of distinct Geo types is `Geometry`, but the functions working with arrays need an array:
-- for arrays of distinct Geo types with the same layout, it is the array of the common supertype of their elements.

SELECT hasAll([(0., 0.)]::LineString, [(0., 0.)]::MultiPoint), hasAny([(0., 0.)]::LineString, [(1., 1.)]::MultiPoint);
SELECT startsWith([(0., 0.), (1., 1.)]::LineString, [(0., 0.)]::MultiPoint), endsWith([(0., 0.), (1., 1.)]::LineString, [(1., 1.)]::MultiPoint);
SELECT arrayConcat([(0., 0.)]::LineString, [(1., 1.)]::MultiPoint) AS x, toTypeName(x);
SELECT arrayConcat([(0., 0.)]::LineString, [(1., 1.)]::LineString) AS x, toTypeName(x);
SELECT arrayUnion([(0., 0.)]::LineString, [(1., 1.)]::MultiPoint) AS x, toTypeName(x);
SELECT arraySymmetricDifference([(0., 0.)]::LineString, [(1., 1.)]::MultiPoint) AS x, toTypeName(x);
SELECT arrayIntersect([(0., 0.)]::LineString, [(0., 0.)]::MultiPoint) AS x, toTypeName(x);

-- The elements of distinct Geo types keep their kinds.
SELECT hasAll([[(0., 0.), (1., 1.)]::LineString], [[(0., 0.), (1., 1.)]::Ring]), hasAll([[(0., 0.), (1., 1.)]::LineString], [[(0., 0.), (1., 1.)]::LineString]);
SELECT arrayMap(g -> wkt(g), arrayConcat([[(0., 0.), (1., 1.)]::LineString], [[(0., 0.), (1., 0.), (1., 1.), (0., 0.)]::Ring])) AS x, toTypeName(arrayConcat([[(0., 0.)]::LineString], [[(0., 0.)]::Ring]));

-- A non-constant `if` over arrays of distinct Geo types with the same layout converts both branches to the result type.
SELECT arrayMap(g -> wkt(g), if(number = 0, [[(0., 0.), (1., 1.)]::LineString], [[(0., 0.), (1., 0.), (1., 1.), (0., 0.)]::Ring])) AS x, toTypeName(x) FROM numbers(2);

-- Constant branches of `UNION ALL` with the same coordinates and distinct Geo types.
SELECT wkt(g), toTypeName(g) FROM (SELECT [(0., 0.), (1., 1.)]::LineString AS g UNION ALL SELECT [(0., 0.), (1., 1.)]::MultiPoint AS g) ORDER BY 1;

-- Non-constant arguments.
SELECT hasAll(materialize([(0., 0.)]::LineString), materialize([(0., 0.)]::MultiPoint)), arrayConcat(materialize([(0., 0.)]::LineString), materialize([(1., 1.)]::MultiPoint)), arrayUnion(materialize([(0., 0.)]::LineString), materialize([(0., 0.)]::MultiPoint));
