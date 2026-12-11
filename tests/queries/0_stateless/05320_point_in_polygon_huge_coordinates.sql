-- Tags: no-parallel-replicas
-- Provenance: https://s3.amazonaws.com/clickhouse-test-reports/praktika.html?REF=master&sha=782be4dcec24970dad336d1af4f321c7ff53da40&name_0=MasterCI&name_1=AST%20fuzzer%20%28amd_release%2C%20oracle%29

-- A polygon with a coordinate beyond 1e150 in absolute value is rejected: a constant array polygon always, other
-- polygons when such a coordinate is on an edge evaluated for the point. Both point-in-polygon algorithms can return
-- wrong results for such polygons, and the exact primary key analysis then dropped rows the function matched.

DROP TABLE IF EXISTS pip_pk;
DROP TABLE IF EXISTS pip_nopk;
CREATE TABLE pip_pk (x Float64, y Float64) ENGINE = MergeTree ORDER BY (x, y)
    SETTINGS index_granularity = 8, index_granularity_bytes = 0;
CREATE TABLE pip_nopk (x Float64, y Float64) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS index_granularity = 8, index_granularity_bytes = 0;
INSERT INTO pip_pk SELECT (number % 100) * 0.1, (intDiv(number, 100) % 100) * 0.1 FROM numbers(10000);
INSERT INTO pip_nopk SELECT * FROM pip_pk;

-- The polygon from the fuzzer, with vertices at DBL_MAX and FLT_MAX.
SELECT count() FROM pip_pk WHERE pointInPolygon((x, y), [(0., 0.), (1.1920928955078125e-7, 1.7976931348623157e308), (0.9999, 3.4028234663852886e38), (1.0001, 0.)]); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM pip_nopk WHERE pointInPolygon((x, y), [(0., 0.), (1.1920928955078125e-7, 1.7976931348623157e308), (0.9999, 3.4028234663852886e38), (1.0001, 0.)]); -- { serverError BAD_ARGUMENTS }
SELECT pointInPolygon((0.9, 5.), [(0., 0.), (1.1920928955078125e-7, 1.7976931348623157e308), (0.9999, 3.4028234663852886e38), (1.0001, 0.)]); -- { serverError BAD_ARGUMENTS }

-- Also when the primary key excludes every granule.
SELECT count() FROM pip_pk WHERE pointInPolygon((x, y), [(0., -10.), (0.5, -1e160), (1., -10.)]); -- { serverError BAD_ARGUMENTS }

-- Every ring is checked: a hole, a degenerate polygon, and one polygon of a multipolygon.
SET validate_polygons = 0;
SELECT pointInPolygon((0.5, 0.5), [(0., 0.), (1., 0.), (1., 1.), (0., 1.)], [(0.2, 0.2), (0.3, 0.2), (0.3, 1e200)]); -- { serverError BAD_ARGUMENTS }
SELECT pointInPolygon((1., 0.), [(0., 0.), (1e200, 0.), (2e200, 0.)]); -- { serverError BAD_ARGUMENTS }
SET validate_polygons = 1;
SELECT pointInPolygon((0.5, 0.5), [[[(0., 0.), (1., 0.), (1., 1.), (0., 1.)]], [[(5., 5.), (6., 5.), (0.5, 1e200)]]]); -- { serverError BAD_ARGUMENTS }

-- Polygons other than a plain constant array are evaluated by ray casting and are rejected too.
SELECT pointInPolygon((9e199, 5e199), CAST(CAST([(0., 0.), (1e200, 0.), (0., 1e200)] AS Ring) AS Geometry)); -- { serverError BAD_ARGUMENTS }
SELECT pointInPolygon((9e199, 5e199), CAST([(0., 0.), (1e200, 0.), (0., 1e200)] AS Variant(Array(Tuple(Float64, Float64)), UInt8))); -- { serverError BAD_ARGUMENTS }
SELECT pointInPolygon((9e199, 5e199), CAST([(0., 0.), (1e200, 0.), (0., 1e200)] AS Dynamic)); -- { serverError BAD_ARGUMENTS }
SELECT pointInPolygon((9e199, 5e199), materialize([(0., 0.), (1e200, 0.), (0., 1e200)])); -- { serverError BAD_ARGUMENTS }
-- Each coordinate of an edge that crosses the point's ray is checked.
SELECT pointInPolygon((0., 1.), materialize([(-1e200, 0.), (1., 0.), (0., 2.)])); -- { serverError BAD_ARGUMENTS }
SELECT pointInPolygon((0., 1.), materialize([(0., 2.), (1., 0.), (-1e200, 0.)])); -- { serverError BAD_ARGUMENTS }
SELECT pointInPolygon((0.5, 5.), materialize([(0., 0.), (1., 0.), (1., 1e200), (0., 10.)])); -- { serverError BAD_ARGUMENTS }
SELECT pointInPolygon((0.5, 5.), materialize([(0., 10.), (1., 1e200), (1., 0.), (0., 0.)])); -- { serverError BAD_ARGUMENTS }
SELECT pointInPolygon((0.9, 0.5), CAST(CAST([(0., 0.), (1., 0.), (0., 1.)] AS Ring) AS Geometry)), pointInPolygon((0.9, 0.5), materialize([(0., 0.), (1., 0.), (0., 1.)]));

-- Up to 1e150 the polygon is evaluated, and primary key analysis prunes and agrees with the function.
SELECT count() FROM pip_pk WHERE pointInPolygon((x, y), [(0., 0.), (1.1920928955078125e-7, 1e150), (0.9999, 1e150), (1.0001, 0.)]) SETTINGS max_rows_to_read = 2000, use_lightweight_primary_key_index_analysis = 0, use_query_condition_cache = 0;
SELECT count() FROM pip_pk WHERE pointInPolygon((x, y), [(0., 0.), (1.1920928955078125e-7, 1e150), (0.9999, 1e150), (1.0001, 0.)]) SETTINGS max_rows_to_read = 2000, use_lightweight_primary_key_index_analysis = 1, use_query_condition_cache = 0;
SELECT count() FROM pip_nopk WHERE pointInPolygon((x, y), [(0., 0.), (1.1920928955078125e-7, 1e150), (0.9999, 1e150), (1.0001, 0.)]);
SELECT pointInPolygon((1e-9, 1e149), [(0., 0.), (1.1920928955078125e-7, 1e150), (0.9999, 1e150), (1.0001, 0.)]),
       pointInPolygon((0.9, 5.), [(0., 0.), (1.1920928955078125e-7, 1e150), (0.9999, 1e150), (1.0001, 0.)]);
SELECT pointInPolygon((9e149, 5e149), materialize([(0., 0.), (1e150, 0.), (0., 1e150)])), pointInPolygon((4e149, 5e149), materialize([(0., 0.), (1e150, 0.), (0., 1e150)]));
-- A polygon huge in both axes, in the holes-as-arguments form.
SELECT pointInPolygon((-0.9623 * 1e150, -0.9571 * 1e150), [(-1e150, -9e149), (8e149, -1e150), (3e149, 9.5e149)], [(-1e149, -2e149), (1e149, -2.5e149), (5e148, -5e148)]),
       pointInPolygon((0.3 * 1e150, 0.5 * 1e150), [(-1e150, -9e149), (8e149, -1e150), (3e149, 9.5e149)], [(-1e149, -2e149), (1e149, -2.5e149), (5e148, -5e148)]);

-- A vertex far away but within the limit: points next to its long edge are classified exactly, so primary key analysis agrees.
SELECT count() FROM pip_pk WHERE pointInPolygon((x, y), [(0.9999, 3.4028234663852886e38), (0., 0.), (1.0001, 0.), (10000000000., 1000.0001)]) SETTINGS force_primary_key = 1, use_lightweight_primary_key_index_analysis = 0, use_query_condition_cache = 0;
SELECT count() FROM pip_pk WHERE pointInPolygon((x, y), [(0.9999, 3.4028234663852886e38), (0., 0.), (1.0001, 0.), (10000000000., 1000.0001)]) SETTINGS force_primary_key = 1, use_lightweight_primary_key_index_analysis = 1, use_query_condition_cache = 0;
SELECT count() FROM pip_nopk WHERE pointInPolygon((x, y), [(0.9999, 3.4028234663852886e38), (0., 0.), (1.0001, 0.), (10000000000., 1000.0001)]);
-- Points at x = 0 are outside, points at 1.5 times the edge's distance from x = 0 are inside: constant and non-constant polygons,
-- both vertex orders, and complex grid cells (a coordinate below 2^-300).
SELECT
    countIf(pointInPolygon((0., y), [(0.5, 1e20), (0., 0.), (0.9, 0.)])),
    countIf(pointInPolygon((0., -y), [(-0.5, -1e20), (0., 0.), (-0.9, 0.)])),
    countIf(pointInPolygon((0., y), materialize([(0., 0.), (0.5, 1e20), (0.9, 0.)]))),
    countIf(pointInPolygon((0., -y), materialize([(0., 0.), (0.5, -1e20), (0.9, 0.)]))),
    countIf(pointInPolygon((0., -y), [(0.5, -1e20), (0., 0.), (0.9, -1e-305)])),
    countIf(pointInPolygon((0.75e-20 * y, y), [(0.5, 1e20), (0., 0.), (0.9, 0.)])),
    countIf(pointInPolygon((0.75e-20 * y, y), materialize([(0., 0.), (0.5, 1e20), (0.9, 0.)])))
FROM (SELECT (number + 1) * 0.1 AS y FROM numbers(99));
-- Both endpoints of the edge are far from the points: (0.45, y) is inside for y > 0 and outside for y < 0.
SELECT
    countIf(pointInPolygon((0.45, y), [(0.4, -1e20), (0.5, 1e20), (-1., 0.)])),
    countIf(pointInPolygon((0.45, -y), [(0.4, -1e20), (0.5, 1e20), (-1., 0.)])),
    countIf(pointInPolygon((0.45, y), materialize([(0.4, -1e20), (0.5, 1e20), (-1., 0.)]))),
    countIf(pointInPolygon((0.45, -y), materialize([(0.4, -1e20), (0.5, 1e20), (-1., 0.)])))
FROM (SELECT (number + 1) * 0.1 AS y FROM numbers(99));
-- Non-constant polygons with coordinates so small that products of their differences underflow: both points are inside.
SELECT
    pointInPolygon((1e-200, 0.3e-200), materialize([(0., 0.), (3e-200, 0.), (3e-200, 1e-200), (0., 1e-200)])),
    pointInPolygon((2e-201, 3e-201), materialize([(0., 0.), (0., 1e-200), (1e-200, 0.)]));
SELECT pointInPolygon((nan, 0.5), materialize([(0., 0.), (1., 0.), (0., 1.)])), pointInPolygon((-inf, 0.5), materialize([(0., 0.), (1., 0.), (0., 1.)]));
-- A vertex at 1e150 and coordinates near 1e-170: the point is outside in both vertex orders.
SELECT
    pointInPolygon((1e-170, 2e-170), materialize([(1e150, 1e150), (0., 1e-170), (0., 0.)])),
    pointInPolygon((1e-170, 2e-170), materialize([(0., 0.), (0., 1e-170), (1e150, 1e150)]));
-- Complex grid cells clip the polygon with rounded cuts, but points next to an edge are classified as for non-constant polygons.
SELECT
    pointInPolygon((0.005000000000000001, 1e98), [(0., 0.), (0.5, 1e100), (0.9, 0.)]),
    pointInPolygon((0.005000000000000001, 1e98), materialize([(0., 0.), (0.5, 1e100), (0.9, 0.)]));
SELECT countIf(pointInPolygon((x, y), [(0., 0.), (0.5, 1e100), (0.9, 0.)]) != pointInPolygon((x, y), materialize([(0., 0.), (0.5, 1e100), (0.9, 0.)])))
FROM (SELECT number * 1e96 AS y, 0.5e-100 * y * (1 + (toFloat64(number % 7) - 3) * 1e-16) AS x FROM numbers(1, 999));
-- An edge with a slope of a few ulps, cut by the sides of the cells.
SELECT countIf(pointInPolygon((x, y), [(1e-100, 0.), (4., 0.), (4., 3.), (3.9, 3.), (3.9, 1.000000000000002), (0.1, 1.), (0.1, 3.), (0., 3.)])
    != pointInPolygon((x, y), materialize([(1e-100, 0.), (4., 0.), (4., 3.), (3.9, 3.), (3.9, 1.000000000000002), (0.1, 1.), (0.1, 3.), (0., 3.)])))
FROM (SELECT 0.1 + (number % 97) * 0.04 AS x, 1. + intDiv(number, 97) * 2.220446049250313e-16 AS y FROM numbers(970));
-- The last point of the outer ring is only near the first one, so the ring is closed by an edge between them.
WITH [[(0.125, 0.125), (0.875, 0.125), (0.875, 0.875), (0.125, 0.875), (0., 0.5), (0.12499999999999997, 0.12500000000000003)],
    [(0.15, 0.15), (0.18, 0.15), (0.18, 0.18), (0.15, 0.18)]] AS polygon
SELECT pointInPolygon((0.12499999999999997, 0.125), polygon), pointInPolygon((0.12499999999999997, 0.125), materialize(polygon));
-- Thin rings whose rounded area has the wrong sign: the last point only near the first, written closed, and a hole.
SELECT
    pointInPolygon((1., 0.01000000005), [(1e10, 1e8), (0., 0.), (0., 1e-10), (1e10, 100000000.00000001)]),
    pointInPolygon((1., 0.01000000005), materialize([(1e10, 1e8), (0., 0.), (0., 1e-10), (1e10, 100000000.00000001)]));
WITH [(1e8, 1470390.7939067348), (0., 0.), (0., 1.4703907939067347e-13), (100000000.00000001, 1470390.793906735), (1e8, 1470390.7939067348)] AS polygon
SELECT countIf(pointInPolygon((x, y), polygon) != pointInPolygon((x, y), materialize(polygon)))
FROM (SELECT exp10(intDiv(number, 5)) AS x, x * 0.014703907939067348 + (number % 5 - 1) * 0.5e-13 AS y FROM numbers(40));
WITH [[(-1., 3534872.537537884), (1000001., 3534872.537537884), (1000001., -1.), (-1., -1.)],
    [(1e6, 3534871.537537884), (0., 0.), (0., 3.5348715375378842e-12), (1000000.0000000001, 3534871.5375378844)]] AS polygon
SELECT countIf(pointInPolygon(point, polygon) != pointInPolygon(point, materialize(polygon)))
FROM (SELECT arrayJoin([(300000., 1060461.4612613649), (300000., 1060461.461261365), (300000., 1060461.4612613653),
    (300000., 1060461.4612613656), (700000., 2474410.076276519)]) AS point);

DROP TABLE pip_pk;
DROP TABLE pip_nopk;
