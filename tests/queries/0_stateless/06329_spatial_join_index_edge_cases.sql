-- Tags: no-old-analyzer
-- no-old-analyzer: the block nested loop join, which hosts the spatial index, is planned only by the new analyzer.

-- Geometries that bounding boxes handle in a special way. The result without the index comes first, then the same with it.

SET enable_analyzer = 1;
SET query_plan_join_swap_table = 'false';

SELECT '-- points with non-finite coordinates on the left';
SELECT l.id, r.id FROM (SELECT 1 AS id, (nan, nan)::Point AS p UNION ALL SELECT 2, (inf, 5) UNION ALL SELECT 3, (5, -inf) UNION ALL SELECT 4, (5.5, 5.5) UNION ALL SELECT 5, (1, nan) UNION ALL SELECT 6, (0.5, 0.5)) AS l LEFT JOIN (SELECT 1 AS id, [(0., 0.), (0., 10.), (10., 10.), (10., 0.), (0., 0.)]::Ring AS g) AS r ON pointInPolygon(l.p, r.g) ORDER BY ALL SETTINGS use_spatial_index_in_join = 0;
SELECT l.id, r.id FROM (SELECT 1 AS id, (nan, nan)::Point AS p UNION ALL SELECT 2, (inf, 5) UNION ALL SELECT 3, (5, -inf) UNION ALL SELECT 4, (5.5, 5.5) UNION ALL SELECT 5, (1, nan) UNION ALL SELECT 6, (0.5, 0.5)) AS l LEFT JOIN (SELECT 1 AS id, [(0., 0.), (0., 10.), (10., 10.), (10., 0.), (0., 0.)]::Ring AS g) AS r ON pointInPolygon(l.p, r.g) ORDER BY ALL SETTINGS use_spatial_index_in_join = 1;

SELECT '-- points with non-finite coordinates on the right';
SELECT l.id, r.id FROM (SELECT 1 AS id, [(0., 0.), (0., 10.), (10., 10.), (10., 0.), (0., 0.)]::Ring AS g) AS l LEFT JOIN (SELECT 1 AS id, (nan, nan)::Point AS p UNION ALL SELECT 2, (inf, 5) UNION ALL SELECT 3, (5, -inf) UNION ALL SELECT 4, (5.5, 5.5) UNION ALL SELECT 5, (1, nan) UNION ALL SELECT 6, (0.5, 0.5)) AS r ON pointInPolygon(r.p, l.g) ORDER BY ALL SETTINGS use_spatial_index_in_join = 0;
SELECT l.id, r.id FROM (SELECT 1 AS id, [(0., 0.), (0., 10.), (10., 10.), (10., 0.), (0., 0.)]::Ring AS g) AS l LEFT JOIN (SELECT 1 AS id, (nan, nan)::Point AS p UNION ALL SELECT 2, (inf, 5) UNION ALL SELECT 3, (5, -inf) UNION ALL SELECT 4, (5.5, 5.5) UNION ALL SELECT 5, (1, nan) UNION ALL SELECT 6, (0.5, 0.5)) AS r ON pointInPolygon(r.p, l.g) ORDER BY ALL SETTINGS use_spatial_index_in_join = 1;

SELECT '-- empty geometries';
SELECT l.id, r.id FROM (SELECT 1 AS id, []::Polygon AS g UNION ALL SELECT 2, [[]::Ring]::Polygon UNION ALL SELECT 3, [[(0., 0.), (0., 2.), (2., 2.), (2., 0.), (0., 0.)]]) AS l LEFT JOIN (SELECT 1 AS id, []::MultiPolygon AS g UNION ALL SELECT 2, [[]::Polygon]::MultiPolygon UNION ALL SELECT 3, [[[(1., 1.), (1., 3.), (3., 3.), (3., 1.), (1., 1.)]]]) AS r ON polygonsIntersectCartesian(l.g, r.g) ORDER BY ALL SETTINGS use_spatial_index_in_join = 0;
SELECT l.id, r.id FROM (SELECT 1 AS id, []::Polygon AS g UNION ALL SELECT 2, [[]::Ring]::Polygon UNION ALL SELECT 3, [[(0., 0.), (0., 2.), (2., 2.), (2., 0.), (0., 0.)]]) AS l LEFT JOIN (SELECT 1 AS id, []::MultiPolygon AS g UNION ALL SELECT 2, [[]::Polygon]::MultiPolygon UNION ALL SELECT 3, [[[(1., 1.), (1., 3.), (3., 3.), (3., 1.), (1., 1.)]]]) AS r ON polygonsIntersectCartesian(l.g, r.g) ORDER BY ALL SETTINGS use_spatial_index_in_join = 1;

SELECT '-- a hole outside of the outer ring';
SELECT l.id, r.id FROM (SELECT 1 AS id, [[(0., 0.), (0., 1.), (1., 1.), (1., 0.), (0., 0.)], [(10., 10.), (10., 11.), (11., 11.), (11., 10.), (10., 10.)]]::Polygon AS g) AS l LEFT JOIN (SELECT 1 AS id, [[(10., 10.), (10., 11.), (11., 11.), (11., 10.), (10., 10.)]]::Polygon AS g) AS r ON polygonsIntersectCartesian(l.g, r.g) ORDER BY ALL SETTINGS use_spatial_index_in_join = 0;
SELECT l.id, r.id FROM (SELECT 1 AS id, [[(0., 0.), (0., 1.), (1., 1.), (1., 0.), (0., 0.)], [(10., 10.), (10., 11.), (11., 11.), (11., 10.), (10., 10.)]]::Polygon AS g) AS l LEFT JOIN (SELECT 1 AS id, [[(10., 10.), (10., 11.), (11., 11.), (11., 10.), (10., 10.)]]::Polygon AS g) AS r ON polygonsIntersectCartesian(l.g, r.g) ORDER BY ALL SETTINGS use_spatial_index_in_join = 1;

SELECT '-- a gap that is smaller than the tolerance of the predicate';
SELECT l.id, r.id FROM (SELECT 1 AS id, [[(0., 0.), (0., 1.), (1., 1.), (1., 0.), (0., 0.)]]::Polygon AS g) AS l LEFT JOIN (SELECT 1 AS id, [[(1.0000000000000002, 0.), (1.0000000000000002, 1.), (2., 1.), (2., 0.), (1.0000000000000002, 0.)]]::Polygon AS g) AS r ON polygonsIntersectCartesian(l.g, r.g) ORDER BY ALL SETTINGS use_spatial_index_in_join = 0;
SELECT l.id, r.id FROM (SELECT 1 AS id, [[(0., 0.), (0., 1.), (1., 1.), (1., 0.), (0., 0.)]]::Polygon AS g) AS l LEFT JOIN (SELECT 1 AS id, [[(1.0000000000000002, 0.), (1.0000000000000002, 1.), (2., 1.), (2., 0.), (1.0000000000000002, 0.)]]::Polygon AS g) AS r ON polygonsIntersectCartesian(l.g, r.g) ORDER BY ALL SETTINGS use_spatial_index_in_join = 1;

SELECT '-- touching boxes';
SELECT l.id, r.id FROM (SELECT number AS id, [[(number, 0.), (number, 1.), (number + 1, 1.), (number + 1, 0.), (number, 0.)]]::Polygon AS g FROM numbers(4)) AS l LEFT JOIN (SELECT number AS id, [[(number, 1.), (number, 2.), (number + 1, 2.), (number + 1, 1.), (number, 1.)]]::Polygon AS g FROM numbers(4)) AS r ON polygonsIntersectCartesian(l.g, r.g) ORDER BY ALL SETTINGS use_spatial_index_in_join = 0;
SELECT l.id, r.id FROM (SELECT number AS id, [[(number, 0.), (number, 1.), (number + 1, 1.), (number + 1, 0.), (number, 0.)]]::Polygon AS g FROM numbers(4)) AS l LEFT JOIN (SELECT number AS id, [[(number, 1.), (number, 2.), (number + 1, 2.), (number + 1, 1.), (number, 1.)]]::Polygon AS g FROM numbers(4)) AS r ON polygonsIntersectCartesian(l.g, r.g) ORDER BY ALL SETTINGS use_spatial_index_in_join = 1;

SELECT '-- equal boxes';
SELECT l.id, r.id FROM (SELECT number AS id, (1., 1.)::Point AS p FROM numbers(2)) AS l LEFT JOIN (SELECT number AS id, [(0., 0.), (0., 3.), (3., 3.), (3., 0.), (0., 0.)]::Ring AS g FROM numbers(40)) AS r ON pointInPolygon(l.p, r.g) AND r.id % 13 = 1 ORDER BY ALL SETTINGS use_spatial_index_in_join = 0;
SELECT l.id, r.id FROM (SELECT number AS id, (1., 1.)::Point AS p FROM numbers(2)) AS l LEFT JOIN (SELECT number AS id, [(0., 0.), (0., 3.), (3., 3.), (3., 0.), (0., 0.)]::Ring AS g FROM numbers(40)) AS r ON pointInPolygon(l.p, r.g) AND r.id % 13 = 1 ORDER BY ALL SETTINGS use_spatial_index_in_join = 1;

SELECT '-- huge coordinates';
SELECT l.id, r.id FROM (SELECT 1 AS id, (1e9, 1e9)::Point AS p UNION ALL SELECT 2, (-1.7e9, 1.7e9)) AS l LEFT JOIN (SELECT 1 AS id, [(0., 0.), (0., 1.5e9), (1.5e9, 1.5e9), (1.5e9, 0.)]::Ring AS g) AS r ON pointInPolygon(l.p, r.g) ORDER BY ALL SETTINGS use_spatial_index_in_join = 0;
SELECT l.id, r.id FROM (SELECT 1 AS id, (1e9, 1e9)::Point AS p UNION ALL SELECT 2, (-1.7e9, 1.7e9)) AS l LEFT JOIN (SELECT 1 AS id, [(0., 0.), (0., 1.5e9), (1.5e9, 1.5e9), (1.5e9, 0.)]::Ring AS g) AS r ON pointInPolygon(l.p, r.g) ORDER BY ALL SETTINGS use_spatial_index_in_join = 1;

SELECT '-- an empty right side';
SELECT l.id, r.id FROM (SELECT number AS id, (1., 1.)::Point AS p FROM numbers(2)) AS l LEFT JOIN (SELECT number AS id, [(0., 0.), (0., 3.), (3., 3.), (3., 0.), (0., 0.)]::Ring AS g FROM numbers(0)) AS r ON pointInPolygon(l.p, r.g) ORDER BY ALL SETTINGS use_spatial_index_in_join = 0;
SELECT l.id, r.id FROM (SELECT number AS id, (1., 1.)::Point AS p FROM numbers(2)) AS l LEFT JOIN (SELECT number AS id, [(0., 0.), (0., 3.), (3., 3.), (3., 0.), (0., 0.)]::Ring AS g FROM numbers(0)) AS r ON pointInPolygon(l.p, r.g) ORDER BY ALL SETTINGS use_spatial_index_in_join = 1;

SELECT '-- a type that the predicate rejects is still rejected';
SELECT count() FROM (SELECT [(0., 0.), (0., 1.), (1., 1.), (1., 0.), (0., 0.)]::Ring AS g) AS l JOIN (SELECT [(5, 5), (5, 6), (6, 6)]::Array(Tuple(Int32, Int32)) AS g) AS r ON polygonsIntersectCartesian(l.g, r.g); -- { serverError BAD_ARGUMENTS, ILLEGAL_COLUMN, ILLEGAL_TYPE_OF_ARGUMENT }
SELECT count() FROM (SELECT [(0., 0.), (0., 1.), (1., 1.), (1., 0.), (0., 0.)]::Ring AS g) AS l JOIN (SELECT [(5., 5.), (6., 6.)]::LineString AS g) AS r ON polygonsIntersectCartesian(l.g, r.g); -- { serverError BAD_ARGUMENTS, ILLEGAL_COLUMN, ILLEGAL_TYPE_OF_ARGUMENT }
