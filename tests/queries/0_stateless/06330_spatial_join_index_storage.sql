-- Tags: no-old-analyzer
-- no-old-analyzer: the block nested loop join, which hosts the spatial index, is planned only by the new analyzer.

-- The index works over blocks that are compressed or spilled to disk, and with more candidate pairs than fit in one batch.
-- The result without the index comes first.

SET enable_analyzer = 1;
SET query_plan_join_swap_table = 'false';
SET max_block_size = 5000;
SET min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;

DROP TABLE IF EXISTS cells;
DROP TABLE IF EXISTS points;

CREATE TABLE cells (id UInt32, g Ring, s String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE points (id UInt32, p Point) ENGINE = MergeTree ORDER BY id;

-- A grid of 300 x 300 cells, more than 65536 of them, and points in the centers of some.
INSERT INTO cells SELECT number, [(x, y), (x, y + 1), (x + 1, y + 1), (x + 1, y)], toString(number)
FROM (SELECT number, (number % 300)::Float64 AS x, intDiv(number, 300)::Float64 AS y FROM numbers(90000));
INSERT INTO points SELECT number, (number * 37 % 330 + 0.5, number * 53 % 310 + 0.5) FROM numbers(2000);

SELECT count(), sum(cityHash64(l.id, r.id, r.s)), countIf(r.s = '') FROM points AS l FULL JOIN cells AS r ON pointInPolygon(l.p, r.g)
SETTINGS use_spatial_index_in_join = 1, cross_join_min_rows_to_compress = 0, cross_join_min_bytes_to_compress = 0;
SELECT count(), sum(cityHash64(l.id, r.id, r.s)), countIf(r.s = '') FROM points AS l FULL JOIN cells AS r ON pointInPolygon(l.p, r.g)
SETTINGS use_spatial_index_in_join = 1, cross_join_min_rows_to_compress = 1;
SELECT count(), sum(cityHash64(l.id, r.id, r.s)), countIf(r.s = '') FROM points AS l FULL JOIN cells AS r ON pointInPolygon(l.p, r.g)
SETTINGS use_spatial_index_in_join = 1, max_bytes_before_external_join = 1, max_bytes_ratio_before_external_join = 0;

-- The same computed without a join.
SELECT count() FROM points WHERE p.1 < 300 AND p.2 < 300;

-- One polygon with all points, and one point with many polygons: 4 million pairs, which all match.
SELECT count(), sum(l.id), sum(r.id) FROM points AS l JOIN (SELECT number AS id, [(-1., -1.), (-1., 400.), (400., 400.), (400., -1.)]::Ring AS g FROM numbers(2000)) AS r ON pointInPolygon(l.p, r.g);
SELECT count(), sum(l.id), sum(r.id) FROM (SELECT number AS id, [(-1., -1.), (-1., 400.), (400., 400.), (400., -1.)]::Ring AS g FROM numbers(2000)) AS l JOIN points AS r ON pointInPolygon(r.p, l.g)
SETTINGS max_bytes_before_external_join = 1, max_bytes_ratio_before_external_join = 0;
SELECT count() FROM points AS l LEFT SEMI JOIN (SELECT number AS id, [(-1., -1.), (-1., 400.), (400., 400.), (400., -1.)]::Ring AS g FROM numbers(2000)) AS r ON pointInPolygon(l.p, r.g);

-- The same with an index that excludes less than a half of the pairs in some blocks of the left side.
SELECT l.id < 2000, count(), sum(l.id), sum(r.id)
FROM (SELECT number AS id, (if(number < 2000, 1., 1000.), 1.)::Point AS p FROM numbers(4000)) AS l
LEFT JOIN (SELECT number AS id, [(0., 0.), (0., 9.), (9., 9.), (9., 0.)]::Ring AS g FROM numbers(2000)) AS r ON pointInPolygon(l.p, r.g)
GROUP BY ALL ORDER BY ALL;

DROP TABLE cells;
DROP TABLE points;
