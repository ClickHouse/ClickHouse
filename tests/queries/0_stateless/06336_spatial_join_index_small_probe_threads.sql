-- Tags: no-old-analyzer
-- no-old-analyzer: the block nested loop join, which hosts the spatial index, is planned only by the new analyzer.

-- The probe side is a single small chunk, so the other streams are idle, and their threads evaluate its candidate pairs.
-- The result is compared with the join without the index.

SET enable_analyzer = 1;
SET query_plan_join_swap_table = 'false';
SET max_threads = 8;

DROP TABLE IF EXISTS squares;
DROP TABLE IF EXISTS points;

CREATE TABLE squares (id UInt32, g Ring) ENGINE = Memory;
CREATE TABLE points (id UInt32, p Point) ENGINE = Memory;

-- Some squares have hundreds of points, most have a few, and some have none.
INSERT INTO squares
WITH sipHash64(number, 'x') % 200 AS x, sipHash64(number, 'y') % 200 AS y, if(number % 50 = 0, 60, 1 + number % 7) AS size
SELECT number, [(x, y), (x, y + size), (x + size, y + size), (x + size, y)] FROM numbers(500);

-- The coordinates are never on the boundary of a square. The build side has several blocks.
INSERT INTO points SELECT number, (sipHash64(number, 'px') % 250 + 0.5, sipHash64(number, 'py') % 250 + 0.5) FROM numbers(1500);
INSERT INTO points SELECT number, (sipHash64(number, 'px') % 250 + 0.5, sipHash64(number, 'py') % 250 + 0.5) FROM numbers(1500, 1500);

SELECT 'INNER', count(), sum(cityHash64((l.id, r.id))) FROM squares AS l INNER JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 1;
SELECT 'INNER', count(), sum(cityHash64((l.id, r.id))) FROM squares AS l INNER JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 0;
SELECT 'LEFT', count(), sum(cityHash64((l.id, r.id))) FROM squares AS l LEFT JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 1;
SELECT 'LEFT', count(), sum(cityHash64((l.id, r.id))) FROM squares AS l LEFT JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 0;
SELECT 'RIGHT', count(), sum(cityHash64((l.id, r.id))) FROM squares AS l RIGHT JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 1;
SELECT 'RIGHT', count(), sum(cityHash64((l.id, r.id))) FROM squares AS l RIGHT JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 0;
SELECT 'FULL', count(), sum(cityHash64((l.id, r.id))) FROM squares AS l FULL JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 1;
SELECT 'FULL', count(), sum(cityHash64((l.id, r.id))) FROM squares AS l FULL JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 0;
SELECT 'LEFT ANY', count(), sum(cityHash64(l.id)) FROM squares AS l LEFT ANY JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 1;
SELECT 'LEFT ANY', count(), sum(cityHash64(l.id)) FROM squares AS l LEFT ANY JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 0;
SELECT 'RIGHT ANY', count(), sum(cityHash64(r.id)) FROM squares AS l RIGHT ANY JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 1;
SELECT 'RIGHT ANY', count(), sum(cityHash64(r.id)) FROM squares AS l RIGHT ANY JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 0;
SELECT 'LEFT SEMI', count(), sum(cityHash64(l.id)) FROM squares AS l LEFT SEMI JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 1;
SELECT 'LEFT SEMI', count(), sum(cityHash64(l.id)) FROM squares AS l LEFT SEMI JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 0;
SELECT 'RIGHT SEMI', count(), sum(cityHash64(r.id)) FROM squares AS l RIGHT SEMI JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 1;
SELECT 'RIGHT SEMI', count(), sum(cityHash64(r.id)) FROM squares AS l RIGHT SEMI JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 0;
SELECT 'LEFT ANTI', count(), sum(cityHash64(l.id)) FROM squares AS l LEFT ANTI JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 1;
SELECT 'LEFT ANTI', count(), sum(cityHash64(l.id)) FROM squares AS l LEFT ANTI JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 0;
SELECT 'RIGHT ANTI', count(), sum(cityHash64(r.id)) FROM squares AS l RIGHT ANTI JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 1;
SELECT 'RIGHT ANTI', count(), sum(cityHash64(r.id)) FROM squares AS l RIGHT ANTI JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 0;

DROP TABLE squares;
DROP TABLE points;
