-- Tags: no-old-analyzer
-- no-old-analyzer: the block nested loop join, which hosts the spatial index, is planned only by the new analyzer.

-- The index over many rows is built by several threads. Most of the points are in one place, some have no bounding box.
-- The result is compared with the same conditions on the coordinates.

SET enable_analyzer = 1;
SET query_plan_join_swap_table = 'false';
SET max_threads = 8;
SET max_rows_to_read = 0;

DROP TABLE IF EXISTS squares;
DROP TABLE IF EXISTS points;

CREATE TABLE squares (id UInt32, x Float64, y Float64, size Float64, g Ring) ENGINE = Memory;
CREATE TABLE points (id UInt32, p Point) ENGINE = Memory;

INSERT INTO squares
SELECT number, sipHash64(number, 'x') % 1000 AS x, sipHash64(number, 'y') % 1000 AS y, if(number = 0, 1000, 1 + number % 7) AS size,
    [(x, y), (x, y + size), (x + size, y + size), (x + size, y)]
FROM numbers(200);

-- The coordinates are never on the boundary of a square.
INSERT INTO points
SELECT number,
    multiIf(
        number % 1000 = 0, (nan, 1.),
        number % 10 = 0, (sipHash64(number, 'px') % 1000 + 0.5, sipHash64(number, 'py') % 1000 + 0.5),
        ((SELECT x FROM squares WHERE id = 1) + sipHash64(number, 'px') % 100 / 100 + 0.005, (SELECT y FROM squares WHERE id = 1) + 0.5))
FROM numbers(600000);

SELECT 'index', count(), sum(cityHash64(s.id, r.id)) FROM squares AS s JOIN points AS r ON pointInPolygon(r.p, s.g)
SETTINGS use_spatial_index_in_join = 1;
SELECT 'index, one thread', count(), sum(cityHash64(s.id, r.id)) FROM squares AS s JOIN points AS r ON pointInPolygon(r.p, s.g)
SETTINGS use_spatial_index_in_join = 1, max_threads = 1;
SELECT 'coordinates', count(), sum(cityHash64(s.id, r.id)) FROM squares AS s CROSS JOIN points AS r
WHERE r.p.1 > s.x AND r.p.1 < s.x + s.size AND r.p.2 > s.y AND r.p.2 < s.y + s.size;
SELECT 'FULL', count(), countIf(isNaN(r.p.1)) FROM squares AS s FULL JOIN points AS r ON pointInPolygon(r.p, s.g)
SETTINGS use_spatial_index_in_join = 1;

-- One large polygon has all pairs of the join, and the threads share the work on it.
WITH arrayMap(i -> (500 + 450 * cos(2 * pi() * i / 1000), 500 + 450 * sin(2 * pi() * i / 1000)), range(1000)) AS circle
SELECT 'one polygon', count(), sum(cityHash64(r.id)) FROM (SELECT 1 AS id, circle::Ring AS g) AS l JOIN points AS r ON pointInPolygon(r.p, l.g)
SETTINGS use_spatial_index_in_join = 1;
WITH arrayMap(i -> (500 + 450 * cos(2 * pi() * i / 1000), 500 + 450 * sin(2 * pi() * i / 1000)), range(1000)) AS circle
SELECT 'filter', count(), sum(cityHash64(id)) FROM points WHERE pointInPolygon(p, circle);
WITH arrayMap(i -> (500 + 450 * cos(2 * pi() * i / 1000), 500 + 450 * sin(2 * pi() * i / 1000)), range(1000)) AS circle
SELECT 'one polygon, FULL', count(), countIf(l.id = 1) FROM (SELECT 1 AS id, circle::Ring AS g) AS l FULL JOIN points AS r ON pointInPolygon(r.p, l.g)
SETTINGS use_spatial_index_in_join = 1;

DROP TABLE squares;
DROP TABLE points;
