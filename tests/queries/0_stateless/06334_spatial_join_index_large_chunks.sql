-- Large chunks of the left side are split between the threads, which share the columns and take different rows of them.

DROP TABLE IF EXISTS shapes;
DROP TABLE IF EXISTS points;
DROP TABLE IF EXISTS dense_points;

SET max_threads = 4, max_block_size = 65536, query_plan_join_swap_table = 'false';

-- About 10 MB of geometries. Every third circle is outside of the area of the points.
CREATE TABLE shapes (id UInt32, g Ring, g32 Array(Tuple(Float32, Float32))) ENGINE = Memory;
INSERT INTO shapes
SELECT
    number,
    arrayMap(i -> (number % 10 * 100 + if(number % 3 = 0, 5000, 0) + 60 * cos(2 * pi() * i / 10000), intDiv(number, 10) * 100 + 60 * sin(2 * pi() * i / 10000)), range(10000)) AS g,
    arrayMap(p -> (toFloat32(p.1), toFloat32(p.2)), g)
FROM numbers(60);
CREATE TABLE points (id UInt32, p Point) ENGINE = Memory;
INSERT INTO points SELECT number, (sipHash64(number, 'x') % 1000003 / 1000, sipHash64(number, 'y') % 1000003 / 1000) FROM numbers(40);
-- All of them are in the circles around (0, 0) below.
CREATE TABLE dense_points (id UInt32, p Point) ENGINE = Memory;
INSERT INTO dense_points SELECT number, (sipHash64(number, 'x') % 1000 / 100, sipHash64(number, 'y') % 1000 / 100) FROM numbers(20000);

SELECT 'INNER, index', count(), sum(cityHash64(l.id * 1000003 + r.id)) FROM shapes AS l INNER JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 1;
SELECT 'INNER, all pairs', count(), sum(cityHash64(l.id * 1000003 + r.id)) FROM shapes AS l INNER JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 0;
SELECT 'LEFT, index', count(), sum(cityHash64(l.id * 1000003 + r.id)) FROM shapes AS l LEFT JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 1;
SELECT 'LEFT, all pairs', count(), sum(cityHash64(l.id * 1000003 + r.id)) FROM shapes AS l LEFT JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 0;
SELECT 'FULL, index', count(), sum(cityHash64(l.id * 1000003 + r.id)) FROM shapes AS l FULL JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 1;
SELECT 'FULL, all pairs', count(), sum(cityHash64(l.id * 1000003 + r.id)) FROM shapes AS l FULL JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 0;
SELECT 'LEFT SEMI, index', count(), sum(cityHash64(l.id)) FROM shapes AS l LEFT SEMI JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 1;
SELECT 'LEFT SEMI, all pairs', count(), sum(cityHash64(l.id)) FROM shapes AS l LEFT SEMI JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 0;
SELECT 'LEFT ANTI, index', count(), sum(cityHash64(l.id)) FROM shapes AS l LEFT ANTI JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 1;
SELECT 'LEFT ANTI, all pairs', count(), sum(cityHash64(l.id)) FROM shapes AS l LEFT ANTI JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 0;
SELECT 'LEFT ANY, index', count(), sum(cityHash64(l.id)) FROM shapes AS l LEFT ANY JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 1;
SELECT 'LEFT ANY, all pairs', count(), sum(cityHash64(l.id)) FROM shapes AS l LEFT ANY JOIN points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 0;
SELECT 'Float32, index', count(), sum(cityHash64(l.id * 1000003 + r.id)) FROM shapes AS l LEFT JOIN points AS r ON pointInPolygon(r.p, l.g32) SETTINGS use_spatial_index_in_join = 1;
SELECT 'Float32, all pairs', count(), sum(cityHash64(l.id * 1000003 + r.id)) FROM shapes AS l LEFT JOIN points AS r ON pointInPolygon(r.p, l.g32) SETTINGS use_spatial_index_in_join = 0;

-- The join gives up on the index in the first batch of candidates of every piece.
SELECT 'dense, index', count(), sum(cityHash64(l.id * 1000003 + r.id)) FROM (SELECT number AS id, arrayMap(i -> (20 * cos(2 * pi() * i / 1500), 20 * sin(2 * pi() * i / 1500)), range(1500))::Ring AS g FROM numbers(300)) AS l LEFT JOIN dense_points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 1;
SELECT 'dense, all pairs', count(), sum(cityHash64(l.id * 1000003 + r.id)) FROM (SELECT number AS id, arrayMap(i -> (20 * cos(2 * pi() * i / 1500), 20 * sin(2 * pi() * i / 1500)), range(1500))::Ring AS g FROM numbers(300)) AS l LEFT JOIN dense_points AS r ON pointInPolygon(r.p, l.g) SETTINGS use_spatial_index_in_join = 0;

DROP TABLE shapes;
DROP TABLE points;
DROP TABLE dense_points;
