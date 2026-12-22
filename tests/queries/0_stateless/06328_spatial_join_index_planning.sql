-- Tags: no-old-analyzer
-- no-old-analyzer: the block nested loop join, which hosts the spatial index, is planned only by the new analyzer.

-- Which joins get a spatial index, and that the index does not change the result. For every join: the number of indexes in the
-- plan, the result without the index, and the result with it.

SET enable_analyzer = 1;
SET query_plan_join_swap_table = 'false';
SET query_plan_merge_filter_into_join_condition = 1;
SET allow_experimental_nullable_tuple_type = 1;

DROP TABLE IF EXISTS points;
DROP TABLE IF EXISTS shapes;

CREATE TABLE points (id UInt32, p Point, ip Tuple(Int32, Int32)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE shapes (id UInt32, ring Ring, poly Polygon, multi MultiPolygon) ENGINE = MergeTree ORDER BY id;

-- The coordinates are pseudo-random, so no point is on the boundary of a shape.
INSERT INTO points SELECT number, (sipHash64(number, 'x') % 1000003 / 10000, sipHash64(number, 'y') % 1000003 / 10000),
    (sipHash64(number, 'x') % 100, sipHash64(number, 'y') % 100) FROM numbers(3000);

INSERT INTO shapes SELECT number, r, [r, h], [[r, h], [arrayMap(c -> (c.1 + 50.0, c.2), r)]]
FROM
(
    SELECT
        number,
        sipHash64(number, 'cx') % 1000003 / 9000 AS cx,
        sipHash64(number, 'cy') % 1000003 / 9000 AS cy,
        1 + sipHash64(number, 's') % 1000003 / 300000 AS s,
        [(cx, cy), (cx, cy + s), (cx + s, cy + s), (cx + s, cy), (cx, cy)]::Ring AS r,
        [(cx + s / 4, cy + s / 4), (cx + s / 2, cy + s / 4), (cx + s / 2, cy + s / 2), (cx + s / 4, cy + s / 4)]::Ring AS h
    FROM numbers(300)
);

SELECT '-- a ring';
SELECT count() FROM (EXPLAIN actions = 1, pretty = 0 SELECT l.id, r.id FROM points AS l JOIN shapes AS r ON pointInPolygon(l.p, r.ring)) WHERE explain LIKE '%Spatial index:%';
SELECT count(), sum(cityHash64(l.id, r.id)) FROM points AS l JOIN shapes AS r ON pointInPolygon(l.p, r.ring) SETTINGS use_spatial_index_in_join = 0;
SELECT count(), sum(cityHash64(l.id, r.id)) FROM points AS l JOIN shapes AS r ON pointInPolygon(l.p, r.ring) SETTINGS use_spatial_index_in_join = 1;

SELECT '-- a polygon';
SELECT count() FROM (EXPLAIN actions = 1, pretty = 0 SELECT l.id, r.id FROM points AS l JOIN shapes AS r ON pointInPolygon(l.p, r.poly)) WHERE explain LIKE '%Spatial index:%';
SELECT count(), sum(cityHash64(l.id, r.id)) FROM points AS l JOIN shapes AS r ON pointInPolygon(l.p, r.poly) SETTINGS use_spatial_index_in_join = 0;
SELECT count(), sum(cityHash64(l.id, r.id)) FROM points AS l JOIN shapes AS r ON pointInPolygon(l.p, r.poly) SETTINGS use_spatial_index_in_join = 1;

SELECT '-- a multipolygon';
SELECT count() FROM (EXPLAIN actions = 1, pretty = 0 SELECT l.id, r.id FROM points AS l JOIN shapes AS r ON pointInPolygon(l.p, r.multi)) WHERE explain LIKE '%Spatial index:%';
SELECT count(), sum(cityHash64(l.id, r.id)) FROM points AS l JOIN shapes AS r ON pointInPolygon(l.p, r.multi) SETTINGS use_spatial_index_in_join = 0;
SELECT count(), sum(cityHash64(l.id, r.id)) FROM points AS l JOIN shapes AS r ON pointInPolygon(l.p, r.multi) SETTINGS use_spatial_index_in_join = 1;

SELECT '-- integer points';
SELECT count() FROM (EXPLAIN actions = 1, pretty = 0 SELECT l.id, r.id FROM (SELECT id, (ip.1 + 1, ip.2 + 1)::Tuple(Int64, Int64) AS p FROM points) AS l JOIN shapes AS r ON pointInPolygon(l.p, r.poly)) WHERE explain LIKE '%Spatial index:%';
SELECT count(), sum(cityHash64(l.id, r.id)) FROM (SELECT id, (ip.1 + 1, ip.2 + 1)::Tuple(Int64, Int64) AS p FROM points) AS l JOIN shapes AS r ON pointInPolygon(l.p, r.poly) SETTINGS use_spatial_index_in_join = 0;
SELECT count(), sum(cityHash64(l.id, r.id)) FROM (SELECT id, (ip.1 + 1, ip.2 + 1)::Tuple(Int64, Int64) AS p FROM points) AS l JOIN shapes AS r ON pointInPolygon(l.p, r.poly) SETTINGS use_spatial_index_in_join = 1;

SELECT '-- integer rings';
SELECT count() FROM (EXPLAIN actions = 1, pretty = 0 SELECT l.id, r.id FROM points AS l JOIN (SELECT id, arrayMap(c -> (toInt16(c.1), toInt16(c.2)), ring) AS ring FROM shapes) AS r ON pointInPolygon(l.p, r.ring)) WHERE explain LIKE '%Spatial index:%';
SELECT count(), sum(cityHash64(l.id, r.id)) FROM points AS l JOIN (SELECT id, arrayMap(c -> (toInt16(c.1), toInt16(c.2)), ring) AS ring FROM shapes) AS r ON pointInPolygon(l.p, r.ring) SETTINGS use_spatial_index_in_join = 0;
SELECT count(), sum(cityHash64(l.id, r.id)) FROM points AS l JOIN (SELECT id, arrayMap(c -> (toInt16(c.1), toInt16(c.2)), ring) AS ring FROM shapes) AS r ON pointInPolygon(l.p, r.ring) SETTINGS use_spatial_index_in_join = 1;

SELECT '-- intersecting polygons';
SELECT count() FROM (EXPLAIN actions = 1, pretty = 0 SELECT l.id, r.id FROM shapes AS l JOIN shapes AS r ON polygonsIntersectCartesian(l.poly, r.poly)) WHERE explain LIKE '%Spatial index:%';
SELECT count(), sum(cityHash64(l.id, r.id)) FROM shapes AS l JOIN shapes AS r ON polygonsIntersectCartesian(l.poly, r.poly) SETTINGS use_spatial_index_in_join = 0;
SELECT count(), sum(cityHash64(l.id, r.id)) FROM shapes AS l JOIN shapes AS r ON polygonsIntersectCartesian(l.poly, r.poly) SETTINGS use_spatial_index_in_join = 1;

SELECT '-- intersecting a multipolygon and a ring';
SELECT count() FROM (EXPLAIN actions = 1, pretty = 0 SELECT l.id, r.id FROM shapes AS l JOIN shapes AS r ON polygonsIntersectCartesian(l.multi, r.ring)) WHERE explain LIKE '%Spatial index:%';
SELECT count(), sum(cityHash64(l.id, r.id)) FROM shapes AS l JOIN shapes AS r ON polygonsIntersectCartesian(l.multi, r.ring) SETTINGS use_spatial_index_in_join = 0;
SELECT count(), sum(cityHash64(l.id, r.id)) FROM shapes AS l JOIN shapes AS r ON polygonsIntersectCartesian(l.multi, r.ring) SETTINGS use_spatial_index_in_join = 1;

SELECT '-- polygons within polygons';
SELECT count() FROM (EXPLAIN actions = 1, pretty = 0 SELECT l.id, r.id FROM (SELECT id, [arrayMap(c -> (ring[1].1 + (c.1 - ring[1].1) / 8, ring[1].2 + (c.2 - ring[1].2) / 8), ring)]::Polygon AS poly FROM shapes) AS l JOIN shapes AS r ON polygonsWithinCartesian(l.poly, r.ring)) WHERE explain LIKE '%Spatial index:%';
SELECT count(), sum(cityHash64(l.id, r.id)) FROM (SELECT id, [arrayMap(c -> (ring[1].1 + (c.1 - ring[1].1) / 8, ring[1].2 + (c.2 - ring[1].2) / 8), ring)]::Polygon AS poly FROM shapes) AS l JOIN shapes AS r ON polygonsWithinCartesian(l.poly, r.ring) SETTINGS use_spatial_index_in_join = 0;
SELECT count(), sum(cityHash64(l.id, r.id)) FROM (SELECT id, [arrayMap(c -> (ring[1].1 + (c.1 - ring[1].1) / 8, ring[1].2 + (c.2 - ring[1].2) / 8), ring)]::Polygon AS poly FROM shapes) AS l JOIN shapes AS r ON polygonsWithinCartesian(l.poly, r.ring) SETTINGS use_spatial_index_in_join = 1;

SELECT '-- more conditions';
SELECT count() FROM (EXPLAIN actions = 1, pretty = 0 SELECT l.id, r.id FROM shapes AS l JOIN shapes AS r ON l.id < r.id AND polygonsIntersectCartesian(l.poly, r.poly)) WHERE explain LIKE '%Spatial index:%';
SELECT count(), sum(cityHash64(l.id, r.id)) FROM shapes AS l JOIN shapes AS r ON l.id < r.id AND polygonsIntersectCartesian(l.poly, r.poly) SETTINGS use_spatial_index_in_join = 0;
SELECT count(), sum(cityHash64(l.id, r.id)) FROM shapes AS l JOIN shapes AS r ON l.id < r.id AND polygonsIntersectCartesian(l.poly, r.poly) SETTINGS use_spatial_index_in_join = 1;

SELECT '-- a predicate in WHERE';
SELECT count() FROM (EXPLAIN actions = 1, pretty = 0 SELECT l.id, r.id FROM points AS l CROSS JOIN shapes AS r WHERE pointInPolygon(l.p, r.poly)) WHERE explain LIKE '%Spatial index:%';
SELECT count(), sum(cityHash64(l.id, r.id)) FROM points AS l CROSS JOIN shapes AS r WHERE pointInPolygon(l.p, r.poly) SETTINGS use_spatial_index_in_join = 0;
SELECT count(), sum(cityHash64(l.id, r.id)) FROM points AS l CROSS JOIN shapes AS r WHERE pointInPolygon(l.p, r.poly) SETTINGS use_spatial_index_in_join = 1;

SELECT '-- a predicate in WHERE of a comma join';
SELECT count() FROM (EXPLAIN actions = 1, pretty = 0 SELECT l.id, r.id FROM points AS l, shapes AS r WHERE pointInPolygon(l.p, r.poly) AND l.id % 5 = 1) WHERE explain LIKE '%Spatial index:%';
SELECT count(), sum(cityHash64(l.id, r.id)) FROM points AS l, shapes AS r WHERE pointInPolygon(l.p, r.poly) AND l.id % 5 = 1 SETTINGS use_spatial_index_in_join = 0;
SELECT count(), sum(cityHash64(l.id, r.id)) FROM points AS l, shapes AS r WHERE pointInPolygon(l.p, r.poly) AND l.id % 5 = 1 SETTINGS use_spatial_index_in_join = 1;

SELECT '-- a predicate in WHERE after a condition on both sides';
SELECT count() FROM (EXPLAIN actions = 1, pretty = 0 SELECT l.id, r.id FROM shapes AS l, shapes AS r WHERE l.id < r.id AND polygonsIntersectCartesian(l.poly, r.poly)) WHERE explain LIKE '%Spatial index:%';
SELECT count(), sum(cityHash64(l.id, r.id)) FROM shapes AS l, shapes AS r WHERE l.id < r.id AND polygonsIntersectCartesian(l.poly, r.poly) SETTINGS use_spatial_index_in_join = 0;
SELECT count(), sum(cityHash64(l.id, r.id)) FROM shapes AS l, shapes AS r WHERE l.id < r.id AND polygonsIntersectCartesian(l.poly, r.poly) SETTINGS use_spatial_index_in_join = 1;

SELECT '-- WKB';
SELECT count() FROM (EXPLAIN actions = 1, pretty = 0 SELECT l.id, r.id FROM (SELECT id, wkb(p) AS w FROM points) AS l JOIN (SELECT id, wkb(poly) AS w FROM shapes) AS r ON pointInPolygon(readWKBPoint(l.w), readWKBPolygon(r.w))) WHERE explain LIKE '%Spatial index:%';
SELECT count(), sum(cityHash64(l.id, r.id)) FROM (SELECT id, wkb(p) AS w FROM points) AS l JOIN (SELECT id, wkb(poly) AS w FROM shapes) AS r ON pointInPolygon(readWKBPoint(l.w), readWKBPolygon(r.w)) SETTINGS use_spatial_index_in_join = 0;
SELECT count(), sum(cityHash64(l.id, r.id)) FROM (SELECT id, wkb(p) AS w FROM points) AS l JOIN (SELECT id, wkb(poly) AS w FROM shapes) AS r ON pointInPolygon(readWKBPoint(l.w), readWKBPolygon(r.w)) SETTINGS use_spatial_index_in_join = 1;

SELECT '-- WKB and an outer join';
SELECT count() FROM (EXPLAIN actions = 1, pretty = 0 SELECT l.id, r.id FROM (SELECT id, wkb(p) AS w FROM points) AS l LEFT JOIN (SELECT id, wkb(poly) AS w FROM shapes) AS r ON pointInPolygon(readWKBPoint(l.w), readWKBPolygon(r.w))) WHERE explain LIKE '%Spatial index:%';
SELECT count(), sum(cityHash64(l.id, r.id)) FROM (SELECT id, wkb(p) AS w FROM points) AS l LEFT JOIN (SELECT id, wkb(poly) AS w FROM shapes) AS r ON pointInPolygon(readWKBPoint(l.w), readWKBPolygon(r.w)) SETTINGS use_spatial_index_in_join = 0;
SELECT count(), sum(cityHash64(l.id, r.id)) FROM (SELECT id, wkb(p) AS w FROM points) AS l LEFT JOIN (SELECT id, wkb(poly) AS w FROM shapes) AS r ON pointInPolygon(readWKBPoint(l.w), readWKBPolygon(r.w)) SETTINGS use_spatial_index_in_join = 1;

SELECT '-- no index: WKB guarded by a condition';
SELECT count() FROM (EXPLAIN actions = 1, pretty = 0 SELECT l.id, r.id FROM (SELECT id, wkb(p) AS w FROM points) AS l JOIN (SELECT id, if(id % 2, wkb(poly), 'invalid') AS w FROM shapes) AS r ON r.id % 2 AND l.id > r.id AND pointInPolygon(readWKBPoint(l.w), readWKBPolygon(r.w))) WHERE explain LIKE '%Spatial index:%';
SELECT count(), sum(cityHash64(l.id, r.id)) FROM (SELECT id, wkb(p) AS w FROM points) AS l JOIN (SELECT id, if(id % 2, wkb(poly), 'invalid') AS w FROM shapes) AS r ON r.id % 2 AND l.id > r.id AND pointInPolygon(readWKBPoint(l.w), readWKBPolygon(r.w)) SETTINGS use_spatial_index_in_join = 0;
SELECT count(), sum(cityHash64(l.id, r.id)) FROM (SELECT id, wkb(p) AS w FROM points) AS l JOIN (SELECT id, if(id % 2, wkb(poly), 'invalid') AS w FROM shapes) AS r ON r.id % 2 AND l.id > r.id AND pointInPolygon(readWKBPoint(l.w), readWKBPolygon(r.w)) SETTINGS use_spatial_index_in_join = 1;

SELECT '-- no index: an equality makes a hash join';
SELECT count() FROM (EXPLAIN actions = 1, pretty = 0 SELECT l.id, r.id FROM points AS l JOIN shapes AS r ON l.id % 10 = r.id % 10 AND pointInPolygon(l.p, r.poly)) WHERE explain LIKE '%Spatial index:%';
SELECT count(), sum(cityHash64(l.id, r.id)) FROM points AS l JOIN shapes AS r ON l.id % 10 = r.id % 10 AND pointInPolygon(l.p, r.poly) SETTINGS use_spatial_index_in_join = 0;
SELECT count(), sum(cityHash64(l.id, r.id)) FROM points AS l JOIN shapes AS r ON l.id % 10 = r.id % 10 AND pointInPolygon(l.p, r.poly) SETTINGS use_spatial_index_in_join = 1;

SELECT '-- no index: a disjunction';
SELECT count() FROM (EXPLAIN actions = 1, pretty = 0 SELECT l.id, r.id FROM points AS l LEFT JOIN shapes AS r ON pointInPolygon(l.p, r.poly) OR l.id < r.id - 298) WHERE explain LIKE '%Spatial index:%';
SELECT count(), sum(cityHash64(l.id, r.id)) FROM points AS l LEFT JOIN shapes AS r ON pointInPolygon(l.p, r.poly) OR l.id < r.id - 298 SETTINGS use_spatial_index_in_join = 0;
SELECT count(), sum(cityHash64(l.id, r.id)) FROM points AS l LEFT JOIN shapes AS r ON pointInPolygon(l.p, r.poly) OR l.id < r.id - 298 SETTINGS use_spatial_index_in_join = 1;

SELECT '-- no index: Nullable points';
SELECT count() FROM (EXPLAIN actions = 1, pretty = 0 SELECT l.id, r.id FROM (SELECT id, p::Nullable(Tuple(Float64, Float64)) AS p FROM points) AS l JOIN shapes AS r ON pointInPolygon(l.p, r.poly)) WHERE explain LIKE '%Spatial index:%';
SELECT count(), sum(cityHash64(l.id, r.id)) FROM (SELECT id, p::Nullable(Tuple(Float64, Float64)) AS p FROM points) AS l JOIN shapes AS r ON pointInPolygon(l.p, r.poly) SETTINGS use_spatial_index_in_join = 0;
SELECT count(), sum(cityHash64(l.id, r.id)) FROM (SELECT id, p::Nullable(Tuple(Float64, Float64)) AS p FROM points) AS l JOIN shapes AS r ON pointInPolygon(l.p, r.poly) SETTINGS use_spatial_index_in_join = 1;

SELECT '-- no index: a computed argument that is not deterministic';
SELECT count() FROM (EXPLAIN actions = 1, pretty = 0 SELECT l.id, r.id FROM points AS l JOIN shapes AS r ON pointInPolygon((l.p.1 + 0 * rand(), l.p.2), r.poly)) WHERE explain LIKE '%Spatial index:%';
SELECT count(), sum(cityHash64(l.id, r.id)) FROM points AS l JOIN shapes AS r ON pointInPolygon((l.p.1 + 0 * rand(), l.p.2), r.poly) SETTINGS use_spatial_index_in_join = 0;
SELECT count(), sum(cityHash64(l.id, r.id)) FROM points AS l JOIN shapes AS r ON pointInPolygon((l.p.1 + 0 * rand(), l.p.2), r.poly) SETTINGS use_spatial_index_in_join = 1;

SELECT '-- no index: arrayJoin over both sides';
SELECT count() FROM (EXPLAIN actions = 1, pretty = 0 SELECT l.id, r.id FROM points AS l JOIN shapes AS r ON arrayJoin([l.id, r.id]) > 3 AND pointInPolygon(l.p, r.poly)) WHERE explain LIKE '%Spatial index:%';
SELECT count() FROM points AS l JOIN shapes AS r ON arrayJoin([l.id, r.id]) > 3 AND pointInPolygon(l.p, r.poly) SETTINGS use_spatial_index_in_join = 0;
SELECT count() FROM points AS l JOIN shapes AS r ON arrayJoin([l.id, r.id]) > 3 AND pointInPolygon(l.p, r.poly) SETTINGS use_spatial_index_in_join = 1;

SELECT '-- the limits on the right side apply to the same joins as without the index';
SELECT count() FROM points AS l JOIN shapes AS r ON pointInPolygon(l.p, r.poly) SETTINGS max_rows_in_join = 100, join_overflow_mode = 'throw';
SELECT count() FROM points AS l LEFT JOIN shapes AS r ON pointInPolygon(l.p, r.poly) SETTINGS max_rows_in_join = 100, join_overflow_mode = 'throw'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT '-- the settings';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM points AS l JOIN shapes AS r ON pointInPolygon(l.p, r.poly) SETTINGS use_spatial_index_in_join = 0) WHERE explain LIKE '%Spatial index:%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM points AS l JOIN shapes AS r ON pointInPolygon(l.p, r.poly) SETTINGS allow_block_nested_loop_join = 0) WHERE explain LIKE '%Spatial index:%';

SELECT '-- the join does not output a geometry that only the condition reads';
SELECT trimLeft(explain) FROM (EXPLAIN header = 1, actions = 1, pretty = 0, compact = 1 SELECT l.id, r.id FROM points AS l LEFT JOIN shapes AS r ON pointInPolygon(l.p, r.poly))
WHERE explain LIKE '%Spatial index:%';
SELECT count() FROM points AS l LEFT JOIN shapes AS r ON pointInPolygon(l.p, r.poly);

DROP TABLE points;
DROP TABLE shapes;
