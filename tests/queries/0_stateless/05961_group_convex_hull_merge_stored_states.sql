-- Merging many stored (serialized and deserialized) states must still prune the accumulated polygons
-- and produce the correct hull.

DROP TABLE IF EXISTS t_hull_states;
CREATE TABLE t_hull_states (s AggregateFunction(groupConvexHull, Point)) ENGINE = Memory;

-- 1000 separately stored states of the same point.
INSERT INTO t_hull_states SELECT groupConvexHullState(p) FROM (SELECT number AS n, (1., 1.)::Point AS p FROM numbers(1000)) GROUP BY n;
SELECT wkt(groupConvexHullMerge(s)) FROM t_hull_states;
SELECT wkt(groupConvexHullMerge(10)(s)) FROM t_hull_states;

-- States of the corners of a square, interleaved with interior points.
TRUNCATE TABLE t_hull_states;
INSERT INTO t_hull_states SELECT groupConvexHullState(p) FROM
(
    SELECT number AS n, multiIf(n = 100, (0., 0.), n = 200, (10., 0.), n = 300, (10., 10.), n = 400, (0., 10.), (1. + (n % 8), 1. + (n % 7)))::Point AS p
    FROM numbers(1000)
) GROUP BY n;
SELECT wkt(groupConvexHullMerge(s)) FROM t_hull_states;
SELECT wkt(groupConvexHullMerge(3)(s)) FROM t_hull_states;

-- Serializing the stored state does not modify it: reading it several times gives the same result.
SELECT wkt(groupConvexHullMerge(s)) FROM (SELECT s FROM t_hull_states UNION ALL SELECT s FROM t_hull_states);

DROP TABLE t_hull_states;
