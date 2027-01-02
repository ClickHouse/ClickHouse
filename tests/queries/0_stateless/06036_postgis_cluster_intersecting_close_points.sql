-- Two points intersect if they are equal. Their distance is not the test of it: for two different points
-- that are closer than about 1e-154 the square of the difference of the coordinates is zero in `Float64`,
-- and so is the distance. `clusterIntersecting` took such points for one cluster, and `intersectsCartesian`
-- did not.

SELECT clusterIntersecting(['POINT(0 0)', 'POINT(1e-170 0)']), intersectsCartesian('POINT(0 0)', 'POINT(1e-170 0)');
SELECT clusterIntersecting(['POINT(0 0)', 'POINT(1e-170 0)', 'POINT(0 0)', 'POINT(0 1e-170)', 'POINT(1e-170 0)']);
SELECT clusterIntersecting(['POINT(1e-300 0)', 'POINT(2e-300 0)', 'POINT(1e-300 0)']);
SELECT clusterIntersecting([(0., 0.)::Point, (1e-170, 0.)::Point, (0., 0.)::Point]);

-- Many points at ten places: the search takes a whole node of its tree when every point of it is the point
-- that is searched for.
SELECT arraySlice(clusterIntersecting(arrayMap(i -> (i % 10 * 1e-170, 0.)::Point, range(1000))) AS clusters, 1, 12),
    length(arrayDistinct(clusters)), arrayAll(i -> clusters[i + 1] = i % 10, range(1000));
SELECT length(arrayDistinct(clusterIntersecting(arrayMap(i -> (i % 10 * 1e-170, intDiv(i, 500) * 1e-170)::Point, range(1000)))));

-- The same places a hundred of orders of magnitude apart give the same clusters.
SELECT arraySlice(clusterIntersecting(arrayMap(i -> (i % 10 * 1., 0.)::Point, range(1000))) AS clusters, 1, 12),
    length(arrayDistinct(clusters)), arrayAll(i -> clusters[i + 1] = i % 10, range(1000));

-- A point and a line: the point on the line is in the cluster of the line, the point beside it is not.
SELECT clusterIntersecting(['LINESTRING(0 0,2e-170 0)', 'POINT(1e-170 0)', 'POINT(1e-170 1e-171)']);

-- The geometries of one place that are not points.
SELECT clusterIntersecting(['MULTIPOINT(0 0,0 0)', 'POINT(1e-170 0)', 'LINESTRING(1e-170 0,1e-170 0)', 'POINT(0 0)']);
