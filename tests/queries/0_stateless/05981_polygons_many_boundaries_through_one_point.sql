-- Many boundaries that leave one point: eight triangles with a common vertex, which overlap each other.
-- Boost.Geometry ordered the boundaries of such a point with `std::sort` and a comparison that is not
-- a strict weak ordering, and the check of the hardened libc++ terminated the server.

DROP TABLE IF EXISTS polygons_with_common_vertex;
CREATE TABLE polygons_with_common_vertex (a MultiPolygon, b MultiPolygon) ENGINE = Memory;
INSERT INTO polygons_with_common_vertex VALUES ([[[(180.,27.412406),(-173.,34.412406),(-170.,27.412406),(180.,27.412406)]],[[(180.,27.412406),(180.,37.412406),(-173.,34.412406),(180.,27.412406)]],[[(180.,27.412406),(173.,34.412406),(180.,37.412406),(180.,27.412406)]],[[(180.,27.412406),(170.,27.412406),(173.,34.412406),(180.,27.412406)]],[[(180.,27.412406),(173.,20.412406),(170.,27.412406),(180.,27.412406)]],[[(180.,27.412406),(180.,17.412406),(173.,20.412406),(180.,27.412406)]],[[(180.,27.412406),(-173.,20.412406),(180.,17.412406),(180.,27.412406)]],[[(180.,27.412406),(-170.,27.412406),(-173.,20.412406),(180.,27.412406)]]], [[[(180.,27.412406),(-173.,34.412406),(-170.,27.412406),(180.,27.412406)]],[[(180.,27.412406),(180.,37.412406),(-173.,34.412406),(180.,27.412406)]],[[(180.,27.412406),(173.,34.412406),(180.,37.412406),(180.,27.412406)]],[[(180.,27.412406),(170.,27.412406),(173.,34.412406),(180.,27.412406)]],[[(180.,27.412406),(173.,20.412406),(170.,27.412406),(180.,27.412406)]],[[(180.,27.412406),(180.,17.412406),(173.,20.412406),(180.,27.412406)]],[[(180.,27.412406),(-173.,20.412406),(180.,17.412406),(180.,27.412406)]],[[(180.,27.412406),(-170.,27.412406),(-173.,20.412406),(180.,27.412406)]]]);

SELECT polygonsUnionCartesian(a, b) FROM polygons_with_common_vertex;
SELECT polygonsIntersectionCartesian(a, b) FROM polygons_with_common_vertex;
SELECT polygonsSymDifferenceCartesian(a, b) FROM polygons_with_common_vertex;
SELECT polygonsIntersectCartesian(a, b), polygonsWithinCartesian(a, b), polygonsEqualsCartesian(a, b), polygonsDistanceCartesian(a, b) FROM polygons_with_common_vertex;

DROP TABLE polygons_with_common_vertex;
