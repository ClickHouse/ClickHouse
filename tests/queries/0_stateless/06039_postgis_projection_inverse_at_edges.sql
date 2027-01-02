-- The inverse of a projection returns the point that the projection itself has made from it, also at the edges
-- of what the projection shows. The results are rounded: to 1e-6 of a degree (0.1 m) next to a limb or a pole,
-- where a coordinate of the plane tells less about the point, and to 1e-9 of a degree elsewhere.

-- Orthographic on the ellipsoid, next to the limb: the corrections of the iteration are the rounding errors divided
-- by a small determinant there, they did not get below the limit of the convergence, and the inverse threw
-- `outside the range of the projection` for a point of the projection.
WITH '+proj=ortho +lon_0=0 +lat_0=0 +datum=WGS84' AS d
SELECT arrayMap(p -> (round(p.1, 6), round(p.2, 6)), arrayMap(p -> geometryTransform(geometryTransform(p, 4326, d), d, 4326),
    [(89.9, 30.)::Point, (89.99, 30.), (89.9999, 30.), (-89.9, -50.0001), (90., 40.), (0., 90.), (0., -90.), (0., 0.)]));

-- A point 11 meters from a pole is not the pole. The plane tells its latitude to a part of a micrometer,
-- and its longitude to 0.0005 of a degree only, which is a part of a micrometer there as well.
WITH '+proj=ortho +lon_0=0 +lat_0=0 +datum=WGS84' AS d,
    geometryTransform(geometryTransform((10., 89.9999)::Point, 4326, d), d, 4326) AS p
SELECT round(p.2, 6), abs(p.1 - 10) < 0.01;

WITH '+proj=ortho +lon_0=10 +lat_0=40 +datum=WGS84' AS d
SELECT arrayMap(p -> (round(p.1, 6), round(p.2, 6)), arrayMap(p -> geometryTransform(geometryTransform(p, 4326, d), d, 4326),
    [(99.9, 1.)::Point, (99.99, 1.), (-79.9, 10.), (10., -49.9), (10., -49.99), (-170., 89.9), (10., 40.), (60., 80.)]));

WITH '+proj=ortho +lon_0=10 +lat_0=40 +alpha=30 +k_0=0.9996 +datum=WGS84' AS d
SELECT arrayMap(p -> (round(p.1, 6), round(p.2, 6)), arrayMap(p -> geometryTransform(geometryTransform(p, 4326, d), d, 4326),
    [(99.9, 1.)::Point, (-79.9, 10.), (10., -49.9), (-170., 89.9)]));

WITH '+proj=ortho +lon_0=0 +lat_0=90 +datum=WGS84' AS d
SELECT arrayMap(p -> (round(p.1, 6), round(p.2, 6)), arrayMap(p -> geometryTransform(geometryTransform(p, 4326, d), d, 4326),
    [(-179.9, 0.)::Point, (-150., 0.0001), (99.9, 0.), (30., 0.01), (30., 89.9999)]));

WITH '+proj=ortho +lon_0=0 +lat_0=-90 +datum=WGS84' AS d
SELECT arrayMap(p -> (round(p.1, 6), round(p.2, 6)), arrayMap(p -> geometryTransform(geometryTransform(p, 4326, d), d, 4326),
    [(-179.9, 0.)::Point, (-150., -0.0001), (99.9, 0.), (30., -89.9999)]));

-- The points behind the limb are still outside of the projection, and so are the ones outside of its ellipse.
SELECT geometryTransform((91., 0.)::Point, 4326, '+proj=ortho +lon_0=0 +lat_0=0 +datum=WGS84'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform((7000000., 0.)::Point, '+proj=ortho +lon_0=0 +lat_0=0 +datum=WGS84', 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform((0., 6400000.)::Point, '+proj=ortho +lon_0=0 +lat_0=0 +datum=WGS84', 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform((4600000., 4600000.)::Point, '+proj=ortho +lon_0=10 +lat_0=40 +datum=WGS84', 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform((6400000., 0.)::Point, '+proj=ortho +lon_0=0 +lat_0=90 +datum=WGS84', 4326); -- { serverError BAD_ARGUMENTS }

-- Mollweide: the meridians 180 degrees from the central one are the edge of the map.
WITH '+proj=longlat +R=6371000' AS g, '+proj=moll +lon_0=0 +R=6371000' AS d
SELECT arrayMap(p -> (round(p.1, 9), round(p.2, 9)), arrayMap(p -> geometryTransform(geometryTransform(p, g, d), d, g),
    [(180., 0.)::Point, (-180., 0.), (180., 45.), (-180., -60.), (179.9999, 0.)]));
SELECT geometryTransform((18100000., 0.)::Point, '+proj=moll +lon_0=0 +R=6371000', '+proj=longlat +R=6371000'); -- { serverError BAD_ARGUMENTS }

-- Lambert azimuthal equal-area and azimuthal equidistant on the sphere: the points 90 degrees to the east and
-- to the west of the center got the longitude of the center.
WITH '+proj=longlat +R=6371000' AS g, '+proj=laea +lon_0=10 +lat_0=52 +R=6371000' AS d
SELECT arrayMap(p -> (round(p.1, 9), round(p.2, 9)), arrayMap(p -> geometryTransform(geometryTransform(p, g, d), d, g),
    [(100., 40.)::Point, (100., -60.), (-80., 40.), (100., 49.99), (10., 52.), (10., 20.)]));
WITH '+proj=longlat +R=6371000' AS g, '+proj=laea +lon_0=0 +lat_0=0 +R=6371000' AS d
SELECT arrayMap(p -> (round(p.1, 9), round(p.2, 9)), arrayMap(p -> geometryTransform(geometryTransform(p, g, d), d, g),
    [(90., 0.)::Point, (-90., 0.), (90., 30.), (0., 0.)]));
WITH '+proj=longlat +R=6371000' AS g, '+proj=aeqd +lon_0=10 +lat_0=40 +R=6371000' AS d
SELECT arrayMap(p -> (round(p.1, 9), round(p.2, 9)), arrayMap(p -> geometryTransform(geometryTransform(p, g, d), d, g),
    [(100., 40.)::Point, (-80., 40.), (100., -30.), (10., 40.)]));

-- Azimuthal equidistant on the sphere near the point opposite to the center: 11 meters from it the distance
-- from the center was wrong by 183 meters.
WITH '+proj=longlat +R=6371000' AS g, '+proj=aeqd +lon_0=0 +lat_0=0 +R=6371000' AS d
SELECT arrayMap(p -> (round(p.1, 3), round(p.2, 3)), arrayMap(p -> geometryTransform(p, g, d),
    [(180., -0.0001)::Point, (179.9999, 0.), (179.9999, 0.0001), (0.0001, 0.0001), (0., 0.)]));
WITH '+proj=longlat +R=6371000' AS g, '+proj=aeqd +lon_0=0 +lat_0=0 +R=6371000' AS d
SELECT arrayMap(p -> (round(p.1, 7), round(p.2, 7)), arrayMap(p -> geometryTransform(geometryTransform(p, g, d), d, g),
    [(179.9999, 0.)::Point, (179.9999, 0.0001), (-179.99, 0.01), (0.0001, 0.0001)]));
SELECT geometryTransform((180., 0.)::Point, '+proj=longlat +R=6371000', '+proj=aeqd +lon_0=0 +lat_0=0 +R=6371000'); -- { serverError BAD_ARGUMENTS }

-- Cassini: the inverse is the exact inverse of the series of the forward projection where the iteration converges,
-- far from the central meridian as well, and the point is outside of the projection where it does not:
-- the inverse returned latitudes of thousands of degrees there.
WITH '+proj=cass +lat_0=10 +lon_0=0 +datum=WGS84' AS d
SELECT arrayMap(p -> (round(p.1, 9), round(p.2, 9)), arrayMap(p -> geometryTransform(geometryTransform(p, 4326, d), d, 4326),
    [(1., 11.)::Point, (-3., 30.), (30., -45.), (-90., 30.), (150., 49.9), (-180., 89.99)]));
SELECT geometryTransform(geometryTransform((-90., 49.9999)::Point, 4326, '+proj=cass +lat_0=10 +lon_0=0 +datum=WGS84'), '+proj=cass +lat_0=10 +lon_0=0 +datum=WGS84', 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(geometryTransform((89., 49.99)::Point, 4326, '+proj=cass +lat_0=10 +lon_0=0 +datum=WGS84'), '+proj=cass +lat_0=10 +lon_0=0 +datum=WGS84', 4326); -- { serverError BAD_ARGUMENTS }

-- Polyconic next to a pole: the corrections of its iteration are rounding errors too.
WITH '+proj=poly +lat_0=0 +lon_0=0 +datum=WGS84' AS d
SELECT arrayMap(p -> (round(p.1, 5), round(p.2, 6)), arrayMap(p -> geometryTransform(geometryTransform(p, 4326, d), d, 4326),
    [(0., 89.99)::Point, (-30., 89.99), (-30., -89.99), (10., 45.)]));
WITH '+proj=longlat +R=6371000' AS g, '+proj=poly +lat_0=0 +lon_0=0 +R=6371000' AS d
SELECT arrayMap(p -> (round(p.1, 2), round(p.2, 6)), arrayMap(p -> geometryTransform(geometryTransform(p, g, d), d, g),
    [(-30., 89.9999)::Point, (-30., -89.9999), (10., 45.)]));
