-- A geographic system whose longitudes are not counted from Greenwich (`+pm`) is a step of its own in PROJ,
-- which brings the longitude to one turn: 180 degrees east of Paris are 177.66 degrees west of Greenwich.
-- The results are the ones of `ST_Transform` of PostGIS.

SELECT '-- from the meridian of Paris to Greenwich';
SELECT asText(geometryTransform('POINT(180 0)', '+proj=longlat +pm=paris +datum=WGS84', '+proj=longlat +datum=WGS84'), 12),
    asText(geometryTransform('POINT(179 10)', '+proj=longlat +pm=paris +datum=WGS84', '+proj=longlat +datum=WGS84'), 12),
    asText(geometryTransform('POINT(10 10)', '+proj=longlat +pm=paris +datum=WGS84', '+proj=longlat +datum=WGS84'), 12),
    asText(geometryTransform('POINT(500 10)', '+proj=longlat +pm=paris +datum=WGS84', '+proj=longlat +datum=WGS84'), 12);

SELECT '-- the result is a longitude and a latitude for the functions of the sphere';
WITH geometryTransform((180., 0.)::Point, '+proj=longlat +pm=paris +datum=WGS84', '+proj=longlat +datum=WGS84') AS p
SELECT asText(p, 12), geoHash(p), round(distanceSpherical(p, (-177., 0.)::Point));

SELECT '-- from Greenwich to the meridian of Paris, and to a meridian that is given by a number';
SELECT asText(geometryTransform('POINT(-179 10)', '+proj=longlat +datum=WGS84', '+proj=longlat +pm=paris +datum=WGS84'), 12),
    asText(geometryTransform('POINT(10 10)', '+proj=longlat +datum=WGS84', '+proj=longlat +pm=paris +datum=WGS84'), 12),
    asText(geometryTransform('POINT(19000000 0)', '+proj=merc +datum=WGS84', '+proj=longlat +pm=-20 +datum=WGS84'), 9);

SELECT '-- with a change of the datum, with a projection, with a central meridian, and there and back';
SELECT asText(geometryTransform('POINT(179 10)', '+proj=longlat +pm=paris +ellps=intl +towgs84=-87,-98,-121', '+proj=longlat +datum=WGS84'), 12),
    asText(geometryTransform('POINT(179 10)', '+proj=longlat +pm=paris +datum=WGS84', '+proj=merc +datum=WGS84'), 6),
    asText(geometryTransform('POINT(180 0)', '+proj=longlat +pm=paris +datum=WGS84', '+proj=longlat +datum=WGS84 +lon_0=10'), 12),
    asText(geometryTransform(geometryTransform('POINT(19000000 0)', '+proj=merc +datum=WGS84', '+proj=longlat +pm=paris +datum=WGS84'),
        '+proj=longlat +pm=paris +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);

SELECT '-- with `+over` the longitude is not brought to one turn';
SELECT asText(geometryTransform('POINT(180 0)', '+proj=longlat +pm=paris +datum=WGS84 +over', '+proj=longlat +datum=WGS84'), 12);

SELECT '-- the same meridian on both sides, and Greenwich on both sides: the coordinates stay as they are';
SELECT asText(geometryTransform('POINT(500 10)', '+proj=longlat +pm=paris +datum=WGS84', '+proj=longlat +pm=paris +datum=WGS84'), 12),
    asText(geometryTransform('POINT(500 10)', '+proj=longlat +datum=WGS84', '+proj=longlat +datum=WGS84'), 12),
    asText(geometryTransform('POINT(500 10)', '+proj=longlat +datum=WGS84', '+proj=longlat +ellps=WGS84 +towgs84=0,0,0'), 12);

SELECT '-- at the antimeridian, and more than one turn away';
SELECT asText(geometryTransform('POINT(-177.5 0)', '+proj=longlat +pm=paris +datum=WGS84', '+proj=longlat +datum=WGS84'), 12),
    asText(geometryTransform('POINT(177.662770833333343 0)', '+proj=longlat +pm=paris +datum=WGS84', '+proj=longlat +datum=WGS84'), 12),
    asText(geometryTransform('POINT(-182.337229166666657 0)', '+proj=longlat +pm=paris +datum=WGS84', '+proj=longlat +datum=WGS84'), 12),
    asText(geometryTransform('POINT(-180 0)', '+proj=longlat +datum=WGS84', '+proj=longlat +pm=paris +datum=WGS84'), 12),
    asText(geometryTransform('POINT(180 0)', '+proj=longlat +datum=WGS84', '+proj=longlat +pm=paris +datum=WGS84'), 12),
    asText(geometryTransform('POINT(-500 -10)', '+proj=longlat +datum=WGS84', '+proj=longlat +pm=paris +datum=WGS84'), 12);
