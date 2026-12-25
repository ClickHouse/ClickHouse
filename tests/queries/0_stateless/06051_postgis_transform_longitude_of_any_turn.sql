-- A longitude and the same longitude with whole turns added are one place of the Earth. A change of the datum is
-- chosen by the area that the point is in, and the longitude is brought to one turn for that. A longitude that was
-- more than a turn below -180 degrees stayed a turn below its place, so no area had it and the datum was not changed:
-- -721 degrees were returned as they are, while -1 degree and 719 degrees were moved.

SELECT 'OSGB36 of Great Britain';
SELECT asText(geometryTransform('POINT(-1 52)', 4326, 4277), 12);
SELECT asText(geometryTransform('POINT(-721 52)', 4326, 4277), 12), asText(geometryTransform('POINT(719 52)', 4326, 4277), 12);
SELECT asText(geometryTransform('POINT(-361 52)', 4326, 4277), 12), asText(geometryTransform('POINT(359 52)', 4326, 4277), 12);
SELECT asText(geometryTransform('POINT(-1081 52)', 4326, 4277), 12), asText(geometryTransform('POINT(-360001 52)', 4326, 4277), 9);
SELECT asText(geometryTransform('POINT(-1 52)', 4277, 4326), 12), asText(geometryTransform('POINT(-721 52)', 4277, 4326), 12);

SELECT 'NAD27 of North America, both ways';
SELECT asText(geometryTransform('POINT(-100 40)', 4326, 4267), 12), asText(geometryTransform('POINT(-820 40)', 4326, 4267), 12),
    asText(geometryTransform('POINT(620 40)', 4326, 4267), 12);
SELECT asText(geometryTransform('POINT(-100 40)', 4267, 4326), 12), asText(geometryTransform('POINT(-820 40)', 4267, 4326), 12),
    asText(geometryTransform('POINT(620 40)', 4267, 4326), 12);

-- 179 degrees east are not in the area of the transformation of Great Britain: such a point is left as it is given,
-- in any turn.
SELECT 'outside of the area';
SELECT asText(geometryTransform('POINT(179 52)', 4326, 4277), 12), asText(geometryTransform('POINT(-541 52)', 4326, 4277), 12),
    asText(geometryTransform('POINT(-181 52)', 4326, 4277), 12);

-- The coordinates are multiples of 1/8, so the longitude with the turns is exact. What is left is the rounding of
-- the conversion of a large angle to radians: 1e-10 of a degree at 2000 turns.
SELECT 'every turn';
WITH arrayJoin([(-1.5, 52.25), (-3.25, 55.5), (0.5, 51.125)]) AS point, (point.1 + 360 * (number::Int64 - 2000), point.2)::Point AS turned,
    geometryTransform(point::Point, 4326, 4277) AS there, geometryTransform(turned, 4326, 4277) AS turned_there,
    geometryTransform(point::Point, 4277, 4326) AS back, geometryTransform(turned, 4277, 4326) AS turned_back
SELECT count(), countIf(NOT (abs(turned_there.1 - there.1) < 1e-8 AND abs(turned_there.2 - there.2) < 1e-8)),
    countIf(NOT (abs(turned_back.1 - back.1) < 1e-8 AND abs(turned_back.2 - back.2) < 1e-8)),
    countIf(abs(there.1 - point.1) < 1e-4), countIf(abs(back.1 - point.1) < 1e-4)
FROM numbers(4001);

WITH arrayJoin([(-100.5, 40.25), (-73.75, 40.75), (-122.5, 37.75)]) AS point, (point.1 + 360 * (number::Int64 - 2000), point.2)::Point AS turned,
    geometryTransform(point::Point, 4326, 4267) AS there, geometryTransform(turned, 4326, 4267) AS turned_there,
    geometryTransform(point::Point, 4267, 4326) AS back, geometryTransform(turned, 4267, 4326) AS turned_back
SELECT count(), countIf(NOT (abs(turned_there.1 - there.1) < 1e-8 AND abs(turned_there.2 - there.2) < 1e-8)),
    countIf(NOT (abs(turned_back.1 - back.1) < 1e-8 AND abs(turned_back.2 - back.2) < 1e-8)),
    countIf(abs(there.1 - point.1) < 1e-5), countIf(abs(back.1 - point.1) < 1e-5)
FROM numbers(4001);

-- With a projection after the change of the datum: a point near Sydney, given a turn lower, was 200 meters away
-- from itself on the Australian Map Grid.
SELECT 'to a projected system';
SELECT asText(geometryTransform('POINT(151.25 -33.75)', 4326, 4202), 12), asText(geometryTransform('POINT(-568.75 -33.75)', 4326, 4202), 12),
    asText(geometryTransform('POINT(511.25 -33.75)', 4326, 4202), 12), asText(geometryTransform('POINT(-208.75 -33.75)', 4326, 4202), 12);
SELECT asText(geometryTransform('POINT(151.25 -33.75)', 4326, 20256), 4), asText(geometryTransform('POINT(-568.75 -33.75)', 4326, 20256), 4),
    asText(geometryTransform('POINT(511.25 -33.75)', 4326, 20256), 4), asText(geometryTransform('POINT(-208.75 -33.75)', 4326, 20256), 4);
SELECT asText(geometryTransform('POINT(151.25 -33.75)', 4202, 3857), 4), asText(geometryTransform('POINT(-568.75 -33.75)', 4202, 3857), 4),
    asText(geometryTransform('POINT(511.25 -33.75)', 4202, 3857), 4);
SELECT asText(geometryTransform('POINT(-1.5 52.25)', 4326, 27700), 4), asText(geometryTransform('POINT(-361.5 52.25)', 4326, 27700), 4),
    asText(geometryTransform('POINT(358.5 52.25)', 4326, 27700), 4);

-- A longitude of very many turns is reduced exactly before the datum shift.
SELECT asText(geometryTransform('POINT(-1 52)', 4326, 4277), 12), asText(geometryTransform('POINT(360000000000719 52)', 4326, 4277), 12),
    asText(geometryTransform('POINT(-360000000000721 52)', 4326, 4277), 12);

-- The same with the axes of the source system or its prime meridian.
SELECT asText(geometryTransform('POINT(1 52)', '+proj=longlat +datum=WGS84 +axis=wnu', 4277), 12),
    asText(geometryTransform('POINT(-360000000000719 52)', '+proj=longlat +datum=WGS84 +axis=wnu', 4277), 12);
SELECT asText(geometryTransform('POINT(-1 52)', '+proj=longlat +datum=WGS84 +pm=paris', 4277), 12),
    asText(geometryTransform('POINT(360000000000719 52)', '+proj=longlat +datum=WGS84 +pm=paris', 4277), 12);
-- Where no transformation applies, the longitude stays in its turn.
SELECT asText(geometryTransform('POINT(-500 0)', '+proj=longlat +datum=WGS84 +axis=wnu', 4277), 12);
