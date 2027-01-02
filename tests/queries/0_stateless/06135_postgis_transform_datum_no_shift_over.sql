-- Where no transformation of a datum applies at a point, its longitude keeps its turns,
-- which a target with `+over` preserves: the two results are the same.
SELECT
    asText(geometryTransform('POINT(500 0)', '+proj=longlat +datum=OSGB36 +over', '+proj=merc +datum=WGS84 +over')),
    asText(geometryTransform('POINT(500 0)', '+proj=longlat +datum=WGS84 +over', '+proj=merc +datum=WGS84 +over'));

SELECT asText(geometryTransform('POINT(500 0)', '+proj=longlat +datum=OSGB36 +over', '+proj=longlat +datum=WGS84 +axis=wnu +over'));
