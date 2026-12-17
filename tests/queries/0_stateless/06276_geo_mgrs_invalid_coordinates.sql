-- Covers the coordinate validation of geoToMGRS (src/Functions/geoToMGRS.cpp): the checks that reject a
-- non-finite argument, a latitude outside the MGRS domain and a longitude outside the WGS84 range. The
-- existing tests of the function only pass coordinates that are inside both ranges, so none of the three
-- rejections is exercised.
-- Spec: the FunctionDocumentation block of geoToMGRS in that file -- longitude "Range: [-180, 180]",
-- latitude "Range: [-80, 84]" and "MGRS is only defined for latitudes in the range [-80, 84]". Both
-- endpoints are documented as part of the range, so they must encode rather than be rejected; the
-- non-finite check reports ILLEGAL_TYPE_OF_ARGUMENT like the sibling functions geoToUTM and utmToGeo.

SELECT '-- a non-finite longitude or latitude is rejected';
SELECT geoToMGRS(nan, 48.858222); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geoToMGRS(inf, 48.858222); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geoToMGRS(2.294497, nan); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geoToMGRS(2.294497, -inf); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT '-- a latitude outside the domain [-80, 84] is rejected';
SELECT geoToMGRS(0., -80.5); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT geoToMGRS(0., 84.5); -- { serverError ARGUMENT_OUT_OF_BOUND }

SELECT '-- a longitude outside the range [-180, 180] is rejected';
SELECT geoToMGRS(-180.5, 0.); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT geoToMGRS(180.5, 0.); -- { serverError ARGUMENT_OUT_OF_BOUND }

SELECT '-- the endpoints of both documented ranges are inside the domain and encode';
-- Precision 0 keeps only the 100 km grid square: zone 31 with the band letters C (counted from 80S) and
-- X (widened up to 84N) at the latitude endpoints, zone 1 and zone 60 at the two longitude endpoints --
-- longitude 180 is the eastern edge of zone 60 (wgs84ToUTM in src/Functions/UTMCoordinates.cpp clamps it).
SELECT lon, lat, geoToMGRS(lon, lat, 0) AS grid_square
FROM values('lon Float64, lat Float64', (0., -80.), (0., 84.), (-180., 0.), (180., 0.))
ORDER BY lon, lat;
