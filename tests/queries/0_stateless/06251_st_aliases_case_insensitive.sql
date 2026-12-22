-- The `ST_*` aliases resolve in any letter case, like the other SQL-standard and PostGIS names.

SELECT 'case-sensitive ST_ aliases:', count() FROM system.functions WHERE startsWith(name, 'ST_') AND NOT case_insensitive;

SELECT st_length(readWKTLineString('LINESTRING (0 0, 3 4)')), St_Length(readWKTLineString('LINESTRING (0 0, 3 4)'));

SELECT
    st_exteriorring([[(0., 0.), (1., 0.), (1., 1.), (0., 0.)]]::Polygon),
    st_interiorringn([[(0., 0.), (9., 0.), (9., 9.), (0., 0.)], [(1., 1.), (2., 1.), (2., 2.), (1., 1.)]]::Polygon, 1),
    st_pointn([(1., 2.), (3., 4.)]::LineString, 2);

SELECT
    st_pointfromwkb(wkb((1., 2.)::Point)),
    st_linefromwkb(wkb([(1., 2.), (3., 4.)]::LineString)),
    st_polyfromwkb(wkb([[(0., 0.), (1., 0.), (1., 1.), (0., 0.)]]::Polygon));

SELECT
    st_mpointfromwkb(wkb([(1., 2.), (3., 4.)]::MultiPoint)),
    st_mlinefromwkb(wkb([[(1., 2.), (3., 4.)]]::MultiLineString)),
    st_mpolyfromwkb(wkb([[[(0., 0.), (1., 0.), (1., 1.), (0., 0.)]]]::MultiPolygon));
