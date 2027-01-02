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

-- Stored definitions keep the names of the aliases. The definitions of older versions have them,
-- and the name of a column without an explicit alias depends on the name of the function.
DROP TABLE IF EXISTS stored_aliases;

CREATE TABLE stored_aliases
(
    wkb String,
    geom Geometry,
    c1 DEFAULT st_length(readWKTLineString('LINESTRING (0 0, 3 4)')),
    c2 DEFAULT st_exteriorring([[(0., 0.), (1., 0.), (1., 1.), (0., 0.)]]::Polygon),
    c3 DEFAULT st_interiorringn([[(0., 0.), (9., 0.), (9., 9.), (0., 0.)], [(1., 1.), (2., 1.), (2., 2.), (1., 1.)]]::Polygon, 1),
    c4 DEFAULT st_pointn([(1., 2.), (3., 4.)]::LineString, 2),
    c5 DEFAULT st_pointfromwkb(wkb),
    c6 DEFAULT st_linefromwkb(wkb),
    c7 DEFAULT st_polyfromwkb(wkb),
    c8 DEFAULT st_mpointfromwkb(wkb),
    c9 DEFAULT st_mlinefromwkb(wkb),
    c10 DEFAULT st_mpolyfromwkb(wkb),
    c11 DEFAULT st_asmvtgeom((13.37, 52.52)::Point, 10, 550, 335),
    PROJECTION p (SELECT st_asmvt('l')(geom))
)
ENGINE = MergeTree ORDER BY tuple();

SELECT arrayJoin(arraySort(extractAll(create_table_query, '\\bst_\\w+'))) FROM system.tables WHERE database = currentDatabase() AND name = 'stored_aliases';

DROP TABLE stored_aliases;
