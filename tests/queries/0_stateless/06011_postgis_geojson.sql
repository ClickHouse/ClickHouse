-- The functions that write and read geometries in GeoJSON, and that read GML and KML, with the names of PostGIS.
--
-- The queries of the first part run on PostGIS too (there the literals of geometries need the cast `::geometry`,
-- the backslashes of the string literals are not doubled, and the Z coordinate is dropped with `ST_Force2D`),
-- and their reference is what PostGIS 3.7 returns.
-- The second part is what PostGIS cannot run, or does in another way.

-- asGeoJSON
SELECT ST_AsGeoJSON('POINT(1 2)');
SELECT ST_AsGeoJSON('POINT(-1.5 2.25)');
SELECT ST_AsGeoJSON('POINT EMPTY');
SELECT ST_AsGeoJSON('LINESTRING(0 0,1 1,2 0)');
SELECT ST_AsGeoJSON('LINESTRING EMPTY');
SELECT ST_AsGeoJSON('POLYGON((0 0,10 0,10 10,0 10,0 0))');
SELECT ST_AsGeoJSON('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_AsGeoJSON('POLYGON EMPTY');
SELECT ST_AsGeoJSON('MULTIPOINT((1 2),(3 4))');
SELECT ST_AsGeoJSON('MULTIPOINT EMPTY');
SELECT ST_AsGeoJSON('MULTILINESTRING((0 0,1 1),(2 2,3 3,4 2))');
SELECT ST_AsGeoJSON('MULTILINESTRING EMPTY');
SELECT ST_AsGeoJSON('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))');
SELECT ST_AsGeoJSON('MULTIPOLYGON EMPTY');
SELECT ST_AsGeoJSON('MULTILINESTRING((0 0,1 1),EMPTY)');
SELECT ST_AsGeoJSON('MULTILINESTRING(EMPTY,EMPTY)');
SELECT ST_AsGeoJSON('MULTIPOLYGON(EMPTY,((0 0,1 0,1 1,0 0)))');
SELECT ST_AsGeoJSON('MULTIPOLYGON(EMPTY)');
SELECT ST_AsGeoJSON('POINT(1e20 1e-10)');
SELECT ST_AsGeoJSON('POINT(123456789012345678 0.000001)');
SELECT ST_AsGeoJSON('LINESTRING(0.1 0.2,-0.30000000000000004 1e15)');
SELECT ST_AsGeoJSON('POINT(-0 0)');
SELECT ST_AsGeoJSON('POINT(1.23456789012345 -9.87654321098765)');

-- The digits after the decimal point
SELECT ST_AsGeoJSON('POINT(1.23456789012345 -9.87654321098765)', 0);
SELECT ST_AsGeoJSON('POINT(1.23456789012345 -9.87654321098765)', 1);
SELECT ST_AsGeoJSON('POINT(1.23456789012345 -9.87654321098765)', 5);
SELECT ST_AsGeoJSON('POINT(1.23456789012345 -9.87654321098765)', 9);
SELECT ST_AsGeoJSON('POINT(1.23456789012345 -9.87654321098765)', 15);
SELECT ST_AsGeoJSON('POINT(1.23456789012345 -9.87654321098765)', 20);
SELECT ST_AsGeoJSON('POINT(1.23456789012345 -9.87654321098765)', -1);
SELECT ST_AsGeoJSON('LINESTRING(0.5 1.5,2.5 -3.5)', 0);
SELECT ST_AsGeoJSON('POINT(1e20 1e-10)', 12);
SELECT ST_AsGeoJSON('POINT(0.000001234 123456.7890125)', 6);
SELECT ST_AsGeoJSON('MULTIPOINT((0.15 0.25),(0.35 -0.45))', 1);

-- The options: 1 is the bounding box, 2 and 4 are the short and the long name of the SRID, 8 is the short name unless 4326
SELECT ST_AsGeoJSON('SRID=3857;LINESTRING(1 2,3 4.5)', 9, 0);
SELECT ST_AsGeoJSON('SRID=3857;LINESTRING(1 2,3 4.5)', 9, 1);
SELECT ST_AsGeoJSON('SRID=3857;LINESTRING(1 2,3 4.5)', 9, 2);
SELECT ST_AsGeoJSON('SRID=3857;LINESTRING(1 2,3 4.5)', 9, 3);
SELECT ST_AsGeoJSON('SRID=3857;LINESTRING(1 2,3 4.5)', 9, 4);
SELECT ST_AsGeoJSON('SRID=3857;LINESTRING(1 2,3 4.5)', 9, 5);
SELECT ST_AsGeoJSON('SRID=3857;LINESTRING(1 2,3 4.5)', 9, 6);
SELECT ST_AsGeoJSON('SRID=3857;LINESTRING(1 2,3 4.5)', 9, 8);
SELECT ST_AsGeoJSON('SRID=3857;LINESTRING(1 2,3 4.5)', 9, 9);
SELECT ST_AsGeoJSON('SRID=3857;LINESTRING(1 2,3 4.5)', 9, 12);
SELECT ST_AsGeoJSON('SRID=3857;LINESTRING(1 2,3 4.5)', 9, 15);
SELECT ST_AsGeoJSON('SRID=3857;LINESTRING(1 2,3 4.5)', 9, 16);
SELECT ST_AsGeoJSON('SRID=4326;LINESTRING(1 2,3 4.5)', 9, 0);
SELECT ST_AsGeoJSON('SRID=4326;LINESTRING(1 2,3 4.5)', 9, 1);
SELECT ST_AsGeoJSON('SRID=4326;LINESTRING(1 2,3 4.5)', 9, 2);
SELECT ST_AsGeoJSON('SRID=4326;LINESTRING(1 2,3 4.5)', 9, 4);
SELECT ST_AsGeoJSON('SRID=4326;LINESTRING(1 2,3 4.5)', 9, 8);
SELECT ST_AsGeoJSON('SRID=4326;LINESTRING(1 2,3 4.5)', 9, 9);
SELECT ST_AsGeoJSON('SRID=4326;LINESTRING(1 2,3 4.5)', 9, 10);
SELECT ST_AsGeoJSON('SRID=4326;LINESTRING(1 2,3 4.5)', 9, 12);
SELECT ST_AsGeoJSON('LINESTRING(1 2,3 4.5)', 9, 1);
SELECT ST_AsGeoJSON('LINESTRING(1 2,3 4.5)', 9, 2);
SELECT ST_AsGeoJSON('LINESTRING(1 2,3 4.5)', 9, 4);
SELECT ST_AsGeoJSON('LINESTRING(1 2,3 4.5)', 9, 8);
SELECT ST_AsGeoJSON('LINESTRING(1 2,3 4.5)', 9, 15);
SELECT ST_AsGeoJSON('SRID=3857;POINT(1 2)');
SELECT ST_AsGeoJSON('SRID=4326;POINT(1 2)');
SELECT ST_AsGeoJSON('SRID=3857;POINT(1.23456 2)', 2);
SELECT ST_AsGeoJSON('SRID=4326;POLYGON EMPTY', 9, 2);
SELECT ST_AsGeoJSON('0101000020110F0000000000000000F03F0000000000000040');
SELECT ST_AsGeoJSON('010200000002000000000000000000F03F000000000000004000000000000008400000000000001040', 9, 1);

-- The bounding box
SELECT ST_AsGeoJSON('POINT(1 2)', 2, 1);
SELECT ST_AsGeoJSON('POINT(-1.5 2.25)', 2, 1);
SELECT ST_AsGeoJSON('POINT EMPTY', 2, 1);
SELECT ST_AsGeoJSON('LINESTRING(0 0,1 1,2 0)', 2, 1);
SELECT ST_AsGeoJSON('LINESTRING EMPTY', 2, 1);
SELECT ST_AsGeoJSON('POLYGON((0 0,10 0,10 10,0 10,0 0))', 2, 1);
SELECT ST_AsGeoJSON('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 2, 1);
SELECT ST_AsGeoJSON('POLYGON EMPTY', 2, 1);
SELECT ST_AsGeoJSON('MULTIPOINT((1 2),(3 4))', 2, 1);
SELECT ST_AsGeoJSON('MULTIPOINT EMPTY', 2, 1);
SELECT ST_AsGeoJSON('MULTILINESTRING((0 0,1 1),(2 2,3 3,4 2))', 2, 1);
SELECT ST_AsGeoJSON('MULTILINESTRING EMPTY', 2, 1);
SELECT ST_AsGeoJSON('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 2, 1);
SELECT ST_AsGeoJSON('MULTIPOLYGON EMPTY', 2, 1);
SELECT ST_AsGeoJSON('POINT(1.23456789012345 -9.87654321098765)', 0, 1);
SELECT ST_AsGeoJSON('POINT(1.23456789012345 -9.87654321098765)', 5, 1);
SELECT ST_AsGeoJSON('POINT(1.23456789012345 -9.87654321098765)', -1, 1);
SELECT ST_AsGeoJSON('LINESTRING(-0.001 5,0.001 -5)', 1, 1);
SELECT ST_AsGeoJSON('MULTIPOLYGON(EMPTY,((0 0,1 0,1 1,0 0)),((-5 -6,-4 -6,-4 -5,-5 -6)))', 1, 1);
SELECT ST_AsGeoJSON('MULTILINESTRING((0 0,1 1),EMPTY,(5 -5,6 7))', 1, 1);
SELECT ST_AsGeoJSON('POLYGON((0 0,10 0,10 10,0 10,0 0),(-2 2,2 40,4 4,-2 2))', 0, 1);

-- The SRID set by ST_SetSRID
SELECT ST_AsGeoJSON(ST_SetSRID('POINT(1 2)', 3857));
SELECT ST_AsGeoJSON(ST_SetSRID('POINT(1 2)', 4326));
SELECT ST_AsGeoJSON(ST_SetSRID('POINT(1 2)', 4326), 9, 5);
SELECT ST_AsGeoJSON(ST_SetSRID('SRID=3857;POINT(1 2)', 0), 9, 2);

-- geometryFromGeoJSON: what asGeoJSON writes
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[-1.5,2.25]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"LineString","coordinates":[[0,0],[1,1],[2,0]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"LineString","coordinates":[]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Polygon","coordinates":[[[0,0],[10,0],[10,10],[0,10],[0,0]]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Polygon","coordinates":[[[0,0],[10,0],[10,10],[0,10],[0,0]],[[2,2],[2,4],[4,4],[4,2],[2,2]]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Polygon","coordinates":[]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"MultiPoint","coordinates":[[1,2],[3,4]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"MultiPoint","coordinates":[]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"MultiLineString","coordinates":[[[0,0],[1,1]],[[2,2],[3,3],[4,2]]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"MultiLineString","coordinates":[]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"MultiPolygon","coordinates":[[[[0,0],[10,0],[10,10],[0,10],[0,0]],[[2,2],[2,4],[4,4],[4,2],[2,2]]],[[[20,20],[30,20],[30,30],[20,20]]]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"MultiPolygon","coordinates":[]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"LineString","crs":{"type":"name","properties":{"name":"EPSG:3857"}},"bbox":[1.000000000,2.000000000,3.000000000,4.500000000],"coordinates":[[1,2],[3,4.5]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"MultiPolygon","crs":{"type":"name","properties":{"name":"urn:ogc:def:crs:EPSG::4326"}},"bbox":[0.000000000,0.000000000,1.000000000,1.000000000],"coordinates":[[],[[[0,0],[1,0],[1,1],[0,0]]]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"MultiLineString","coordinates":[[[0,0],[1,1]],[]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1e+20,1e-10]}'));
SELECT ST_AsGeoJSON(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[-1.5,2.25]}'));
SELECT ST_AsGeoJSON(ST_GeomFromGeoJSON('{"type":"LineString","coordinates":[]}'));
SELECT ST_AsGeoJSON(ST_GeomFromGeoJSON('{"type":"Polygon","coordinates":[[[0,0],[10,0],[10,10],[0,10],[0,0]],[[2,2],[2,4],[4,4],[4,2],[2,2]]]}'));
SELECT ST_AsGeoJSON(ST_GeomFromGeoJSON('{"type":"MultiPoint","coordinates":[[1,2],[3,4]]}'));
SELECT ST_AsGeoJSON(ST_GeomFromGeoJSON('{"type":"MultiPolygon","coordinates":[[[[0,0],[10,0],[10,10],[0,10],[0,0]],[[2,2],[2,4],[4,4],[4,2],[2,2]]],[[[20,20],[30,20],[30,30],[20,20]]]]}'));

-- The members: any order, names without regard to the case, other members are skipped
SELECT ST_AsText(ST_GeomFromGeoJSON('{"coordinates":[1,2],"type":"Point"}'));
SELECT ST_AsText(ST_GeomFromGeoJSON(' {\t"type" : "Point" , "coordinates" : [ 1 , 2 ] } '));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"TYPE":"point","Coordinates":[1,2]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"LINESTRING","coordinates":[[1,2],[3,4]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"MultiPOINT","coordinates":[[1,2],[3,4]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2],"bbox":[1,2,1,2],"properties":{"name":"a","tags":[1,{"b":null}]},"id":7}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"id":"x","nested":{"type":"LineString","coordinates":[[5,5],[6,6]]},"type":"Point","coordinates":[1,2]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"LineString","type":"Point","coordinates":[1,2]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[5,6],"coordinates":[1,2]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","Type":"LineString","coordinates":[1,2]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2],"geometries":[]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"t\\u0079pe":"Poin\\u0074","coordinates":[1,2],"\\ud83d\\ude00":"\\"\\\\\\/\\b\\f\\n\\r\\t"}'));

-- The coordinate reference system is not kept, and is checked as PostGIS checks it
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","crs":{"type":"name","properties":{"name":"EPSG:3857"}},"coordinates":[1,2]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","crs":{"type":"name","properties":{"name":"urn:ogc:def:crs:EPSG::3857"}},"coordinates":[1,2]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","crs":null,"coordinates":[1,2]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","crs":"EPSG:3857","coordinates":[1,2]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","crs":{"type":"name"},"coordinates":[1,2]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","crs":{"type":"link","properties":{"href":"x"}},"coordinates":[1,2]}'));

-- The positions: the numbers after the first two are skipped
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2,3]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2,3,4,5]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"LineString","coordinates":[[1,2,3],[4,5],[6,7,8,9]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Polygon","coordinates":[[[0,0,1],[10,0,1],[10,10,1],[0,0,1]]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1.5e2,-2.5E-1]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[-0.0,0.30000000000000004]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[123456789012345678,1e-7]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1e308,1e309]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[5e-324,1e-400]}'));

-- What is not a number in the place of a number
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":["1.5","-2e1"]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[" 7","0x1p3"]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":["x","1 "]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":["inf","-Infinity"]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[true,false]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[null,5]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[[1,2],{"a":1}]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"LineString","coordinates":[[1,"2"],[null,true],["3e2",[]]]}'));

-- Empty geometries, and geometries that are not valid
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"LineString","coordinates":[]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"LineString","coordinates":[[]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"LineString","coordinates":[[1,2]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"LineString","coordinates":[[1,2],[],[3,4]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Polygon","coordinates":[]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Polygon","coordinates":[[]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Polygon","coordinates":[[[]]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Polygon","coordinates":[[],[[0,0],[1,0],[1,1],[0,0]]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,0]],[]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1]]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Polygon","coordinates":[[[0,0],[1,0]],[[5,5]]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"MultiPoint","coordinates":[]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"MultiLineString","coordinates":[]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"MultiLineString","coordinates":[[]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"MultiLineString","coordinates":[[],[[1,2],[3,4]]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"MultiPolygon","coordinates":[]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"MultiPolygon","coordinates":[[]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"MultiPolygon","coordinates":[[],[[[0,0],[1,0],[1,1],[0,0]]]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"MultiPolygon","coordinates":[5,[[[0,0],[1,0],[1,1],[0,0]]],"x"]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[[1,2],[3,4]]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2],"a":[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]}'));

-- Errors on both systems
SELECT ST_GeomFromGeoJSON(''); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2]'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point" "coordinates":[1,2]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2],"a":"\\x"}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2],"a":"\\u12"}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2],"a":tru}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('null'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('[1,2]'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('"Point"'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"coordinates":[1,2]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":null,"coordinates":[1,2]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Circle","coordinates":[1,2]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":5,"coordinates":[1,2]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point"}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":null}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":5}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":{"x":1,"y":2}}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"LineString","coordinates":[1,2]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"LineString","coordinates":[[1,2],[3]]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Polygon","coordinates":[[1,2],[3,4]]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,0]],5]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"MultiPoint","coordinates":[1,2]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"MultiLineString","coordinates":[[1,2],[3,4]]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"MultiPolygon","coordinates":[[[1,2],[3,4]]]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","crs":{},"coordinates":[1,2]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","crs":{"type":"name","properties":{}},"coordinates":[1,2]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2],"a":[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Feature","geometry":{"type":"Point","coordinates":[1,2]},"properties":{}}'); -- { serverError BAD_ARGUMENTS }
SELECT ST_GeomFromGeoJSON('{"type":"FeatureCollection","features":[]}'); -- { serverError BAD_ARGUMENTS }

-- geometryFromGML: what asGML writes, in GML 2 and in GML 3
SELECT ST_AsText(ST_GeomFromGML('<gml:Point><gml:coordinates>1,2</gml:coordinates></gml:Point>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Point><gml:coordinates>-1.5,2.25</gml:coordinates></gml:Point>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:LineString><gml:coordinates>0,0 1,1 2,0</gml:coordinates></gml:LineString>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Polygon><gml:outerBoundaryIs><gml:LinearRing><gml:coordinates>0,0 10,0 10,10 0,10 0,0</gml:coordinates></gml:LinearRing></gml:outerBoundaryIs></gml:Polygon>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Polygon><gml:outerBoundaryIs><gml:LinearRing><gml:coordinates>0,0 10,0 10,10 0,10 0,0</gml:coordinates></gml:LinearRing></gml:outerBoundaryIs><gml:innerBoundaryIs><gml:LinearRing><gml:coordinates>2,2 2,4 4,4 4,2 2,2</gml:coordinates></gml:LinearRing></gml:innerBoundaryIs></gml:Polygon>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:MultiPoint><gml:pointMember><gml:Point><gml:coordinates>1,2</gml:coordinates></gml:Point></gml:pointMember><gml:pointMember><gml:Point><gml:coordinates>3,4</gml:coordinates></gml:Point></gml:pointMember></gml:MultiPoint>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:MultiLineString><gml:lineStringMember><gml:LineString><gml:coordinates>0,0 1,1</gml:coordinates></gml:LineString></gml:lineStringMember><gml:lineStringMember><gml:LineString><gml:coordinates>2,2 3,3 4,2</gml:coordinates></gml:LineString></gml:lineStringMember></gml:MultiLineString>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:MultiPolygon><gml:polygonMember><gml:Polygon><gml:outerBoundaryIs><gml:LinearRing><gml:coordinates>0,0 10,0 10,10 0,10 0,0</gml:coordinates></gml:LinearRing></gml:outerBoundaryIs><gml:innerBoundaryIs><gml:LinearRing><gml:coordinates>2,2 2,4 4,4 4,2 2,2</gml:coordinates></gml:LinearRing></gml:innerBoundaryIs></gml:Polygon></gml:polygonMember><gml:polygonMember><gml:Polygon><gml:outerBoundaryIs><gml:LinearRing><gml:coordinates>20,20 30,20 30,30 20,20</gml:coordinates></gml:LinearRing></gml:outerBoundaryIs></gml:Polygon></gml:polygonMember></gml:MultiPolygon>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Point><gml:pos srsDimension="2">1 2</gml:pos></gml:Point>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Point><gml:pos srsDimension="2">-1.5 2.25</gml:pos></gml:Point>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Curve><gml:segments><gml:LineStringSegment><gml:posList srsDimension="2">0 0 1 1 2 0</gml:posList></gml:LineStringSegment></gml:segments></gml:Curve>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Polygon><gml:exterior><gml:LinearRing><gml:posList srsDimension="2">0 0 10 0 10 10 0 10 0 0</gml:posList></gml:LinearRing></gml:exterior></gml:Polygon>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Polygon><gml:exterior><gml:LinearRing><gml:posList srsDimension="2">0 0 10 0 10 10 0 10 0 0</gml:posList></gml:LinearRing></gml:exterior><gml:interior><gml:LinearRing><gml:posList srsDimension="2">2 2 2 4 4 4 4 2 2 2</gml:posList></gml:LinearRing></gml:interior></gml:Polygon>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:MultiPoint><gml:pointMember><gml:Point><gml:pos srsDimension="2">1 2</gml:pos></gml:Point></gml:pointMember><gml:pointMember><gml:Point><gml:pos srsDimension="2">3 4</gml:pos></gml:Point></gml:pointMember></gml:MultiPoint>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:MultiCurve><gml:curveMember><gml:Curve><gml:segments><gml:LineStringSegment><gml:posList srsDimension="2">0 0 1 1</gml:posList></gml:LineStringSegment></gml:segments></gml:Curve></gml:curveMember><gml:curveMember><gml:Curve><gml:segments><gml:LineStringSegment><gml:posList srsDimension="2">2 2 3 3 4 2</gml:posList></gml:LineStringSegment></gml:segments></gml:Curve></gml:curveMember></gml:MultiCurve>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:MultiSurface><gml:surfaceMember><gml:Polygon><gml:exterior><gml:LinearRing><gml:posList srsDimension="2">0 0 10 0 10 10 0 10 0 0</gml:posList></gml:LinearRing></gml:exterior><gml:interior><gml:LinearRing><gml:posList srsDimension="2">2 2 2 4 4 4 4 2 2 2</gml:posList></gml:LinearRing></gml:interior></gml:Polygon></gml:surfaceMember><gml:surfaceMember><gml:Polygon><gml:exterior><gml:LinearRing><gml:posList srsDimension="2">20 20 30 20 30 30 20 20</gml:posList></gml:LinearRing></gml:exterior></gml:Polygon></gml:surfaceMember></gml:MultiSurface>'));
SELECT ST_AsText(ST_GeomFromGML(ST_AsGML('POINT(-1.5 2.25)')));
SELECT ST_AsText(ST_GeomFromGML(ST_AsGML(3, 'POINT(-1.5 2.25)')));
SELECT ST_AsText(ST_GeomFromGML(ST_AsGML('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))')));
SELECT ST_AsText(ST_GeomFromGML(ST_AsGML(3, 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))')));
SELECT ST_AsText(ST_GeomFromGML(ST_AsGML('MULTILINESTRING((0 0,1 1),(2 2,3 3,4 2))')));
SELECT ST_AsText(ST_GeomFromGML(ST_AsGML(3, 'MULTILINESTRING((0 0,1 1),(2 2,3 3,4 2))')));
SELECT ST_AsText(ST_GeomFromGML(ST_AsGML('POINT(1.23456789 -2.5)', 3)));
SELECT ST_AsText(ST_GeomFromGML(ST_AsGML('SRID=4326;LINESTRING(1 2,3 4)')));

-- The forms of GML 2: coordinates with their separators, coord, the boundaries of a polygon, the members
SELECT ST_AsText(ST_GeomFromGML('<gml:Point><gml:coordinates>1,2</gml:coordinates></gml:Point>'));
SELECT ST_AsText(ST_GeomFromGML('<Point><coordinates>1.5,-2.5</coordinates></Point>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:coordinates>1e2,-2.5E-1</gml:coordinates></gml:Point>'));
SELECT ST_AsText(ST_GeomFromGML('<?xml version="1.0" encoding="UTF-8"?><gml:Point><gml:coordinates>1,2</gml:coordinates></gml:Point>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Point><gml:coord><gml:X>1</gml:X><gml:Y>2</gml:Y></gml:coord></gml:Point>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:LineString><gml:coord><gml:Y>2</gml:Y><gml:X> 1 </gml:X></gml:coord><gml:coord><gml:X>3</gml:X><gml:Y>4</gml:Y></gml:coord></gml:LineString>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:LineString><gml:coordinates>1,2 3,4 5,6</gml:coordinates></gml:LineString>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:LineString><gml:coordinates>\t 1,2 3,4 5,6 </gml:coordinates></gml:LineString>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:LineString><gml:coordinates cs=" " ts=";" decimal=",">1,5 2;3 4,25</gml:coordinates></gml:LineString>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:LineString><gml:coordinates cs="|" ts="/">1|2/3|4</gml:coordinates></gml:LineString>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:LineString><gml:coordinates>1,2</gml:coordinates><gml:coordinates>3,4</gml:coordinates></gml:LineString>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Polygon><gml:outerBoundaryIs><gml:LinearRing><gml:coordinates>0,0 10,0 10,10 0,10 0,0</gml:coordinates></gml:LinearRing></gml:outerBoundaryIs><gml:innerBoundaryIs><gml:LinearRing><gml:coordinates>2,2 2,4 4,4 4,2 2,2</gml:coordinates></gml:LinearRing></gml:innerBoundaryIs></gml:Polygon>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Polygon><gml:innerBoundaryIs><gml:LinearRing><gml:coordinates>2,2 2,4 4,4 4,2 2,2</gml:coordinates></gml:LinearRing></gml:innerBoundaryIs><gml:outerBoundaryIs><gml:LinearRing><gml:coordinates>0,0 10,0 10,10 0,10 0,0</gml:coordinates></gml:LinearRing></gml:outerBoundaryIs></gml:Polygon>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:LinearRing><gml:coordinates>0,0 10,0 10,10 0,10 0,0</gml:coordinates></gml:LinearRing>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:MultiPoint><gml:pointMember><gml:Point><gml:coordinates>1,2</gml:coordinates></gml:Point></gml:pointMember><gml:pointMember><gml:Point><gml:coordinates>3,4</gml:coordinates></gml:Point></gml:pointMember></gml:MultiPoint>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:MultiLineString><gml:lineStringMember><gml:LineString><gml:coordinates>0,0 1,1</gml:coordinates></gml:LineString></gml:lineStringMember><gml:lineStringMember><gml:LineString><gml:coordinates>2,2 3,3 4,2</gml:coordinates></gml:LineString></gml:lineStringMember></gml:MultiLineString>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:MultiPolygon><gml:polygonMember><gml:Polygon><gml:outerBoundaryIs><gml:LinearRing><gml:coordinates>0,0 10,0 10,10 0,10 0,0</gml:coordinates></gml:LinearRing></gml:outerBoundaryIs></gml:Polygon></gml:polygonMember><gml:polygonMember><gml:Polygon><gml:outerBoundaryIs><gml:LinearRing><gml:coordinates>20,20 30,20 30,30 20,20</gml:coordinates></gml:LinearRing></gml:outerBoundaryIs></gml:Polygon></gml:polygonMember></gml:MultiPolygon>'));

-- The forms of GML 3: pos and posList, the dimension, curves and surfaces
SELECT ST_AsText(ST_GeomFromGML('<gml:Point><gml:pos>1 2</gml:pos></gml:Point>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Point><gml:pos> 1e2  -2.50 </gml:pos></gml:Point>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Point><gml:pos srsDimension="3">1 2 3</gml:pos></gml:Point>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:LineString><gml:posList>1 2 3 4 5 6</gml:posList></gml:LineString>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:LineString><gml:posList srsDimension="3">1 2 3 4 5 6</gml:posList></gml:LineString>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:LineString><gml:pos>1 2</gml:pos><gml:pos>3 4</gml:pos></gml:LineString>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:LineString><gml:pointProperty><gml:Point><gml:pos>1 2</gml:pos></gml:Point></gml:pointProperty><gml:pos>3 4</gml:pos><gml:coordinates>5,6</gml:coordinates></gml:LineString>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Polygon><gml:exterior><gml:LinearRing><gml:posList>0 0 10 0 10 10 0 10 0 0</gml:posList></gml:LinearRing></gml:exterior><gml:interior><gml:LinearRing><gml:posList>2 2 2 4 4 4 4 2 2 2</gml:posList></gml:LinearRing></gml:interior></gml:Polygon>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Curve><gml:segments><gml:LineStringSegment><gml:posList>0 0 1 1</gml:posList></gml:LineStringSegment><gml:LineStringSegment><gml:posList>1 1 2 0 3 1</gml:posList></gml:LineStringSegment></gml:segments></gml:Curve>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Surface><gml:patches><gml:PolygonPatch><gml:exterior><gml:LinearRing><gml:posList>0 0 10 0 10 10 0 10 0 0</gml:posList></gml:LinearRing></gml:exterior></gml:PolygonPatch></gml:patches></gml:Surface>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:MultiPoint><gml:pointMembers><gml:Point><gml:pos>1 2</gml:pos></gml:Point><gml:Point><gml:pos>3 4</gml:pos></gml:Point></gml:pointMembers></gml:MultiPoint>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:MultiCurve><gml:curveMember><gml:LineString><gml:posList>0 0 1 1</gml:posList></gml:LineString></gml:curveMember><gml:curveMember><gml:Curve><gml:segments><gml:LineStringSegment><gml:posList>2 2 3 3</gml:posList></gml:LineStringSegment></gml:segments></gml:Curve></gml:curveMember></gml:MultiCurve>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:MultiSurface><gml:surfaceMember><gml:Polygon><gml:exterior><gml:LinearRing><gml:posList>0 0 10 0 10 10 0 10 0 0</gml:posList></gml:LinearRing></gml:exterior></gml:Polygon></gml:surfaceMember></gml:MultiSurface>'));

-- The XML: comments, sections of character data, references, elements that are not known
SELECT ST_AsText(ST_GeomFromGML('<gml:Point><!-- a comment --><gml:coordinates><![CDATA[1,2]]></gml:coordinates></gml:Point>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Point><gml:coordinates>&#49;,&#x32;</gml:coordinates></gml:Point>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Point  gml:id = ''a&amp;b'' ><gml:description>a &lt; b</gml:description><gml:pos>1 2</gml:pos></gml:Point >'));
SELECT ST_AsText(ST_GeomFromGML(' <?a b?> <gml:Point><gml:pos>1 2</gml:pos></gml:Point> <!-- the end --> '));
SELECT ST_AsText(ST_GeomFromGML('<gml:Point srsName="EPSG:4326"><gml:pos>1 2</gml:pos></gml:Point>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Point><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a><gml:pos>1 2</gml:pos></gml:Point>'));

-- Empty geometries (an empty multi-geometry has the Z coordinate in PostGIS)
SELECT ST_AsText(ST_GeomFromGML('<gml:Point/>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:LineString></gml:LineString>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Polygon/>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:MultiPoint/>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:MultiLineString/>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:MultiPolygon/>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:MultiCurve/>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:MultiSurface></gml:MultiSurface>'));

-- The other names of the function, and the argument with the SRID
SELECT ST_AsText(ST_GMLToSQL('<gml:Point><gml:pos>1 2</gml:pos></gml:Point>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:Point><gml:pos>1 2</gml:pos></gml:Point>', 4326));
SELECT ST_AsText(ST_GMLToSQL('<gml:LineString><gml:posList>1 2 3 4</gml:posList></gml:LineString>', 3857));

-- Errors of geometryFromGML on both systems
SELECT ST_GeomFromGML(''); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('POINT(1 2)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:Point><gml:pos>1 2</gml:pos></gml:LineString>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:Point><gml:pos>1 2</gml:pos></gml:Point><gml:Point/>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:Point><gml:pos>1 2</gml:pos></gml:Point> x'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:Point a=''1'' a=''2''><gml:pos>1 2</gml:pos></gml:Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:Point><gml:pos>1 2 &nbsp;</gml:pos></gml:Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:Point><gml:pos>1</gml:pos></gml:Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:Point><gml:pos>1 2 3 4</gml:pos></gml:Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:Point><gml:pos>a b</gml:pos></gml:Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:Point><gml:pos>.5 1</gml:pos></gml:Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:Point><gml:pos>1 2</gml:pos><gml:pos>3 4</gml:pos></gml:Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:Point><gml:coordinates>1 2</gml:coordinates></gml:Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:Point><gml:coordinates>1,2,3,4</gml:coordinates></gml:Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:Point><gml:coord><gml:X>1</gml:X></gml:coord></gml:Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:LineString><gml:pos>1 2</gml:pos></gml:LineString>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:LineString><gml:posList>1 2 3</gml:posList></gml:LineString>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:LineString><gml:posList srsDimension="4">1 2 3 4 5 6 7 8</gml:posList></gml:LineString>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:LinearRing><gml:coordinates>0,0 1,0 0,0</gml:coordinates></gml:LinearRing>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:LinearRing><gml:coordinates>0,0 1,0 1,1 0,1</gml:coordinates></gml:LinearRing>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:Polygon><gml:innerBoundaryIs><gml:LinearRing><gml:coordinates>0,0 10,0 10,10 0,10 0,0</gml:coordinates></gml:LinearRing></gml:innerBoundaryIs></gml:Polygon>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:Curve><gml:segments><gml:LineStringSegment><gml:posList>0 0 1 1</gml:posList></gml:LineStringSegment><gml:LineStringSegment><gml:posList>2 2 3 3</gml:posList></gml:LineStringSegment></gml:segments></gml:Curve>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:MultiPoint><gml:pointMember><gml:LineString><gml:posList>1 2 3 4</gml:posList></gml:LineString></gml:pointMember></gml:MultiPoint>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:Envelope><gml:lowerCorner>1 2</gml:lowerCorner><gml:upperCorner>3 4</gml:upperCorner></gml:Envelope>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<a/>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<gml:Point><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a><a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a></a><gml:pos>1 2</gml:pos></gml:Point>'); -- { serverError CANNOT_PARSE_TEXT }

-- geometryFromKML: what asKML writes
SELECT ST_AsText(ST_GeomFromKML('<Point><coordinates>1,2</coordinates></Point>'));
SELECT ST_AsText(ST_GeomFromKML('<Point><coordinates>-1.5,2.25</coordinates></Point>'));
SELECT ST_AsText(ST_GeomFromKML('<LineString><coordinates>0,0 1,1 2,0</coordinates></LineString>'));
SELECT ST_AsText(ST_GeomFromKML('<Polygon><outerBoundaryIs><LinearRing><coordinates>0,0 10,0 10,10 0,10 0,0</coordinates></LinearRing></outerBoundaryIs></Polygon>'));
SELECT ST_AsText(ST_GeomFromKML('<Polygon><outerBoundaryIs><LinearRing><coordinates>0,0 10,0 10,10 0,10 0,0</coordinates></LinearRing></outerBoundaryIs><innerBoundaryIs><LinearRing><coordinates>2,2 2,4 4,4 4,2 2,2</coordinates></LinearRing></innerBoundaryIs></Polygon>'));
SELECT ST_AsText(ST_GeomFromKML('<MultiGeometry><Point><coordinates>1,2</coordinates></Point><Point><coordinates>3,4</coordinates></Point></MultiGeometry>'));
SELECT ST_AsText(ST_GeomFromKML('<MultiGeometry><LineString><coordinates>0,0 1,1</coordinates></LineString><LineString><coordinates>2,2 3,3 4,2</coordinates></LineString></MultiGeometry>'));
SELECT ST_AsText(ST_GeomFromKML('<MultiGeometry><Polygon><outerBoundaryIs><LinearRing><coordinates>0,0 10,0 10,10 0,10 0,0</coordinates></LinearRing></outerBoundaryIs><innerBoundaryIs><LinearRing><coordinates>2,2 2,4 4,4 4,2 2,2</coordinates></LinearRing></innerBoundaryIs></Polygon><Polygon><outerBoundaryIs><LinearRing><coordinates>20,20 30,20 30,30 20,20</coordinates></LinearRing></outerBoundaryIs></Polygon></MultiGeometry>'));
SELECT ST_AsText(ST_GeomFromKML(ST_AsKML('SRID=4326;POINT(-1.5 2.25)')));
SELECT ST_AsText(ST_GeomFromKML(ST_AsKML('SRID=4326;POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))')));
SELECT ST_AsText(ST_GeomFromKML(ST_AsKML('SRID=4326;MULTILINESTRING((0 0,1 1),(2 2,3 3,4 2))')));

-- The forms of KML: the altitude, the whitespace, a ring that is not closed, MultiGeometry
SELECT ST_AsText(ST_GeomFromKML('<Point><coordinates>1.5,-2.5</coordinates></Point>'));
SELECT ST_AsText(ST_GeomFromKML('<kml:Point xmlns:kml="http://www.opengis.net/kml/2.2"><kml:coordinates>1e2,-2.5E-1</kml:coordinates></kml:Point>'));
SELECT ST_AsText(ST_GeomFromKML('<Point><extrude>1</extrude><altitudeMode>absolute</altitudeMode><coordinates> 1,2,100 </coordinates></Point>'));
SELECT ST_AsText(ST_GeomFromKML('<LineString><coordinates>1,2,100 3,4,200</coordinates></LineString>'));
SELECT ST_AsText(ST_GeomFromKML('<LineString><coordinates>1,2\t3,4   5 , 6</coordinates></LineString>'));
SELECT ST_AsText(ST_GeomFromKML('<LineString><coordinates>1,2 3,4 5,</coordinates></LineString>'));
SELECT ST_AsText(ST_GeomFromKML('<Polygon><outerBoundaryIs><LinearRing><coordinates>0,0 10,0 10,10 0,10</coordinates></LinearRing></outerBoundaryIs></Polygon>'));
SELECT ST_AsText(ST_GeomFromKML('<Polygon><innerBoundaryIs><LinearRing><coordinates>2,2 2,4 4,4 4,2 2,2</coordinates></LinearRing></innerBoundaryIs><outerBoundaryIs><LinearRing><coordinates>0,0 10,0 10,10 0,10 0,0</coordinates></LinearRing></outerBoundaryIs></Polygon>'));
SELECT ST_AsText(ST_GeomFromKML('<MultiGeometry><LineString><coordinates>1,2 3,4</coordinates></LineString></MultiGeometry>'));
SELECT ST_AsText(ST_GeomFromKML('<MultiGeometry><Point><coordinates>1,2</coordinates></Point><Point><coordinates>3,4</coordinates></Point></MultiGeometry>'));
SELECT ST_AsText(ST_GeomFromKML('<MultiGeometry><Point><coordinates>1,2</coordinates></Point><MultiGeometry><Point><coordinates>3,4</coordinates></Point><Point><coordinates>5,6</coordinates></Point></MultiGeometry></MultiGeometry>'));
SELECT ST_AsText(ST_GeomFromKML('<MultiGeometry><LineString><coordinates>0,0 1,1</coordinates></LineString><LineString><coordinates>2,2 3,3 4,2</coordinates></LineString></MultiGeometry>'));
SELECT ST_AsText(ST_GeomFromKML('<MultiGeometry><Polygon><outerBoundaryIs><LinearRing><coordinates>0,0 10,0 10,10 0,10 0,0</coordinates></LinearRing></outerBoundaryIs></Polygon><Polygon><outerBoundaryIs><LinearRing><coordinates>20,20 30,20 30,30 20,20</coordinates></LinearRing></outerBoundaryIs></Polygon></MultiGeometry>'));
SELECT ST_AsText(ST_GeomFromKML('<?xml version="1.0"?><Point><!-- a comment --><coordinates><![CDATA[1,2]]></coordinates></Point>'));

-- Errors of geometryFromKML on both systems
SELECT ST_GeomFromKML(''); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromKML('POINT(1 2)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromKML('<Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromKML('<Point/>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromKML('<Point><coordinates>1,2</coordinates></LineString>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromKML('<Point><coordinates>1</coordinates></Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromKML('<Point><coordinates>1,2,3,4</coordinates></Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromKML('<Point><coordinates>1,2 3,4</coordinates></Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromKML('<Point><coordinates>a,b</coordinates></Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromKML('<Point><coordinates>1,2 x</coordinates></Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromKML('<Point><coordinates>1e400,2</coordinates></Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromKML('<LineString><coordinates>1,2</coordinates></LineString>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromKML('<LineString><coordinates>1,2 3,4,5</coordinates></LineString>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromKML('<Polygon><outerBoundaryIs><LinearRing><coordinates>0,0 1,0 0,0</coordinates></LinearRing></outerBoundaryIs></Polygon>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromKML('<Polygon><innerBoundaryIs><LinearRing><coordinates>0,0 10,0 10,10 0,10 0,0</coordinates></LinearRing></innerBoundaryIs></Polygon>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromKML('<Placemark><Point><coordinates>1,2</coordinates></Point></Placemark>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromKML('<gml:Point><gml:pos>1 2</gml:pos></gml:Point>'); -- { serverError CANNOT_PARSE_TEXT }

-- The second part: ClickHouse only.

-- The names of ClickHouse
SELECT asGeoJSON('POINT(1 2)'), asGeoJSON('SRID=3857;POINT(1.25 2)', 1), asGeoJSON('SRID=4326;POINT(1 2)', 9, 3), asText(geometryFromGeoJSON('{"type":"LineString","coordinates":[[1,2],[3,4.5]]}'));

-- The types of the results
SELECT toTypeName(ST_AsGeoJSON('POINT(1 2)')), toTypeName(ST_AsGeoJSON(readWKT('POINT(1 2)'), 3)), toTypeName(ST_AsGeoJSON(CAST((1, 2) AS Point))), toTypeName(ST_AsGeoJSON(CAST((1, 2) AS Point), 3, 1)), toTypeName(ST_AsGeoJSON(CAST(NULL AS Nullable(String))));
SELECT toTypeName(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2]}')), toTypeName(ST_GeomFromGeoJSON(CAST('{"type":"Point","coordinates":[1,2]}' AS Nullable(String)))), toTypeName(ST_GeomFromGeoJSON(materialize('{"type":"Polygon","coordinates":[[[0,0],[10,0],[10,10],[0,10],[0,0]]]}')));

-- The geometry data types as arguments
SELECT ST_AsGeoJSON(CAST((1, 2) AS Point)), ST_AsGeoJSON(CAST([(0, 0), (1, 1)] AS LineString)), ST_AsGeoJSON(CAST([(0, 0), (1, 0), (1, 1)] AS Ring));
SELECT ST_AsGeoJSON(readWKTPolygon('POLYGON((0 0,10 0,10 10,0 10,0 0))')), ST_AsGeoJSON(readWKTMultiPoint('MULTIPOINT((1 2),(3 4))'), 0, 1);
SELECT ST_AsGeoJSON(readWKTMultiLineString('MULTILINESTRING((0 0,1 1),(2 2,3 3,4 2))')), ST_AsGeoJSON(readWKTMultiPolygon('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((20 20,30 20,30 30,20 20)))'), 1, 15);
SELECT ST_AsGeoJSON(readWKT('POINT(1.5 2.5)')), ST_AsGeoJSON(readWKT('LINESTRING(0 0,1 1)'), 2, 1), ST_AsGeoJSON(readWKT('POLYGON((0 0,10 0,10 10,0 10,0 0))'), 0);

-- An empty value of a geometry data type, and coordinates that are not finite
SELECT ST_AsGeoJSON(CAST([] AS LineString)), ST_AsGeoJSON(CAST((nan, nan) AS Point)), ST_AsGeoJSON(CAST([] AS LineString), 2, 1);
SELECT ST_AsGeoJSON(CAST([(inf, 1), (2, -inf), (nan, 3)] AS LineString));

-- Arguments that are not constant
SELECT ST_AsGeoJSON(arrayJoin(['POINT(1 2)', 'SRID=3857;LINESTRING(0 0,1 1)', 'POLYGON EMPTY', 'SRID=4326;MULTIPOINT(1 2,3 4)']));
SELECT ST_AsGeoJSON(arrayJoin(['POINT(1 2)', 'SRID=3857;LINESTRING(0 0,1 1)', 'POLYGON EMPTY', 'SRID=4326;MULTIPOINT(1 2,3 4)']), 1, 5);
SELECT ST_AsGeoJSON(g), ST_AsGeoJSON(g, 1, 1) FROM (SELECT arrayJoin(['POINT(1 2)', NULL, 'POINT EMPTY']) AS g);
SELECT ST_AsGeoJSON('SRID=3857;POINT(1.23456 -2.5)', number), ST_AsGeoJSON('SRID=3857;POINT(1.23456 -2.5)', number, number) FROM numbers(6);
SELECT ST_AsGeoJSON(CAST((number, number + 0.5) AS Point)), ST_AsGeoJSON(CAST([(number, 0), (0, number)] AS LineString), 0, 1) FROM numbers(3);
SELECT ST_AsGeoJSON(concat('SRID=', toString(number * 4326), ';POINT(', toString(number), ' 2)'), 9, 2) FROM numbers(2);
SELECT ST_AsText(ST_GeomFromGeoJSON(arrayJoin(['{"type":"Point","coordinates":[1,2]}', '{"type":"LineString","coordinates":[[1,2],[3,4.5]]}', '{"type":"MultiPolygon","coordinates":[]}', '{"type":"Polygon","coordinates":[[[0,0],[10,0],[10,10],[0,10],[0,0]]]}'])));
SELECT ST_AsText(ST_GeomFromGeoJSON(arrayJoin(['{"type":"Point","coordinates":[1,2]}', NULL, '{"type":"LineString","coordinates":[[1,2],[3,4.5]]}'])));
SELECT ST_AsText(ST_GeomFromGeoJSON(concat('{"type":"Point","coordinates":[', toString(number), ',', toString(number * 2), ']}'))) FROM numbers(3);
SELECT ST_AsGeoJSON(ST_GeomFromGeoJSON(ST_AsGeoJSON(g))) = ST_AsGeoJSON(g), ST_AsText(ST_GeomFromGeoJSON(ST_AsGeoJSON(g, 15, 7))) = ST_AsText(g) FROM (SELECT arrayJoin(['POINT(1 2)', 'POINT(-1.5 2.25)', 'POINT EMPTY', 'LINESTRING(0 0,1 1,2 0)', 'LINESTRING EMPTY', 'POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'POLYGON EMPTY', 'MULTIPOINT((1 2),(3 4))', 'MULTIPOINT EMPTY', 'MULTILINESTRING((0 0,1 1),(2 2,3 3,4 2))', 'MULTILINESTRING EMPTY', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'MULTIPOLYGON EMPTY']) AS g);

-- What differs from PostGIS: the geometry values have no Z and M coordinates and no SRID
SELECT ST_AsGeoJSON('POINT Z (1 2 3)'), ST_AsGeoJSON('LINESTRING M (1 2 3,4 5 6)', 9, 1);
SELECT ST_AsEWKT(ST_GeomFromGeoJSON('{"type":"Point","crs":{"type":"name","properties":{"name":"EPSG:3857"}},"coordinates":[1,2]}')), ST_AsGeoJSON(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2]}'), 9, 2), ST_AsGeoJSON(ST_SetSRID(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2]}'), 4326), 9, 2);

-- A line of one point and a ring that is not closed are written as they are
SELECT ST_AsGeoJSON('LINESTRING(1 2)'), ST_AsGeoJSON('POLYGON((0 0,1 0,1 1))', 9, 1);

-- The authority of the SRID is always EPSG, and any SRID is written
SELECT ST_AsGeoJSON('SRID=999999;POINT(1 2)'), ST_AsGeoJSON('SRID=900913;POINT(1 2)', 9, 4);

-- A point without coordinates in a MultiPoint, and a ring without points, are skipped
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"MultiPoint","coordinates":[[1,2],[],[3,4]]}')), ST_AsText(ST_GeomFromGeoJSON('{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,0]],[[]]]}'));

-- An integer that does not fit in 64 bits is read as it is written
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"Point","coordinates":[36893488147419103232,-36893488147419103232]}'));

-- A geometry collection cannot be held
SELECT ST_GeomFromGeoJSON('{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[1,2]}]}'); -- { serverError BAD_ARGUMENTS }
SELECT ST_GeomFromGeoJSON('{"type":"GeometryCollection","geometries":[]}'); -- { serverError BAD_ARGUMENTS }

-- The text must be JSON by its grammar
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2]} x'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2]}{"type":"Point","coordinates":[1,2]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2],}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2,]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{''type'':''Point'',''coordinates'':[1,2]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point",/* a comment */"coordinates":[1,2]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":[01,2]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1.,2]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":[.5,2]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":[+1,2]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":[NaN,Infinity]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2],"a":TRUE}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2],"a":"\t"}'); -- { serverError CANNOT_PARSE_TEXT }

-- Errors
SELECT ST_AsGeoJSON(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_AsGeoJSON('POINT(1 2)', 1, 2, 3); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_AsGeoJSON('POINT(1 2)', 'x'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_AsGeoJSON('POINT(1 2)', 1, 'x'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_AsGeoJSON(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_AsGeoJSON('{"type":"Point","coordinates":[1,2]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_AsGeoJSON('GEOMETRYCOLLECTION(POINT(1 2))'); -- { serverError BAD_ARGUMENTS }
SELECT ST_GeomFromGeoJSON(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_GeomFromGeoJSON('{"type":"Point","coordinates":[1,2]}', 4326); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_GeomFromGeoJSON(CAST((1, 2) AS Point)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_GeomFromGeoJSON(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_GeomFromGeoJSON('POINT(1 2)'); -- { serverError CANNOT_PARSE_TEXT }

-- The readers of GML and KML: the names of ClickHouse
SELECT asText(geometryFromGML('<gml:LineString><gml:posList>1 2 3 4.5</gml:posList></gml:LineString>')), asText(geometryFromGML('<gml:Point><gml:pos>1 2</gml:pos></gml:Point>', 4326)), asText(geometryFromKML('<LineString><coordinates>1,2 3,4.5</coordinates></LineString>'));

-- The types of the results
SELECT toTypeName(ST_GeomFromGML('<gml:Point><gml:pos>1 2</gml:pos></gml:Point>')), toTypeName(ST_GeomFromGML(CAST('<gml:Point><gml:pos>1 2</gml:pos></gml:Point>' AS Nullable(String)), 4326)), toTypeName(ST_GMLToSQL(materialize('<gml:LineString><gml:posList>1 2 3 4.5</gml:posList></gml:LineString>'))), toTypeName(ST_GeomFromKML('<Point><coordinates>1,2</coordinates></Point>')), toTypeName(ST_GeomFromKML(materialize('<LineString><coordinates>1,2 3,4.5</coordinates></LineString>')));

-- Arguments that are not constant, and NULL
SELECT ST_AsText(ST_GeomFromGML(arrayJoin(['<gml:Point><gml:pos>1 2</gml:pos></gml:Point>', '<gml:LineString><gml:posList>1 2 3 4.5</gml:posList></gml:LineString>', '<gml:MultiPolygon/>', '<gml:Polygon><gml:outerBoundaryIs><gml:LinearRing><gml:coordinates>0,0 10,0 10,10 0,10 0,0</gml:coordinates></gml:LinearRing></gml:outerBoundaryIs></gml:Polygon>'])));
SELECT ST_AsText(ST_GeomFromKML(arrayJoin(['<Point><coordinates>1,2</coordinates></Point>', '<LineString><coordinates>1,2 3,4.5</coordinates></LineString>', '<Polygon><outerBoundaryIs><LinearRing><coordinates>0,0 10,0 10,10 0,10 0,0</coordinates></LinearRing></outerBoundaryIs></Polygon>'])));
SELECT ST_AsText(ST_GeomFromGML(arrayJoin(['<gml:Point><gml:pos>1 2</gml:pos></gml:Point>', NULL, '<gml:LineString><gml:posList>1 2 3 4.5</gml:posList></gml:LineString>'])));
SELECT ST_AsText(ST_GeomFromKML(arrayJoin(['<Point><coordinates>1,2</coordinates></Point>', NULL, '<LineString><coordinates>1,2 3,4.5</coordinates></LineString>'])));
SELECT ST_AsText(ST_GeomFromGML(concat('<gml:Point><gml:pos>', toString(number), ' ', toString(number * 2), '</gml:pos></gml:Point>'), number)), ST_AsText(ST_GeomFromKML(concat('<Point><coordinates>', toString(number), ',', toString(number + 0.5), '</coordinates></Point>'))) FROM numbers(3);

-- What asGML and asKML write is read back, for the texts and for the geometry data types
SELECT ST_AsText(ST_GeomFromGML(ST_AsGML(g))) = ST_AsText(g), ST_AsText(ST_GeomFromGML(ST_AsGML(3, g, 17))) = ST_AsText(g), ST_AsText(ST_GeomFromKML(ST_AsKML(g))) = ST_AsText(g) FROM (SELECT arrayJoin(['POINT(1 2)', 'POINT(-1.5 2.25)', 'LINESTRING(0 0,1 1,2 0)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOINT((1 2),(3 4))', 'MULTILINESTRING((0 0,1 1),(2 2,3 3,4 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))']) AS g);
SELECT ST_AsText(ST_GeomFromGML(ST_AsGML(CAST((1.5, -2) AS Point)))), ST_AsText(ST_GeomFromKML(ST_AsKML(CAST([(0, 0), (1, 1)] AS LineString)))), ST_AsText(ST_GeomFromGML(ST_AsGML(3, readWKTPolygon('POLYGON((0 0,10 0,10 10,0 10,0 0))')))), ST_AsText(ST_GeomFromKML(ST_AsKML(readWKT('MULTIPOINT((1 2),(3 4))'))));

-- What differs from PostGIS: the result has no SRID, and srsName is not read (PostGIS swaps the coordinates for the third name, and raises an error for the fourth one)
SELECT ST_AsEWKT(ST_GeomFromGML('<gml:Point><gml:pos>1 2</gml:pos></gml:Point>', 4326)), ST_AsEWKT(ST_SetSRID(ST_GeomFromGML('<gml:Point><gml:pos>1 2</gml:pos></gml:Point>'), 4326)), ST_AsEWKT(ST_GeomFromKML('<Point><coordinates>1,2</coordinates></Point>'));
SELECT ST_AsEWKT(ST_GeomFromGML('<gml:Point srsName="EPSG:4326"><gml:pos>1 2</gml:pos></gml:Point>')), ST_AsEWKT(ST_GeomFromGML('<gml:Point srsName="http://www.opengis.net/gml/srs/epsg.xml#3857"><gml:pos>1 2</gml:pos></gml:Point>')), ST_AsEWKT(ST_GeomFromGML('<gml:Point srsName="urn:ogc:def:crs:EPSG::4326"><gml:pos>1 2</gml:pos></gml:Point>')), ST_AsEWKT(ST_GeomFromGML('<gml:Point srsName="unknown"><gml:pos>1 2</gml:pos></gml:Point>'));

-- The namespaces are not checked, and the Z coordinate is dropped
SELECT ST_AsText(ST_GeomFromGML('<a:Point xmlns:a="http://example.com/"><a:pos>1 2</a:pos></a:Point>')), ST_AsText(ST_GeomFromGML('<gml:LineString srsDimension="3"><gml:posList>1 2 3 4 5 6</gml:posList></gml:LineString>')), ST_AsText(ST_GeomFromKML('<LineString><coordinates>1,2,3 4,5,6</coordinates></LineString>'));

-- An empty point in a MultiPoint is skipped, and what is between the elements of pointMembers is skipped
SELECT ST_AsText(ST_GeomFromGML('<gml:MultiPoint><gml:pointMember><gml:Point/></gml:pointMember><gml:pointMember><gml:Point><gml:pos>1 2</gml:pos></gml:Point></gml:pointMember></gml:MultiPoint>')), ST_AsText(ST_GeomFromGML('<gml:MultiPoint><gml:pointMembers> <gml:Point><gml:pos>1 2</gml:pos></gml:Point> <!-- a comment --> </gml:pointMembers></gml:MultiPoint>'));

-- A geometry collection and a triangle cannot be held
SELECT ST_GeomFromGML('<gml:MultiGeometry><gml:geometryMember><gml:Point><gml:pos>1 2</gml:pos></gml:Point></gml:geometryMember></gml:MultiGeometry>'); -- { serverError BAD_ARGUMENTS }
SELECT ST_GeomFromGML('<gml:Triangle><gml:exterior><gml:LinearRing><gml:posList>0 0 1 0 1 1 0 0</gml:posList></gml:LinearRing></gml:exterior></gml:Triangle>'); -- { serverError BAD_ARGUMENTS }
SELECT ST_GeomFromKML('<MultiGeometry><Point><coordinates>1,2</coordinates></Point><LineString><coordinates>1,2 3,4.5</coordinates></LineString></MultiGeometry>'); -- { serverError BAD_ARGUMENTS }
SELECT ST_GeomFromKML('<MultiGeometry></MultiGeometry>'); -- { serverError BAD_ARGUMENTS }

-- A reference to another element, a document type declaration, and an encoding that changes the bytes of ASCII are not supported
SELECT ST_GeomFromGML('<gml:MultiPoint xmlns:xlink="http://www.w3.org/1999/xlink"><gml:pointMember><gml:Point gml:id="p"><gml:pos>1 2</gml:pos></gml:Point></gml:pointMember><gml:pointMember><gml:Point xlink:type="simple" xlink:href="#p"/></gml:pointMember></gml:MultiPoint>'); -- { serverError BAD_ARGUMENTS }
SELECT ST_GeomFromGML('<!DOCTYPE a><gml:Point><gml:pos>1 2</gml:pos></gml:Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromKML('<!DOCTYPE a><Point><coordinates>1,2</coordinates></Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('<?xml version="1.0" encoding="Shift_JIS"?><gml:Point><gml:pos>1 2</gml:pos></gml:Point>'); -- { serverError CANNOT_PARSE_TEXT }

-- Errors
SELECT ST_GeomFromGML(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_GeomFromGML('<gml:Point><gml:pos>1 2</gml:pos></gml:Point>', 4326, 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_GeomFromGML('<gml:Point><gml:pos>1 2</gml:pos></gml:Point>', 'x'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_GeomFromGML(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_GeomFromGML(CAST((1, 2) AS Point)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_GeomFromKML(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_GeomFromKML('<Point><coordinates>1,2</coordinates></Point>', 4326); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_GeomFromKML(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_GeomFromKML('<gml:Point><gml:pos>1 2</gml:pos></gml:Point>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML('{"type":"Point","coordinates":[1,2]}'); -- { serverError CANNOT_PARSE_TEXT }
