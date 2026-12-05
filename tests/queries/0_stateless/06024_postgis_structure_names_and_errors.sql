-- The functions of the structure family (the constructors, the accessors, the editors and the affine
-- transformations of geometries): the names of ClickHouse, the queries of ClickHouse only, the errors.
-- A continuation of the test `06001_postgis_structure`.

-- The names of ClickHouse: the reference is the result of the function of PostGIS that the name stands for.
SELECT asText(makePoint(1, 2)), asText(makeLine('POINT(1 2)', 'POINT(3 4)')), asText(lineFromMultiPoint('MULTIPOINT((1 2),(3 4))')), asText(makePolygon('LINESTRING(0 0,1 0,1 1,0 0)')), asText(makeEnvelope(0, 0, 1, 1)), asText(makeBox2D('POINT(0 0)', 'POINT(1 1)')), asText(geometryCollect('POINT(1 2)', 'POINT(3 4)')), asText(tileEnvelope(1, 0, 1, 'LINESTRING(0 0,8 8)')), asText(hexagonGridCell(2, 0, 0), 9), asText(squareGridCell(1, 0, 0)), length(hexagonGrid(1, 'POINT(0 0)')), length(squareGrid(1, 'POINT(0.5 0.5)'));
SELECT geometryType('POINT(1 2)'), geometryDimension('POINT(1 2)'), coordDim('POINT(1 2)'), nPoints('LINESTRING(0 0,1 1)'), numPoints('LINESTRING(0 0,1 1)'), numGeometries('MULTIPOINT((1 2),(3 4))'), asText(geometryN('MULTIPOINT((1 2),(3 4))', 2)), numInteriorRings('POLYGON((0 0,1 0,1 1,0 0))'), nRings('POLYGON((0 0,1 0,1 1,0 0))'), asText(startPoint('LINESTRING(0 0,1 1)')), asText(endPoint('LINESTRING(0 0,1 1)')), geometryIsEmpty('POINT(1 2)'), geometryIsClosed('LINESTRING(0 0,1 1)'), geometryIsCollection('MULTIPOINT((1 2))'), pointX('POINT(1 2)'), pointY('POINT(1 2)'), xMin('LINESTRING(0 0,1 1)'), xMax('LINESTRING(0 0,1 1)'), yMin('LINESTRING(0 0,1 1)'), yMax('LINESTRING(0 0,1 1)');
SELECT asText(envelope('LINESTRING(0 0,1 1)')), asText(boundingDiagonal('LINESTRING(0 0,1 1)')), asText(expandEnvelope('POINT(1 2)', 1)), asText(geometryPoints('LINESTRING(0 0,1 1)')), asText(boundary('LINESTRING(0 0,1 1)')), isPolygonCW('POLYGON((0 0,1 0,1 1,0 0))'), isPolygonCCW('POLYGON((0 0,1 0,1 1,0 0))'), geometrySummary('POINT(1 2)'), length(geometryDump('MULTIPOINT((1 2),(3 4))')), length(dumpPoints('LINESTRING(0 0,1 1)')), length(dumpRings('POLYGON((0 0,1 0,1 1,0 0))')), length(dumpSegments('LINESTRING(0 0,1 1,2 2)')), orderingEquals('POINT(1 2)', 'POINT(1 2)'), asText(force2D('POINT(1 2)'));
SELECT asText(addPoint('LINESTRING(0 0,1 1)', 'POINT(2 2)')), asText(removePoint('LINESTRING(0 0,1 1,2 2)', 0)), asText(setPoint('LINESTRING(0 0,1 1)', 0, 'POINT(2 2)')), asText(geometryReverse('LINESTRING(0 0,1 1)')), asText(forcePolygonCW('POLYGON((0 0,1 0,1 1,0 0))')), asText(forcePolygonCCW('POLYGON((0 0,1 1,1 0,0 0))')), asText(forceRHR('POLYGON((0 0,1 0,1 1,0 0))')), asText(geometryMulti('POINT(1 2)')), asText(collectionExtract('POINT(1 2)')), asText(collectionHomogenize('MULTIPOINT((1 2))')), asText(geometryNormalize('LINESTRING(1 1,0 0)')), asText(removeRepeatedPoints('LINESTRING(0 0,0 0,1 1)'));
SELECT asText(segmentizeCartesian('LINESTRING(0 0,2 0)', 1)), asText(snapToGrid('POINT(1.4 1.6)', 1)), asText(swapOrdinates('POINT(1 2)', 'xy')), asText(geometryScroll('LINESTRING(0 0,1 0,1 1,0 0)', 'POINT(1 0)')), asText(quantizeCoordinates('POINT(1.25 2.75)', 0)), asText(shiftLongitude('POINT(-10 0)')), asText(lineExtend('LINESTRING(0 0,3 4)', 5)), asText(removeSmallParts('LINESTRING(0 0,1 1)', 5, 5)), asText(geometryAffine('POINT(1 2)', 1, 0, 0, 1, 1, 1)), asText(geometryRotate('POINT(1 2)', pi() / 6, 5, 7), 9), asText(geometryScale('POINT(1 2)', 2, 2)), asText(geometryTranslate('POINT(1 2)', 1, 1)), asText(geometryTransScale('POINT(1 2)', 1, 1, 2, 2));

-- The queries of ClickHouse only: the types of the results, the rows without a result, the rings that are not closed, NULLs.
SELECT toTypeName(makePoint(1, 2)), makePoint(1, 2), toTypeName(ST_Point(1, CAST(2 AS Nullable(Float64)))), toTypeName(ST_MakePoint(1, NULL));
SELECT ST_Point(number, number + 0.5) FROM numbers(3);
SELECT toTypeName(ST_MakeLine('POINT(1 2)', 'POINT(3 4)')), toTypeName(ST_MakeLine(ST_GeomFromText('POINT(1 2)'), CAST((3, 4) AS Point)));
SELECT toTypeName(ST_MakeLine(CAST([] AS Array(String)))), ST_AsText(ST_MakeLine(CAST([] AS Array(String))));
SELECT toTypeName(ST_MakePolygon('LINESTRING(0 0,10 0,10 10,0 0)')), toTypeName(ST_MakePolygon('LINESTRING(0 0,10 0,10 10,0 0)', ['LINESTRING(2 1,8 1,8 7,2 1)']));
SELECT toTypeName(ST_MakeEnvelope(0, 0, 10, 5)), ST_MakeEnvelope(0, 0, 10, 5), toTypeName(ST_MakeEnvelope(0, 0, 10, 5, 4326)), toTypeName(ST_MakeEnvelope(0, 0, 10, NULL));
SELECT toTypeName(ST_MakeBox2D(CAST((0, 0) AS Point), CAST((10, 5) AS Point))), ST_AsText(ST_MakeBox2D(CAST((0, 0) AS Point), CAST((10, 5) AS Point)));
SELECT toTypeName(ST_Collect(CAST((1, 2) AS Point), CAST((3, 4) AS Point))), ST_AsText(ST_Collect(CAST((1, 2) AS Point), CAST((3, 4) AS Point)));
SELECT ST_AsText(ST_Collect(CAST([(0, 0), (10, 0), (10, 10), (0, 0)] AS Ring), CAST([[(5, 5), (6, 5), (6, 6), (5, 5)]] AS Polygon)));
SELECT ST_AsText(ST_Collect([CAST((1, 2) AS Point), CAST((3, 4) AS Point)])), ST_AsText(ST_Collect(CAST([] AS Array(String))));
SELECT ST_AsText(ST_Collect(NULL, 'POINT(1 2)')), ST_AsText(ST_Collect('POINT(1 2)', CAST(NULL AS Nullable(String))));
WITH ST_Collect('POINT EMPTY', 'POINT(1 1)') AS g SELECT ST_AsText(g), ST_NPoints(g), ST_NumGeometries(g), ST_IsEmpty(g);
WITH ST_Collect('POINT(1 1)', 'POINT EMPTY') AS g SELECT ST_AsText(g), ST_NPoints(g), ST_NumGeometries(g), ST_IsEmpty(g);
WITH ST_Collect('POINT EMPTY', 'POINT EMPTY') AS g SELECT ST_AsText(g), ST_NPoints(g), ST_NumGeometries(g), ST_IsEmpty(g);
WITH ST_Collect(['POINT EMPTY', 'POINT(1 1)', 'POINT EMPTY', 'POINT(2 2)']) AS g SELECT ST_AsText(g), ST_NPoints(g), ST_NumGeometries(g), ST_IsEmpty(g);
WITH ST_Collect(['POINT EMPTY', 'POINT EMPTY']) AS g SELECT ST_AsText(g), ST_NPoints(g), ST_NumGeometries(g), ST_IsEmpty(g);
WITH ST_Collect(CAST((nan, nan) AS Point), CAST((1, 1) AS Point)) AS g SELECT toTypeName(g), ST_AsText(g), ST_NPoints(g), ST_IsEmpty(g);
WITH ST_Collect(materialize('POINT EMPTY'), materialize('POINT(1 1)')) AS g SELECT ST_AsText(g), ST_NPoints(g), ST_IsEmpty(g), ST_AsText(ST_CollectionHomogenize(g)), ST_AsText(ST_Points(g));
WITH ST_Collect('POLYGON EMPTY', 'POLYGON EMPTY') AS g SELECT ST_AsText(g), ST_NPoints(g), ST_NumGeometries(g), ST_IsEmpty(g);
WITH ST_Collect('LINESTRING EMPTY', 'LINESTRING EMPTY') AS g SELECT ST_AsText(g), ST_NPoints(g), ST_NumGeometries(g), ST_IsEmpty(g);
SELECT ST_AsText(ST_Collect(['LINESTRING EMPTY', 'LINESTRING EMPTY', 'LINESTRING EMPTY'])), ST_AsText(ST_Collect(['POLYGON EMPTY']));
SELECT toTypeName(ST_TileEnvelope(2, 1, 1)), toTypeName(ST_TileEnvelope(2, 1, 1, 0.1)), toTypeName(ST_TileEnvelope(2, 1, 1, CAST([(0, 0), (100, 100)] AS LineString))), toTypeName(ST_TileEnvelope(2, 1, 1, 'LINESTRING(0 0,100 100)')), toTypeName(ST_TileEnvelope(2, 1, 1, CAST([(0, 0), (100, 100)] AS LineString), 0.1));
SELECT ST_TileEnvelope(2, 1, 3, CAST([(0, 0), (100, 100)] AS LineString));
SELECT toTypeName(ST_Hexagon(1, 0, 0)), toTypeName(ST_Hexagon(1, 0, 0, CAST((1, 2) AS Point))), toTypeName(ST_Hexagon(1, 0, 0, 'POINT(1 2)')), toTypeName(ST_Square(1, 0, 0)), toTypeName(ST_Square(1, 0, 0, CAST((1, 2) AS Point))), toTypeName(ST_Square(1, 0, 0, 'POINT(1 2)'));
SELECT ST_Square(2, 1, -1), ST_Square(2, 1, -1, CAST((10, 20) AS Point));
SELECT toTypeName(ST_SquareGrid(5, 'POINT(1 1)')), toTypeName(ST_HexagonGrid(5, CAST((1, 1) AS Point))), toTypeName(ST_SquareGrid(5, NULL)), ST_SquareGrid(5, NULL);
SELECT ST_SquareGrid(5, CAST((1, 1) AS Point));
SELECT toTypeName(ST_Dump('POINT(1 2)')), toTypeName(ST_Dump(CAST((1, 2) AS Point))), toTypeName(ST_DumpPoints('POINT(1 2)')), toTypeName(ST_DumpRings(CAST([[(0, 0), (10, 0), (10, 10), (0, 0)]] AS Polygon))), toTypeName(ST_DumpSegments('POINT(1 2)')), toTypeName(ST_Dump(NULL));
SELECT ST_DumpPoints(CAST([(0, 0), (3, 4), (6, 0)] AS LineString)), ST_DumpPoints('MULTIPOINT((1 2),(3 4))'), ST_DumpPoints(NULL);
SELECT ST_DumpSegments(CAST([(0, 0), (3, 4), (6, 0)] AS LineString)), ST_DumpRings(CAST([(0, 0), (10, 0), (10, 10), (0, 0)] AS Ring));
SELECT arrayMap(g -> ST_AsText(g), ST_Dump(CAST([[(0, 0), (1, 1)], [(2, 2), (3, 3)]] AS MultiLineString)));
SELECT toTypeName(ST_Multi(CAST((1, 2) AS Point))), ST_AsText(ST_Multi(CAST((1, 2) AS Point))), ST_AsText(ST_Multi(CAST([(0, 0), (1, 1)] AS LineString))), ST_AsText(ST_Multi(CAST([(0, 0), (10, 0), (10, 10), (0, 0)] AS Ring))), ST_AsText(ST_Multi(CAST([[(0, 0), (10, 0), (10, 10), (0, 0)]] AS Polygon))), ST_AsText(ST_Multi(CAST([(1, 2), (3, 4)] AS MultiPoint))), ST_AsText(ST_Multi(CAST([] AS LineString)));
SELECT ST_AsText(ST_CollectionExtract('MULTIPOINT EMPTY')), ST_AsText(ST_CollectionExtract('MULTILINESTRING(EMPTY,EMPTY)')), ST_AsText(ST_CollectionExtract('MULTIPOLYGON EMPTY', 3)), ST_AsText(ST_CollectionExtract('MULTIPOLYGON EMPTY', 1));
SELECT toTypeName(ST_CollectionHomogenize(CAST([(1, 2)] AS MultiPoint))), ST_AsText(ST_CollectionHomogenize(CAST([(1, 2)] AS MultiPoint))), ST_AsText(ST_CollectionHomogenize(CAST([(1, 2), (3, 4)] AS MultiPoint))), ST_AsText(ST_CollectionHomogenize(CAST([(0, 0), (10, 0), (10, 10), (0, 0)] AS Ring)));
SELECT toTypeName(ST_SnapToGrid(CAST([(1.1, 2.2), (1.3, 2.4)] AS LineString), 1)), ST_AsText(ST_SnapToGrid(CAST([(1.1, 2.2), (1.3, 2.4)] AS LineString), 1)), ST_AsText(ST_SnapToGrid(CAST([(1, 1), (1.2, 1), (1.2, 1.2), (1, 1)] AS Ring), 1)), ST_AsText(ST_SnapToGrid(CAST([[(1, 1), (1.2, 1), (1.2, 1.2), (1, 1)]] AS Polygon), 1));
SELECT toTypeName(ST_SnapToGrid(CAST([(0, 0), (3, 4)] AS LineString), 'POINT(1 1)', 4, 4, 0, 0));
SELECT toTypeName(ST_RemoveSmallParts(CAST([(0, 0), (1, 1)] AS LineString), 5, 5)), ST_AsText(ST_RemoveSmallParts(CAST([(0, 0), (1, 1)] AS LineString), 5, 5)), ST_AsText(ST_RemoveSmallParts(CAST([(0, 0), (1, 0), (1, 1), (0, 0)] AS Ring), 5, 5)), ST_AsText(ST_RemoveSmallParts(CAST([[(0, 0), (1, 0), (1, 1), (0, 0)]] AS Polygon), 5, 5));
SELECT toTypeName(ST_Rotate(CAST([(1, 1), (2, 3)] AS LineString), 1, 'POINT(1 1)')), toTypeName(ST_Rotate(CAST([(1, 1), (2, 3)] AS LineString), 1, CAST((nan, nan) AS Point))), ST_AsText(ST_Rotate(CAST([(1, 1), (2, 3)] AS LineString), 1, CAST((nan, nan) AS Point))), ST_AsText(ST_Rotate(CAST([(1, 1), (2, 3)] AS LineString), 1, 'POINT EMPTY'));
SELECT toTypeName(ST_Scale(CAST([(1, 2), (3, 4)] AS LineString), 'POINT(2 0.5)')), toTypeName(ST_Scale(CAST([(1, 2), (3, 4)] AS LineString), CAST((2, 2) AS Point), 'POINT(1 2)'));
SELECT toTypeName(ST_GeometryType(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_GeometryType('LINESTRING(0 0,1 1)')), toTypeName(ST_GeometryType(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_GeometryType(NULL));
SELECT toTypeName(ST_Dimension(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_Dimension('LINESTRING(0 0,1 1)')), toTypeName(ST_Dimension(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_Dimension(NULL));
SELECT toTypeName(ST_CoordDim(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_CoordDim('LINESTRING(0 0,1 1)')), toTypeName(ST_CoordDim(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_CoordDim(NULL));
SELECT toTypeName(ST_NDims(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_NDims('LINESTRING(0 0,1 1)')), toTypeName(ST_NDims(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_NDims(NULL));
SELECT toTypeName(ST_NPoints(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_NPoints('LINESTRING(0 0,1 1)')), toTypeName(ST_NPoints(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_NPoints(NULL));
SELECT toTypeName(ST_NumPoints(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_NumPoints('LINESTRING(0 0,1 1)')), toTypeName(ST_NumPoints(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_NumPoints(NULL));
SELECT toTypeName(ST_NumGeometries(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_NumGeometries('LINESTRING(0 0,1 1)')), toTypeName(ST_NumGeometries(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_NumGeometries(NULL));
SELECT toTypeName(ST_NRings(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_NRings('LINESTRING(0 0,1 1)')), toTypeName(ST_NRings(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_NRings(NULL));
SELECT toTypeName(ST_IsEmpty(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_IsEmpty('LINESTRING(0 0,1 1)')), toTypeName(ST_IsEmpty(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_IsEmpty(NULL));
SELECT toTypeName(ST_IsClosed(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_IsClosed('LINESTRING(0 0,1 1)')), toTypeName(ST_IsClosed(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_IsClosed(NULL));
SELECT toTypeName(ST_IsCollection(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_IsCollection('LINESTRING(0 0,1 1)')), toTypeName(ST_IsCollection(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_IsCollection(NULL));
SELECT toTypeName(ST_IsPolygonCW(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_IsPolygonCW('LINESTRING(0 0,1 1)')), toTypeName(ST_IsPolygonCW(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_IsPolygonCW(NULL));
SELECT toTypeName(ST_IsPolygonCCW(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_IsPolygonCCW('LINESTRING(0 0,1 1)')), toTypeName(ST_IsPolygonCCW(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_IsPolygonCCW(NULL));
SELECT toTypeName(ST_XMin(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_XMin('LINESTRING(0 0,1 1)')), toTypeName(ST_XMin(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_XMin(NULL));
SELECT toTypeName(ST_XMax(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_XMax('LINESTRING(0 0,1 1)')), toTypeName(ST_XMax(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_XMax(NULL));
SELECT toTypeName(ST_YMin(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_YMin('LINESTRING(0 0,1 1)')), toTypeName(ST_YMin(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_YMin(NULL));
SELECT toTypeName(ST_YMax(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_YMax('LINESTRING(0 0,1 1)')), toTypeName(ST_YMax(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_YMax(NULL));
SELECT toTypeName(ST_Summary(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_Summary('LINESTRING(0 0,1 1)')), toTypeName(ST_Summary(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_Summary(NULL));
SELECT toTypeName(ST_NumInteriorRings(CAST([[(0, 0), (10, 0), (10, 10), (0, 0)]] AS Polygon))), toTypeName(ST_NumInteriorRing('POLYGON((0 0,10 0,10 10,0 0))')), toTypeName(ST_X(CAST((1, 2) AS Point))), toTypeName(ST_Y('POINT(1 2)')), toTypeName(ST_OrderingEquals(CAST((1, 2) AS Point), CAST((1, 2) AS Point))), toTypeName(ST_OrderingEquals(CAST((1, 2) AS Point), 'POINT(1 2)'));
SELECT toTypeName(ST_StartPoint('LINESTRING(0 0,1 1)')), toTypeName(ST_EndPoint(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_Points('LINESTRING(0 0,1 1)')), toTypeName(ST_BoundingDiagonal('LINESTRING(0 0,1 1)')), toTypeName(ST_Expand('LINESTRING(0 0,1 1)', 1)), toTypeName(ST_Envelope('LINESTRING(0 0,1 1)')), toTypeName(ST_Force2D('LINESTRING(0 0,1 1)')), toTypeName(ST_Reverse(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_Translate(CAST([(0, 0), (1, 1)] AS LineString), CAST(1 AS Nullable(Float64)), 1)), toTypeName(ST_Reverse(CAST('LINESTRING(0 0,1 1)' AS Nullable(String))));
SELECT ST_X(CAST((nan, nan) AS Point)), ST_Y(CAST((nan, nan) AS Point)), ST_XMin(CAST([] AS LineString)), ST_YMax(CAST([] AS Polygon)), ST_NumInteriorRings(CAST([] AS Polygon)), ST_NumPoints(CAST([] AS LineString)), ST_NPoints(CAST((nan, nan) AS Point)), ST_IsEmpty(CAST((nan, nan) AS Point)), ST_IsEmpty(CAST((1, nan) AS Point)), ST_IsClosed(CAST([] AS LineString));
SELECT ST_StartPoint(CAST([] AS LineString)), ST_EndPoint(CAST([] AS LineString)), ST_AsText(ST_StartPoint(CAST([] AS Polygon))), ST_AsText(ST_GeometryN(CAST((1, 2) AS Point), 2)), ST_AsText(ST_BoundingDiagonal(CAST([] AS Polygon))), ST_AsText(ST_Expand(CAST((nan, nan) AS Point), 1)), ST_AsText(ST_Points(CAST([] AS Ring))), ST_AsText(ST_Envelope(CAST([] AS MultiPolygon))), ST_AsText(ST_Boundary(CAST((1, 2) AS Point)));
SELECT ST_NumPoints('POINT(1 2)'), ST_NumInteriorRings('LINESTRING(0 0,1 1)'), ST_AsText(ST_EndPoint('POLYGON((0 0,1 0,1 1,0 0))')), ST_NumPoints(ST_GeomFromText('MULTIPOINT((1 2))')), ST_AsText(ST_EndPoint(materialize('POINT(1 2)')));
SELECT ST_NPoints(CAST([(0, 0), (10, 0), (10, 10)] AS Ring)), ST_NPoints(CAST([(0, 0), (10, 0), (10, 10), (0, 0)] AS Ring)), ST_NPoints(CAST([[(0, 0), (10, 0), (10, 10)], [(1, 1), (2, 1), (2, 2)]] AS Polygon));
SELECT ST_Reverse(CAST([(0, 0), (10, 0), (10, 10)] AS Ring)), ST_Translate(CAST([[(0, 0), (10, 0), (10, 10)]] AS Polygon), 1, 2), ST_Points(CAST([(0, 0), (10, 0), (10, 10)] AS Ring)), ST_DumpPoints(CAST([(0, 0), (10, 0), (10, 10)] AS Ring));
SELECT ST_Segmentize(CAST([(0, 0), (10, 0), (10, 10)] AS Ring), 20), ST_RemoveRepeatedPoints(CAST([[(0, 0), (10, 0), (10, 0), (10, 10)]] AS Polygon)), ST_DumpSegments(CAST([(0, 0), (10, 0), (10, 10)] AS Ring));
SELECT ST_NPoints(CAST([(nan, 0), (1, inf)] AS LineString)), ST_GeometryType(CAST([(nan, 0), (1, inf)] AS LineString)), ST_Reverse(CAST([(nan, 0), (1, inf)] AS LineString)), ST_Points(CAST([(nan, 0), (1, inf)] AS LineString));

-- The errors.
SELECT ST_MakePoint(1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_MakePoint(1, 2, 3); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_MakePoint('1', 2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_MakeLine('POLYGON((0 0,1 0,1 1,0 0))', 'POINT(1 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakeLine('POINT(1 2)', 'MULTIPOINT((1 2),(3 4))'); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakeLine('POINT(1 2)'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_MakeLine([1, 2]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_LineFromMultiPoint('POINT(1 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_LineFromMultiPoint('LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakePolygon('LINESTRING(0 0,10 0,10 10,5 5)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakePolygon('LINESTRING(0 0,10 0,0 0)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakePolygon('POINT(1 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakePolygon('LINESTRING(0 0,10 0,10 10,0 0)', ['LINESTRING(2 1,8 1,8 7,2 2)']); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakePolygon('LINESTRING(0 0,10 0,10 10,0 0)', 1.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_MakeEnvelope(0, 0, 10); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_MakeEnvelope(0, 0, 10, 5, 1.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_MakeBox2D('POINT EMPTY', 'POINT(1 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakeBox2D('POINT(1 2)', 'LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Collect('POINT(1 2)', 'LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Collect('MULTIPOINT((1 2))', 'POINT(1 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Collect(['MULTIPOINT((1 2))']); -- { serverError BAD_ARGUMENTS }
SELECT ST_TileEnvelope(32, 0, 0); -- { serverError BAD_ARGUMENTS }
SELECT ST_TileEnvelope(-1, 0, 0); -- { serverError BAD_ARGUMENTS }
SELECT ST_TileEnvelope(2, 4, 0); -- { serverError BAD_ARGUMENTS }
SELECT ST_TileEnvelope(2, 0, -1); -- { serverError BAD_ARGUMENTS }
SELECT ST_TileEnvelope(2, 0, 0, -0.75); -- { serverError BAD_ARGUMENTS }
SELECT ST_TileEnvelope(2, 0, 0, 'POINT(1 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_TileEnvelope(2, 0, 0, 'POLYGON EMPTY'); -- { serverError BAD_ARGUMENTS }
SELECT ST_TileEnvelope(2.5, 0, 0); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_Hexagon(1, 0, 0, 'LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Square(1, 0, 0, 'POINT EMPTY'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Square(1, 0.5, 0); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_SquareGrid(0.001, 'LINESTRING(0 0,1000 1000)'); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT ST_HexagonGrid(0.001, 'LINESTRING(0 0,1000 1000)'); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT ST_SquareGrid(inf, 'POINT(1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_X('LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Y('MULTIPOINT((1 2))'); -- { serverError BAD_ARGUMENTS }
SELECT ST_X(CAST([(0, 0), (1, 1)] AS LineString)); -- { serverError BAD_ARGUMENTS }
SELECT ST_DumpRings('LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_DumpRings('MULTIPOLYGON(((0 0,10 0,10 10,0 0)))'); -- { serverError BAD_ARGUMENTS }
SELECT ST_AddPoint('POINT(1 2)', 'POINT(1 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_AddPoint('LINESTRING(0 0,3 4)', 'LINESTRING(0 0,3 4)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_AddPoint('LINESTRING(0 0,3 4)', 'POINT(1 2)', 3); -- { serverError BAD_ARGUMENTS }
SELECT ST_AddPoint('LINESTRING(0 0,3 4)', 'POINT(1 2)', -2); -- { serverError BAD_ARGUMENTS }
SELECT ST_AddPoint(CAST([[(0, 0), (10, 0), (10, 10), (0, 0)]] AS Polygon), CAST((1, 2) AS Point)); -- { serverError BAD_ARGUMENTS }
SELECT ST_AddPoint('LINESTRING(0 0,3 4)', 'POINT(1 2)', 1.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_RemovePoint('LINESTRING(0 0,3 4,6 0)', 3); -- { serverError BAD_ARGUMENTS }
SELECT ST_RemovePoint('LINESTRING(0 0,3 4,6 0)', -1); -- { serverError BAD_ARGUMENTS }
SELECT ST_RemovePoint('LINESTRING(0 0,3 4)', 0); -- { serverError BAD_ARGUMENTS }
SELECT ST_RemovePoint('POINT(1 2)', 0); -- { serverError BAD_ARGUMENTS }
SELECT ST_SetPoint('LINESTRING(0 0,3 4,6 0)', 3, 'POINT(1 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_SetPoint('LINESTRING(0 0,3 4,6 0)', -4, 'POINT(1 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_SetPoint('LINESTRING(0 0,3 4,6 0)', 0, 'POINT EMPTY'); -- { serverError BAD_ARGUMENTS }
SELECT ST_SetPoint('LINESTRING(0 0,3 4,6 0)', 0, 'LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_SetPoint('POINT(1 2)', 0, 'POINT(1 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_CollectionExtract('POINT(1 2)', 4); -- { serverError BAD_ARGUMENTS }
SELECT ST_CollectionExtract('POINT(1 2)', -1); -- { serverError BAD_ARGUMENTS }
SELECT ST_Segmentize('LINESTRING(0 0,12 0)', 0); -- { serverError BAD_ARGUMENTS }
SELECT ST_Segmentize('LINESTRING(0 0,12 0)', -1); -- { serverError BAD_ARGUMENTS }
SELECT ST_Segmentize('LINESTRING EMPTY', 0); -- { serverError BAD_ARGUMENTS }
SELECT ST_Segmentize('LINESTRING(0 0,1e9 0)', 1); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT ST_SnapToGrid('LINESTRING(0 0,3 4)', 'LINESTRING(0 0,1 1)', 1, 1, 1, 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_SnapToGrid('LINESTRING(0 0,3 4)', 'POINT EMPTY', 1, 1, 1, 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_SnapToGrid('LINESTRING(0 0,3 4)', 1, 1, 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_SnapToGrid('LINESTRING(0 0,3 4)', 'a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_SwapOrdinates('LINESTRING(1 2,3 4)', 'xz'); -- { serverError BAD_ARGUMENTS }
SELECT ST_SwapOrdinates('LINESTRING(1 2,3 4)', 'x'); -- { serverError BAD_ARGUMENTS }
SELECT ST_SwapOrdinates('LINESTRING(1 2,3 4)', 'xyz'); -- { serverError BAD_ARGUMENTS }
SELECT ST_SwapOrdinates('LINESTRING(1 2,3 4)', 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_Scroll('LINESTRING(0 0,10 0,10 10)', 'POINT(10 10)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Scroll('LINESTRING(0 0,10 0,10 10,0 0)', 'POINT(5 5)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Scroll('LINESTRING(0 0,10 0,10 10,0 0)', 'POINT EMPTY'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Scroll('LINESTRING(0 0,10 0,10 10,0 0)', 'LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Scroll('POLYGON((0 0,10 0,10 10,0 0))', 'POINT(10 10)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Scroll('LINESTRING EMPTY', 'POINT(10 10)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_QuantizeCoordinates('POINT(1 2)', 1.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_LineExtend('LINESTRING(0 0,3 4)', -1); -- { serverError BAD_ARGUMENTS }
SELECT ST_LineExtend('LINESTRING(0 0,3 4)', 1, -1); -- { serverError BAD_ARGUMENTS }
SELECT ST_LineExtend('POINT(1 2)', 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_LineExtend('MULTILINESTRING((0 0,3 4))', 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_Affine('LINESTRING(1 2,3 4)', 1, 0, 0, 1, 0); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_Affine('LINESTRING(1 2,3 4)', 1, 0, 0, 1, 0, 'a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_Rotate('LINESTRING(1 1,2 3)', 1, 'LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Rotate('LINESTRING(1 1,2 3)', 1, 2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_Scale('LINESTRING(1 2,3 4)', 'LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Scale('LINESTRING(1 2,3 4)', 'POINT EMPTY'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Scale('LINESTRING(1 2,3 4)', 2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_XMin(CAST([(nan, 0), (1, 1)] AS LineString)); -- { serverError BAD_ARGUMENTS }
SELECT ST_Envelope(CAST([(inf, 0), (1, 1)] AS LineString)); -- { serverError BAD_ARGUMENTS }
SELECT ST_Translate(CAST([(nan, 0), (1, 1)] AS LineString), 1, 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_Normalize(CAST([(nan, 0), (1, 1)] AS LineString)); -- { serverError BAD_ARGUMENTS }
SELECT ST_SnapToGrid(CAST([(0, 0), (1, -inf)] AS LineString), 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_IsPolygonCW(CAST([[(0, 0), (nan, 0), (1, 1), (0, 0)]] AS Polygon)); -- { serverError BAD_ARGUMENTS }
SELECT ST_NumPoints(CAST((1, 2) AS Point)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_NumPoints(CAST([[(0, 0), (10, 0), (10, 10), (0, 0)]] AS Polygon)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_EndPoint(CAST([(1, 2)] AS MultiPoint)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_NumInteriorRings(CAST([(0, 0), (1, 1)] AS LineString)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_NumInteriorRings(CAST([[[(0, 0), (10, 0), (10, 10), (0, 0)]]] AS MultiPolygon)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_NPoints(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_NPoints('POINT(1 2)', 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_NPoints(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_NPoints('not a geometry'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_Reverse('GEOMETRYCOLLECTION(POINT(1 2))'); -- { serverError BAD_ARGUMENTS }
SELECT ST_GeometryN('MULTIPOINT((1 2))', 1.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_BoundingDiagonal('POINT(1 2)', 'true'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_Expand('POINT(1 2)'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_Translate('POINT(1 2)', 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_OrderingEquals('POINT(1 2)'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
