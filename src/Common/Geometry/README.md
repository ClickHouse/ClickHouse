# Geometry kernel

The planar and spherical geometry behind the geometry functions of ClickHouse (`polygonsUnionCartesian`,
`polygonsIntersectSpherical`, `polygonAreaCartesian`, `pointInPolygon`, `readWKTPolygon`, `geometryLength`, and so on),
polygon dictionaries, the `MVT` functions and the index analysis of `pointInPolygon`.

It has two parts with different contracts. The first one, described here, replaces Boost.Geometry; the second one is
[the functionality of PostGIS](#the-functionality-of-postgis).

The first part gives the same results as Boost.Geometry: the same numbers bit by bit, the same rings in the same order
starting from the same points, the same exceptions. The algorithms are the ones of Boost.Geometry 1.90, written anew
for the data that ClickHouse has:

- a geometry is a view of points that already lie in memory (`GeometryView` in `Types.h`), not a tree of containers;
- there is one point type, and the coordinate system is an argument of an algorithm (`Cartesian`, `Spherical`,
  `Geographic`), not a property of the point;
- intermediate data is in flat arrays that are reused between calls and have inline storage for small inputs;
- on the sphere, the sines and cosines of a point are calculated once per call (`SphericalTrig.h`).

## Layout {#layout}

| Files | What |
|---|---|
| `Types.h`, `Math.h`, `Side.h`, `Predicates.h`, `SphericalTrig.h` | Points, geometries and views; the tolerant comparisons; the side of a point relative to a segment. |
| `Measures.h`, `Envelope.h`, `ConvexHull.h` | Area, perimeter, length, correction of rings; bounding boxes; the convex hull. |
| `Overlay.h` and `Turns.h`, `Enrich.h`, `Traverse.h`, `RingAssembly.h` | Union, intersection, difference and symmetric difference of polygons, and their stages: the turns (where the boundaries meet), their enrichment, the traversal of the boundaries and the assembly of the rings. |
| `Relate.h`, `RelateAreal.h`, `Distance.h`, `PointInGeometry.h`, `Validity.h` | `intersects`, `within`, `coveredBy`, `equals`, `distance`, a point in a geometry, the validity check. |
| `BoxIndex.h`, `BoxPredicates.h`, `ClipLines.h` | A packed index of boxes; a box against a geometry; clipping of lines by a box. |
| `WKT.h`, `SVG.h` | Reading of Well-Known Text; writing of SVG. |
| `Float32Types.h`, `Float32Polygon.h` | Points and polygons in single precision, and the point-in-polygon test, the area and the correction of rings for them, with the tolerances of single precision: for the polygon dictionaries, which keep their points in `Float32`. |
| `SortLikeStd.h` | Sorting that gives what `std::sort` gives, safely for comparisons that are not orderings. |

## Results depend on `std::sort` {#results-depend-on-std-sort}

Boost.Geometry sorts turns and the edges that meet in one point with `std::sort` and comparisons that have ties
(and, for invalid polygons, are not even orderings). The order of the rings in a result follows from the order
in which the equivalent elements come out, so it depends on the algorithm of `std::sort`. The kernel calls `std::sort`
in the same places with the same comparisons, and therefore gives the result of Boost.Geometry built with the same
standard library. Where the comparison is not an ordering of a long range, the behaviour of `std::sort` is undefined
(the hardened libc++ terminates the program). The kernel then runs the same algorithm with checked access:
it gives what the unchecked `std::sort` gives if that stays inside the array, and a deterministic order of its own
otherwise. See `SortLikeStd.h`.

## The functionality of PostGIS {#the-functionality-of-postgis}

The second part of the kernel is behind the functions that are compatible with PostGIS
(`src/Functions/geometryFunctions*.cpp` registers every function with a ClickHouse name and with the name of PostGIS
as an alias: `intersectsCartesian` and `ST_Intersects`). Its contract is not Boost.Geometry but the behaviour of
PostGIS 3.7 (with GEOS 3.15 and PROJ 9.9): the results of the same queries on both systems were compared, for corpora
of hand-made and random geometries. The code of GEOS and of PostGIS was not read (they are distributed under LGPL and
GPL); the algorithms follow JTS, PROJ, GeographicLib and the literature, see
[Origin and licenses](#origin-and-licenses).

What is different from the first part:

- a result whose type depends on the data is a `Geometry` (`Geometry.h`): a geometry of any type in flat arrays of
  points, of the ends of the parts and of the ends of the polygons;
- there is no collection of geometries of different types, there are no Z and M coordinates, and a geometry has no
  spatial reference identifier;
- the topological relations are exact: the side of a point relative to a segment is calculated without a rounding
  error (`sideExact` in `Predicates.h`), where the first part compares with tolerances, as Boost.Geometry does;
- the results do not depend on the standard library: the comparisons that are given to `std::sort` are total orders;
- an operation that is repeated for many rows keeps its memory in an object that the caller reuses, and has a prepared
  form for an argument that is constant;
- a call that can run for a long time stops when the query is cancelled or its time limit is exceeded: the loops
  whose length is not linear in the size of the input and the passes over all elements of the working data of
  an operation call `checkInterrupt` (`Interrupt.h`) with the amount of the work as the number of steps; once in
  many steps it looks at the query and throws the exception of the cancellation. A loop over a large array whose
  step is a few instructions calls `checkInterruptAtStep`, which counts nothing. A search in a tree of boxes
  counts the nodes that it opens: a search that cannot leave anything out goes through the whole tree (all elements
  are as near as the nearest one; the ray of a point crosses the boxes of all the teeth of a star; the box of
  a long thin triangle has most of the vertices inside), and a loop of such searches is quadratic. A test of
  an element against a part of a geometry is a step even when the part is far and is left out by its box:
  a geometry can have a hundred thousand parts, and every point of the other geometry goes through them.
  The working data of millions of elements is sorted by `interruptibleSort` (`InterruptibleSort.h`), not by `std::sort` with a call in the comparison, which
  costs a noticeable part of the sort (only the stable sorts of the boxes in `sortTileRecursiveOrder`, a small part
  of the operations that use them, have the call in the comparison). A geometry of millions of points is where
  it matters: no stretch of an operation longer than a part of a second should be left without a call.
  The readers of the formats count their steps as well: an argument can be a string of hundreds of megabytes, and
  a few bytes of it can be an element without points (an empty member, a comma, a character of a GeoHash).
  A step of a reader is an element of what it reads: a point, a member, a number, a tag, an array of JSON.
  A call at every character would cost the readers of the texts a tenth of their instructions and more, so
  one token (the digits of a number, a string, the text of an element of XML, the digits of hexadecimal WKB),
  which can be megabytes too, is gone through in passes without a call, and `checkInterruptAfterPass` looks at
  the query between the passes. Only a character of a GeoHash is a step: it halves the box five times.
  What is left without a call is one linear pass over one token, a part of a second for hundreds of megabytes,
  and the allocation of a result of the same size. A message of an error
  quotes at most the beginning of an argument (`excerptForMessage` in `MessageExcerpt.h`): a message of
  a hundred megabytes is built and sent for seconds. The strings that are parameters and not data have limits
  of their length: the definition of a coordinate reference system and the format of `asLatLonText`.

| Files | What |
|---|---|
| `Geometry.h` | A geometry of any type that owns its points. |
| `Formats.h`, `FormatsJSON.h`, `FormatsXML.h` | Reading and writing of the formats: WKT and EWKT, WKB, EWKB and TWKB, GeoJSON, GML, KML, SVG paths, encoded polylines, GeoHash, the text of degrees, minutes and seconds. |
| `Constructors.h`, `Accessors.h`, `Editors.h`, `Affine.h` | Making geometries of points, lines, boxes and grids; reading their structure; changing their points and structure; affine transformations. |
| `Relation.h` and the other `Relation*.h`, `Simplicity.h` | The DE-9IM matrix of two geometries of any types and the predicates that are defined on it, with a prepared form; simplicity. |
| `DistanceOps.h`, `Centroid.h`, `Angles.h`, `BoundingCircle.h`, `LinearReferencing.h` | Distances, the closest and the farthest points, the Hausdorff and the Fréchet distances, the clearance; centroids and a point on the surface; azimuths and angles; the smallest enclosing circle and the geometric median; positions along a line. |
| `Simplify.h`, `SimplifyTopology.h`, `PolygonHull.h`, `Hulls.h`, `LineMerge.h`, `Snap.h`, `RandomPoints.h` | Simplification and smoothing; the convex hull and the oriented envelope; merging of lines; snapping; random points in a polygon. |
| `Triangulation.h`, `TriangulationQuadEdge.h`, `TriangulationPredicates.h`, `PolygonTriangulation.h`, `ConcaveHull.h`, `ConcaveHullOfPolygons.h`, `InscribedCircle.h` | The Delaunay triangulation and the Voronoi diagram; the triangulation of polygons; concave hulls; the largest inscribed and the largest empty circles. |
| `ValidityOGC.h` | The validity of a geometry by the rules of OGC, with the reason and the location. |
| `Noding.h`, `NodingIndex.h`, `NodingIntersection.h`, `TopologyGraph.h`, `TopologyOverlay.h`, `TopologyScaling.h`, `TopologySplit.h`, `Polygonize.h` | Noding of linework; the planar graph of it; the set operations on geometries of all types, the union of many geometries, splitting, polygons from curves by winding numbers; polygons from linework. |
| `Buffer.h` and the other `Buffer*.h` | The buffer of a geometry and the offset curve of a line. |
| `MakeValid.h`, `MakeValidRing.h` | Making an invalid geometry valid. |
| `ClipByBox.h`, `Subdivide.h`, `Clustering.h` | Clipping by a rectangle; the division into pieces of few points; clustering (DBSCAN, k-means, by distance, by intersection). |
| `Interrupt.h`, `InterruptibleSort.h`, `MessageExcerpt.h` | The look at the cancellation of the query from inside the long loops and sorts; the beginning of an argument for the message of an error. |
| `Geography.h`, `GeographyGeodesic.h`, `GeographySphere.h` | Measures and constructions on the WGS 84 spheroid and on the sphere, as PostGIS has them for the `geography` type. |
| `Projections.h` and the other `Projection*.h` | Coordinate reference systems and the transformation of coordinates between them: map projections, datum shifts, the definitions as PROJ strings, and the built-in table of systems (`ProjectionTablesData.cpp` is generated by `utils/projection-tables/gen_tables.py`). |

## Origin and licenses {#origin-and-licenses}

What the kernel follows and is derived from, with the copyright notices, the licenses and the terms of use, is in
the file `THIRD_PARTY_NOTICES` next to this one: Boost.Geometry (the first part), GeographicLib (the geodesic problems
on the spheroid), JTS Topology Suite (the functionality of PostGIS, with the list of the classes that each part
follows), PROJ (the map projections and the datum shifts), the EPSG Geodetic Parameter Dataset of IOGP and
the projection engine database of Esri (the built-in table of coordinate reference systems), and the literature.

The file is not only for the readers of the source code: `utils/list-licenses/list-licenses.sh` puts it into the table
`system.licenses`, so that everyone who receives a binary receives the notices with it. The acknowledgement of
the ownership of the EPSG Dataset by IOGP and its Terms of Use must reach them in this way. When the kernel starts to
follow another source, add it to that file.
