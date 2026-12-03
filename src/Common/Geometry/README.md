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
  form for an argument that is constant.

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
| `Geography.h`, `GeographyGeodesic.h`, `GeographySphere.h` | Measures and constructions on the WGS 84 spheroid and on the sphere, as PostGIS has them for the `geography` type. |
| `Projections.h` and the other `Projection*.h` | Coordinate reference systems and the transformation of coordinates between them: map projections, datum shifts, the definitions as PROJ strings, and the built-in table of systems (`ProjectionTablesData.cpp` is generated by `utils/projection-tables/gen_tables.py`). |

## Origin and licenses {#origin-and-licenses}

The algorithms, the formulas, the tolerances and many of the names follow Boost.Geometry
(https://github.com/boostorg/geometry), which is distributed under the Boost Software License, Version 1.0:

    Copyright (c) Barend Gehrels, Amsterdam, the Netherlands.
    Copyright (c) Bruno Lalande, Paris, France.
    Copyright (c) Mateusz Loskot, London, UK.
    Copyright (c) Adam Wulkiewicz, Lodz, Poland.
    Copyright (c) Oracle and/or its affiliates.
    Copyright (c) Samuel Debionne, Grenoble, France.
    Copyright (c) Tinko Bartels, Berlin, Germany.
    Copyright (c) Adeel Ahmad, Islamabad, Pakistan.
    and the other contributors of Boost.Geometry.

    Boost Software License - Version 1.0 - August 17th, 2003

    Permission is hereby granted, free of charge, to any person or organization
    obtaining a copy of the software and accompanying documentation covered by
    this license (the "Software") to use, reproduce, display, distribute,
    execute, and transmit the Software, and to prepare derivative works of the
    Software, and to permit third-parties to whom the Software is furnished to
    do so, all subject to the following:

    The copyright notices in the Software and this entire statement, including
    the above license grant, this restriction and the following disclaimer,
    must be included in all copies of the Software, in whole or in part, and
    all derivative works of the Software, unless such copies or derivative
    works are solely in the form of machine-executable object code generated by
    a source language processor.

    THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
    IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
    FITNESS FOR A PARTICULAR PURPOSE, TITLE AND NON-INFRINGEMENT. IN NO EVENT
    SHALL THE COPYRIGHT HOLDERS OR ANYONE DISTRIBUTING THE SOFTWARE BE LIABLE
    FOR ANY DAMAGES OR OTHER LIABILITY, WHETHER IN CONTRACT, TORT OR OTHERWISE,
    ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
    DEALINGS IN THE SOFTWARE.

The solution of the geodesic problems on the spheroid in `GeographyGeodesic.cpp` (the distance, the azimuths,
the point at a distance, the area of a polygon) follows GeographicLib, the implementation by the author of
the algorithms (C. F. F. Karney, "Algorithms for geodesics", Journal of Geodesy 87, 2013): `geodesic.c` of
https://github.com/geographiclib/geographiclib-c. `lengthSpheroid` uses it as well:

    Copyright (c) Charles Karney (2012-2025) <karney@alum.mit.edu> and licensed
    under the MIT/X11 License. For more information, see
    https://geographiclib.sourceforge.io/

The area of a polygon on the sphere is by the formula of F. Eriksson, "On the measure of solid angles" (Mathematics
Magazine 63, 1990).

The algorithms of [the functionality of PostGIS](#the-functionality-of-postgis) follow JTS Topology Suite
(https://github.com/locationtech/jts), which GEOS, and so PostGIS, has a port of. JTS is distributed under
the Eclipse Distribution License 1.0 (and the Eclipse Public License 2.0). What follows which part of JTS:

- the topological relation: `operation.relateng` (`RelateNG`, `RelateGeometry`, `RelatePointLocator`,
  `TopologyComputer`, `TopologyPredicate`, `IMPatternMatcher`, `NodeSections`, `RelateNode`, `RelateEdge`),
  `algorithm` (`PolygonNodeTopology`, `RayCrossingCounter`, `PointLocation`, `BoundaryNodeRule`),
  `operation.valid.IsSimpleOp`;
- the validity: `operation.valid` (`IsValidOp`, `PolygonTopologyAnalyzer`, `PolygonIntersectionAnalyzer`,
  `PolygonRing`, `IndexedNestedHoleTester`, `IndexedNestedPolygonTester`);
- the noding and the set operations: `noding` (`MCIndexNoder`, `IntersectionAdder`, `NodedSegmentString`,
  `SegmentNodeList`, `SnappingNoder`, `SnapRoundingNoder`, `FastNodingValidator`), `index.chain`
  (`MonotoneChainBuilder`), the order of packing of `index.strtree.STRtree`, `operation.overlayng` (`OverlayNG`,
  `OverlayNGRobust`, `OverlayGraph`, `OverlayLabeller`, `PolygonBuilder`, `LineBuilder`, `RingClipper`),
  `operation.union` (`CascadedPolygonUnion`), `operation.polygonize` (`Polygonizer`), `algorithm` (`Orientation`,
  `RayCrossingCounter`), `algorithm.locate` (`IndexedPointInAreaLocator`), `Quadrant`;
- the split of a line and the common paths of lines: the semantics of `linearref` (`LinearLocation`,
  `LocationIndexOfPoint`, `ExtractLineByLocation`);
- making a geometry valid: `geom.util.GeometryFixer`, and the buffer of zero width that it uses: `operation.buffer`
  (`BufferOp`, `BufferBuilder`, `BufferCurveSetBuilder`, `BufferSubgraph`), `geomgraph` (`EdgeRing`,
  `DirectedEdgeStar`, `PlanarGraph`), `operation.overlay` (`PolygonBuilder`, `MaximalEdgeRing`, `MinimalEdgeRing`);
- the buffer and the offset curve: `operation.buffer` (`BufferOp`, `BufferBuilder`, `BufferCurveSetBuilder`,
  `BufferInputLineSimplifier`, `OffsetCurveBuilder`, `OffsetSegmentGenerator`, `OffsetSegmentString`, `BufferSubgraph`,
  `SubgraphDepthLocater`, `RightmostEdgeFinder`, `OffsetCurve`, `OffsetCurveSection`), `geomgraph` (`DirectedEdgeStar`,
  `EdgeList`), `operation.overlay` (`PolygonBuilder`, `MaximalEdgeRing`, `MinimalEdgeRing`), `noding` (`ScaledNoder`,
  `SnapRoundingNoder`);
- the triangulations: `triangulate` (`DelaunayTriangulationBuilder`, `IncrementalDelaunayTriangulator`,
  `VoronoiDiagramBuilder`, `quadedge.QuadEdgeSubdivision`), `triangulate.polygon` (`ConstrainedDelaunayTriangulator`,
  `PolygonHoleJoiner`, `PolygonEarClipper`, `TriDelaunayImprover`), `algorithm.hull` (`ConcaveHull`,
  `ConcaveHullOfPolygons`), `algorithm.construct` (`MaximumInscribedCircle`, `LargestEmptyCircle`);
- the simplification: `simplify` (`TopologyPreservingSimplifier`, `TaggedLineStringSimplifier`,
  `PolygonHullSimplifier`, `RingHull`);
- the measures: `algorithm` (`Centroid`, `InteriorPointArea`, `InteriorPointLine`, `MinimumAreaRectangle`,
  `ConvexHull`), `algorithm.distance` (`DiscreteHausdorffDistance`, `DiscreteFrechetDistance`),
  `precision.MinimumClearance`;
- the processing: `operation.linemerge` (`LineMerger`), `operation.overlay.snap` (`GeometrySnapper`,
  `LineStringSnapper`);
- the normal form of a geometry: `geom` (`Polygon.normalize`, `Geometry.compareTo`).

    Copyright (c) Vivid Solutions.
    Copyright (c) Martin Davis.
    Copyright (c) Felix Obermaier.
    and the other contributors of JTS.

    Eclipse Distribution License - v 1.0

    Copyright (c) 2007, Eclipse Foundation, Inc. and its licensors.

    All rights reserved.

    Redistribution and use in source and binary forms, with or without
    modification, are permitted provided that the following conditions are met:

      Redistributions of source code must retain the above copyright notice, this
      list of conditions and the following disclaimer.

      Redistributions in binary form must reproduce the above copyright notice,
      this list of conditions and the following disclaimer in the documentation
      and/or other materials provided with the distribution.

      Neither the name of the Eclipse Foundation, Inc. nor the names of its
      contributors may be used to endorse or promote products derived from this
      software without specific prior written permission.

    THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
    ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
    WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
    DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE LIABLE FOR
    ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
    (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
    LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON
    ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
    (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
    SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.

The exact in-circle test of the triangulations is from J. R. Shewchuk, "Adaptive Precision Floating-Point Arithmetic
and Fast Robust Geometric Predicates" (Discrete & Computational Geometry 18, 1997), and the quad-edge structure is from
L. Guibas and J. Stolfi, "Primitives for the Manipulation of General Subdivisions and the Computation of Voronoi
Diagrams" (ACM Transactions on Graphics 4, 1985).

The clustering is DBSCAN of M. Ester, H.-P. Kriegel, J. Sander and X. Xu, "A Density-Based Algorithm for Discovering
Clusters in Large Spatial Databases with Noise" (KDD-96), and k-means of S. Lloyd, "Least squares quantization in PCM"
(IEEE Transactions on Information Theory 28, 1982) with the farthest-first choice of the first centers of T. Gonzalez,
"Clustering to minimize the maximum intercluster distance" (Theoretical Computer Science 38, 1985). The clipping by
a rectangle pairs the entries and the exits of a ring along the clip line, in the spirit of K. Weiler and P. Atherton,
"Hidden surface removal using polygon area sorting" (SIGGRAPH 1977), and of G. Greiner and K. Hormann, "Efficient
clipping of arbitrary polygons" (ACM Transactions on Graphics 17, 1998).

The formulas of the map projections (`ProjectionMethods*.cpp`, `ProjectionMath.h`), the datum shifts
(`ProjectionDatum.cpp`), the search for the transformations between two datums (`ProjectionDatumPair.cpp`) and
the meaning of the parameters of a definition (`ProjectionDefinition.cpp`) follow the PROJ library (https://proj.org),
so that the results are equal to the ones of PostGIS, and J. P. Snyder, "Map Projections: A Working Manual"
(U.S. Geological Survey Professional Paper 1395, 1987). PROJ is distributed under the MIT license:

    Copyright (c) 1995, Gerald Evenden
    Copyright (c) 2001, Thomas Flemming
    Copyright (c) 2016, Thomas Knudsen / SDFE
    and the other authors of PROJ, as its source files say.

    Permission is hereby granted, free of charge, to any person obtaining a
    copy of this software and associated documentation files (the "Software"),
    to deal in the Software without restriction, including without limitation
    the rights to use, copy, modify, merge, publish, distribute, sublicense,
    and/or sell copies of the Software, and to permit persons to whom the
    Software is furnished to do so, subject to the following conditions:

    The above copyright notice and this permission notice shall be included
    in all copies or substantial portions of the Software.

    THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
    OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
    FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL
    THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
    LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
    FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
    DEALINGS IN THE SOFTWARE.

The transverse Mercator projection is the algorithm of Knud Poder and Karsten Engsager, based on the mathematics of
R. König and K. H. Weise, "Mathematische Grundlagen der höheren Geodäsie und Kartographie" (Springer, 1951), as PROJ
has it by permission of the Reference Networks Division of Kort og Matrikelstyrelsen (KMS), Copenhagen, Denmark.

The parameters of the coordinate reference systems and of the transformations in `ProjectionTablesData.cpp` are derived
from the EPSG Geodetic Parameter Dataset, which is owned by the International Association of Oil & Gas Producers (IOGP)
and is used under its Terms of Use (https://epsg.org/terms-of-use.html). The file is a subset of the dataset in
a converted form (see `utils/projection-tables/README.md`) and is not the EPSG Dataset; the dataset itself is at
https://epsg.org. The bounding boxes of the areas of use of the systems with the numbers of Esri are from the
projection engine database of Esri (https://github.com/Esri/projection-engine-db-doc, Apache License 2.0).
