# Geometry kernel

The planar and spherical geometry behind the geometry functions of ClickHouse (`polygonsUnionCartesian`,
`polygonsIntersectSpherical`, `polygonAreaCartesian`, `pointInPolygon`, `readWKTPolygon`, `geometryLength`, and so on),
polygon dictionaries, the `MVT` functions and the index analysis of `pointInPolygon`.

It replaces Boost.Geometry and gives the same results: the same numbers bit by bit, the same rings in the same order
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
| `Measures.h`, `Geodesic.h`, `Envelope.h`, `ConvexHull.h` | Area, perimeter, length, correction of rings; lengths on the spheroid; bounding boxes; the convex hull. |
| `Overlay.h` and `Turns.h`, `Enrich.h`, `Traverse.h`, `RingAssembly.h` | Union, intersection, difference and symmetric difference of polygons, and their stages: the turns (where the boundaries meet), their enrichment, the traversal of the boundaries and the assembly of the rings. |
| `Relate.h`, `RelateAreal.h`, `Distance.h`, `PointInGeometry.h`, `Validity.h` | `intersects`, `within`, `coveredBy`, `equals`, `distance`, a point in a geometry, the validity check. |
| `BoxIndex.h`, `BoxPredicates.h`, `ClipLines.h` | A packed index of boxes; a box against a geometry; clipping of lines by a box. |
| `ClipRings.h` and `ClipRingsTypes.h`, `ClipRingsTopology.cpp` | Clipping of rings by a box into valid polygons under the even-odd rule, as wagyu does (for the `MVT` functions): the sweep and the topology correction. |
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

The solution of the inverse geodesic problem in `Geodesic.cpp` follows the one of Boost.Geometry, which is converted
from GeographicLib (https://geographiclib.sourceforge.io):

    Copyright (c) Charles Karney (2008-2017) <charles@karney.com> and licensed
    under the MIT/X11 License. For more information, see
    https://geographiclib.sourceforge.io

`clipRingsByBox` (`ClipRings.cpp`, `ClipRingsTopology.cpp`) is a port of wagyu 0.5.0 (https://github.com/mapbox/wagyu),
which is derived from the Clipper library of Angus Johnson and is distributed under the Boost Software License,
Version 1.0:

    Copyright (c) 2010-2015, Angus Johnson
    Copyright (c) 2016-2020, Mapbox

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
