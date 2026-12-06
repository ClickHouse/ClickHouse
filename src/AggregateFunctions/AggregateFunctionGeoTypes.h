#pragma once

#include <Common/Geometry/Types.h>


namespace DB
{

/// The geometries of the geo aggregate functions (`groupConvexHull`, `groupPolygonUnion`, `groupPolygonIntersection`)
/// are the owning types of the geometry kernel in `src/Common/Geometry`. Their containers are
/// `VectorWithMemoryTracking`, so building them charges the `MemoryTracker` through its throwing path
/// and `max_memory_usage` bounds them.
using CartesianPoint = Geo::Point;
using CartesianMultiPoint = Geo::MultiPoint;
using CartesianRing = Geo::Ring;
using CartesianPolygon = Geo::Polygon;
using CartesianMultiPolygon = Geo::MultiPolygon;

}
