#pragma once

#include <Common/AllocatorWithMemoryTracking.h>
#include <base/types.h>

#include <boost/geometry.hpp>
#include <boost/geometry/geometries/geometries.hpp>
#include <boost/geometry/geometries/point_xy.hpp>

#include <vector>


namespace DB
{

/// The Boost.Geometry models used by the geo aggregate functions (`groupConvexHull`, `groupPolygonUnion`,
/// `groupPolygonIntersection`). The geometry functions moved to the kernel in `src/Common/Geometry` and no longer
/// define these types, so they are declared here.
///
/// `AllocatorWithMemoryTracking` makes building geometries charge the `MemoryTracker` through its throwing path,
/// so that `max_memory_usage` bounds them.
template <typename Point>
using MultiPoint = boost::geometry::model::multi_point<Point, std::vector, AllocatorWithMemoryTracking>;
template <typename Point>
using Ring = boost::geometry::model::ring<Point, true, true, std::vector, AllocatorWithMemoryTracking>;
template <typename Point>
using Polygon = boost::geometry::model::polygon<Point, true, true, std::vector, std::vector, AllocatorWithMemoryTracking, AllocatorWithMemoryTracking>;
template <typename Point>
using MultiPolygon = boost::geometry::model::multi_polygon<Polygon<Point>, std::vector, AllocatorWithMemoryTracking>;

using CartesianPoint = boost::geometry::model::d2::point_xy<Float64>;
using CartesianMultiPoint = MultiPoint<CartesianPoint>;
using CartesianRing = Ring<CartesianPoint>;
using CartesianPolygon = Polygon<CartesianPoint>;
using CartesianMultiPolygon = MultiPolygon<CartesianPoint>;

}
