#pragma once

#include <base/types.h>
#include <Common/VectorWithMemoryTracking.h>

#include <span>

/// Geometries whose coordinates are stored in single precision: the polygon dictionaries keep their polygons so.
/// The algorithms for them are in `Float32Polygon.h`.

namespace DB::Geo
{

struct Float32Point
{
    Float32 x = 0;
    Float32 y = 0;

    Float32Point() = default;
    Float32Point(Float32 x_, Float32 y_) : x(x_), y(y_) {}
};

using Float32PointsView = std::span<const Float32Point>;

/// A closed sequence of points.
using Float32Ring = VectorWithMemoryTracking<Float32Point>;

/// The exterior ring and the interior rings (holes).
struct Float32Polygon
{
    Float32Ring outer;
    VectorWithMemoryTracking<Float32Ring> inners;
};

}
