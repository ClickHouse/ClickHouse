#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/Types.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <span>

/** Coordinates of extreme magnitudes in the operations that build a planar graph (the overlay, the noding,
  * the polygonization).
  *
  * The predicates and the calculation of intersection points multiply coordinates by each other. With coordinates
  * above about 1e154 the products overflow, and with coordinates below about 1e-154 they lose their digits; the result
  * of an operation would be wrong without any notice (PostGIS gives wrong results and errors for such geometries), and
  * the wrong intersection points can multiply the work. So the operations move such geometries towards the middle of
  * the range of the numbers: all coordinates are multiplied by a power of two, which is exact, the operation is
  * computed, and the coordinates of the result are multiplied back. Geometries whose largest coordinate is between
  * 2^-256 and 2^257 (about 1e-77 and 1e77) are computed as they are.
  *
  * What is not exact: if a geometry has coordinates above 1e77 and other coordinates more than 380 orders of magnitude
  * less than its largest one, the small ones lose digits or become zeros, and a result in the range of the denormal
  * numbers (below 2.2e-308) is rounded to them. The rounding can make different points of a result equal, so for
  * geometries with such coordinates (and only for them) a result is not what the operations promise in the rest:
  * a ring or a line can have repeated points, a ring can have no area, and polygons can touch along a line.
  * The crossing of the diagonals of a square with the side 5e-324, the smallest number, is one of its corners.
  */

namespace DB::Geo::TopologyDetail
{

/// The exponent of the power of two to multiply the coordinates by, for the largest absolute value of them:
/// the least change that moves this value into the usual range. Zero if the coordinates stay as they are.
inline int extremeShift(Float64 magnitude)
{
    /// A product of three coordinates of the usual range (the calculation of an intersection point has such ones)
    /// neither overflows nor underflows, and the magnitudes of all real data are far inside of the range.
    constexpr int usual_exponent = 256;
    if (!(magnitude > 0) || !std::isfinite(magnitude))
        return 0;
    const int exponent = std::ilogb(magnitude);
    if (exponent > usual_exponent)
        return usual_exponent - exponent;
    if (exponent < -usual_exponent)
        return -usual_exponent - exponent;
    return 0;
}

inline Float64 shiftCoordinate(Float64 value, int shift)
{
    const Float64 shifted = std::scalbn(value, shift);
    /// It can only be a coordinate next to the largest number that was rounded up to a precision grid, on its way back.
    if (!std::isfinite(shifted) && std::isfinite(value))
        return std::copysign(std::numeric_limits<Float64>::max(), value);
    return shifted;
}

inline void shiftPoints(Vector<Point> & points, int shift)
{
    forEachWithInterrupt(points, [&](Point & point)
    {
        point = Point(shiftCoordinate(point.x, shift), shiftCoordinate(point.y, shift));
    });
}

/// The size of a precision grid for the coordinates multiplied by the power of two. No grid stays no grid.
inline Float64 shiftGridSize(Float64 grid_size, int shift)
{
    if (!(grid_size > 0))
        return grid_size;
    const Float64 shifted = std::scalbn(grid_size, shift);
    /// A grid coarser than all numbers: every size that is much greater than the coordinates does the same.
    return std::isfinite(shifted) ? shifted : 0x1p1000;
}

/// The largest absolute value of a finite coordinate of a geometry (the callers check that all of them are finite).
inline Float64 magnitudeOf(const GeometryView & geometry)
{
    /// Two chains of comparisons instead of one.
    Float64 magnitude_x = 0;
    Float64 magnitude_y = 0;
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        forEachIndexWithInterrupt(0, part.size, [&](size_t i)
        {
            magnitude_x = std::max(magnitude_x, std::abs(part.data[i].x));
            magnitude_y = std::max(magnitude_y, std::abs(part.data[i].y));
        });
    }
    return std::max(magnitude_x, magnitude_y);
}

/// Copies of geometries with the coordinates multiplied by a power of two. The memory is reused between calls.
struct ShiftedGeometries
{
    Vector<Geometry> geometries;
    Vector<Vector<Part>> parts;
    Vector<GeometryView> views;

    void assign(std::span<const GeometryView> source, int shift)
    {
        /// The views refer to the geometries and to the lists of their parts, so these do not move below.
        if (geometries.size() < source.size())
        {
            geometries.resize(source.size());
            parts.resize(source.size());
        }
        views.clear();
        views.reserve(source.size());
        for (size_t i = 0; i < source.size(); ++i)
        {
            checkInterrupt();
            geometries[i].assign(source[i]);
            shiftPoints(geometries[i].points, shift);
            views.push_back(geometries[i].view(parts[i]));
        }
    }

    [[nodiscard]] std::span<const GeometryView> all() const { return std::span<const GeometryView>(views.data(), views.size()); }
};

}
