#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/Types.h>

#include <algorithm>
#include <bit>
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
  * The same is done by the other functions that multiply three coordinates (the centroid of an area, the smallest
  * circle around points, the location of an error of validity, the repair of a geometry) and by the ones that multiply
  * four (the triangulations and what is built on them, the simplification, the buffer): the latter compute geometries
  * between 2^-192 and 2^193 (about 1e-58 and 1e58) as they are. A function that needs such a product in one place only
  * moves the numbers of that place instead (the distance to a line in `lineLocatePoint`, the discriminant
  * in `dFullyWithin`).
  *
  * The functions that multiply two coordinates (a distance, a length, the side of a line a point is on) compute
  * geometries between 2^-100 and 2^451 (about 1e-30 and 1e135) as they are, and they are not called with other ones:
  * the SQL functions move the geometries of such a row themselves, all of them by one power of two, with the lengths
  * among the other arguments (`GeometryFunctionScaling` in `Functions/geometryFunctions.h`). So the kernel has
  * no check of the magnitude on the way of the usual data, where a function like a distance between two points
  * is a few operations.
  *
  * What is not exact: if a geometry has coordinates above 1e77 and other coordinates more than 380 orders of magnitude
  * less than its largest one, the small ones lose digits or become zeros, and a result in the range of the denormal
  * numbers (below 2.2e-308) is rounded to them. The rounding can make different points of a result equal, so for
  * geometries with such coordinates (and only for them) a result is not what the operations promise in the rest:
  * a ring or a line can have repeated points, a ring can have no area, and polygons can touch along a line.
  * The crossing of the diagonals of a square with the side 5e-324, the smallest number, is one of its corners.
  *
  * It is so only where coordinates are multiplied. What is a comparison of the coordinates of points with each other
  * is done with the coordinates as they are, whatever they are: the relation of two sets of points, their union,
  * intersection and difference, the clusters of points that intersect. Two points are equal only if their
  * coordinates are equal, and no other coordinate of the call can change it.
  */

namespace DB::Geo::TopologyDetail
{

/// A product of three coordinates of the usual range (the calculation of an intersection point has such ones)
/// neither overflows nor underflows, and the magnitudes of all real data are far inside of the range.
constexpr int usual_exponent_of_three = 256;

/// The same for a product of four coordinates (the test of a point against the circle of a triangle, the square
/// of a cross product), and of four differences of coordinates that are 2^-52 of the largest coordinate.
constexpr int usual_exponent_of_four = 192;

/// The same for a product of two coordinates (a squared distance, a cross product): the square of a coordinate
/// up to 2^451 is a number, and a sum of any number of such squares is. The least coordinates of the usual range are
/// far above the ones whose squares lose their digits (2^-511), so that a difference of coordinates that is
/// a hundred orders of magnitude less than the coordinates themselves has an exact square too.
constexpr int usual_exponent_of_two = 450;
constexpr int least_usual_exponent_of_two = -100;

/// The exponent of the power of two to multiply the coordinates by, for the largest absolute value of them:
/// the least change that moves this value into the usual range. Zero if the coordinates stay as they are.
inline int extremeShift(Float64 magnitude, int usual_exponent = usual_exponent_of_three)
{
    if (!(magnitude > 0) || !std::isfinite(magnitude))
        return 0;
    const int exponent = std::ilogb(magnitude);
    if (exponent > usual_exponent)
        return usual_exponent - exponent;
    if (exponent < -usual_exponent)
        return -usual_exponent - exponent;
    return 0;
}

/// The same for the functions that multiply two coordinates. Large coordinates are moved by the least change,
/// which keeps the most of the much smaller coordinates next to them. Small ones are moved to about 1: it loses
/// nothing, the squares of the differences of the coordinates keep their digits as they do for the usual data,
/// and the lengths among the other arguments, which are moved with them, fit into the numbers.
inline int extremeShiftOfTwo(Float64 magnitude)
{
    if (!(magnitude > 0) || !std::isfinite(magnitude))
        return 0;
    const int exponent = std::ilogb(magnitude);
    if (exponent > usual_exponent_of_two)
        return usual_exponent_of_two - exponent;
    if (exponent < least_usual_exponent_of_two)
        return -exponent;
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

/// The points of a result that reaches further than what it is made of (a buffer of a geometry, a Voronoi diagram
/// of points), on their way back: false if a coordinate of the result does not fit into a number.
[[nodiscard]] inline bool shiftPointsOfLargerResult(Vector<Point> & points, int shift)
{
    bool is_finite = true;
    forEachWithInterrupt(points, [&](Point & point)
    {
        point = Point(std::scalbn(point.x, shift), std::scalbn(point.y, shift));
        is_finite &= std::isfinite(point.x) && std::isfinite(point.y);
    });
    return is_finite;
}

/// A distance or a tolerance for the coordinates multiplied by the power of two. An infinite one stays infinite,
/// and one that does not fit into the numbers is greater than every distance between the coordinates, as it was.
inline Float64 shiftLength(Float64 length, int shift)
{
    const Float64 shifted = std::scalbn(length, shift);
    /// A length that is not zero stays one: the zero has a meaning of its own (no buffer, no tolerance).
    if (shifted == 0 && length != 0)
        return std::copysign(std::numeric_limits<Float64>::denorm_min(), length);
    return shifted;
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

/// The largest absolute value of a coordinate of a geometry (the callers check that all of them are finite;
/// it is not finite if one of them is not).
inline Float64 magnitudeOf(const GeometryView & geometry)
{
    /// The absolute values are compared as whole numbers: numbers without a sign are in the order of their bits,
    /// and the largest of whole numbers is found for several of them at once, which the largest of `Float64` is not
    /// (its result depends on the order if there is a NaN). The functions that do little more than one pass over
    /// the points, as the simplification of a line, call it for every geometry.
    constexpr UInt64 without_sign = ~(1ULL << 63);
    UInt64 largest_x = 0;
    UInt64 largest_y = 0;
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        forEachIndexWithInterrupt(0, part.size, [&](size_t i)
        {
            largest_x = std::max(largest_x, std::bit_cast<UInt64>(part.data[i].x) & without_sign);
            largest_y = std::max(largest_y, std::bit_cast<UInt64>(part.data[i].y) & without_sign);
        });
    }
    return std::bit_cast<Float64>(std::max(largest_x, largest_y));
}

/// A copy of a geometry with the coordinates multiplied by a power of two, for the functions that are not operations
/// on a planar graph but multiply three or four coordinates as well: they call themselves with the copy
/// if `extremeShift` of the geometry is not zero, and multiply the coordinates of the result back.
struct ShiftedGeometry
{
    Geometry geometry;
    Vector<Part> parts;
    GeometryView view;

    ShiftedGeometry(const GeometryView & source, int shift)
    {
        geometry.assign(source);
        shiftPoints(geometry.points, shift);
        view = geometry.view(parts);
    }

    /// The view refers to the members.
    ShiftedGeometry(const ShiftedGeometry &) = delete;
    ShiftedGeometry & operator=(const ShiftedGeometry &) = delete;
};

/// A length (`degree` 1) or an area (2) of a geometry whose plain calculation `as_it_is` is not a usual number:
/// if it is because of the magnitude of the coordinates, it is calculated for a copy of the geometry in another unit.
/// It is for the measures that are a few operations for a point, so that they look at their result and not
/// at the magnitude of every geometry.
template <typename Measure>
Float64 measureAtUsualMagnitude(const GeometryView & geometry, int degree, Float64 as_it_is, Measure && measure)
{
    const int shift = extremeShiftOfTwo(magnitudeOf(geometry));
    if (shift == 0)
        return as_it_is;
    const ShiftedGeometry shifted(geometry, shift);
    return std::scalbn(measure(shifted.view), -degree * shift);
}

/// Whether a length that was calculated from squares of coordinates can be trusted: it is not if the squares
/// were not numbers (the sum is infinite or NaN) or lost their digits (the sum is below the usual range or zero).
inline bool isUsualLength(Float64 length)
{
    return length >= 0x1p-450 && length <= std::numeric_limits<Float64>::max();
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
