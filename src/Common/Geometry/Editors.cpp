#include <Common/Geometry/Editors.h>

#include <Common/Exception.h>
#include <Common/Geometry/Accessors.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/MessageExcerpt.h>
#include <Common/Geometry/Predicates.h>
#include <Common/Geometry/TopologyScaling.h>
#include <Common/Geometry/WideExponent.h>
#include <Common/iota.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>
#include <numeric>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace Geo
{

namespace
{

/// The points of an argument that must be a `LineString`.
PointsView pointsOfLine(const GeometryView & line)
{
    if (line.type != GeometryType::LineString)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The line must be a LineString, got {}", geometryTypeName(line.type));
    return line.parts.empty() ? PointsView() : line.parts[0].points();
}

/// The point of an argument that must be a `Point`; false if it is empty.
bool pointOfArgument(const GeometryView & point, Point & result)
{
    if (point.type != GeometryType::Point)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The point must be a Point, got {}", geometryTypeName(point.type));
    for (const Part & part : point.parts)
    {
        if (part.size != 0)
        {
            result = part.data[0];
            return true;
        }
    }
    return false;
}

/// What is done with the elements of a multi-geometry that have no points.
enum class EmptyElements : UInt8
{
    Keep,
    Drop,
};

/// Writes a linear or an areal geometry line by line and ring by ring. `transform(PointsView points, bool is_ring)`
/// adds the points of the new line or ring to the end of `result.points` and returns whether it is kept.
/// A line or a hole that is not kept is removed; a polygon whose exterior ring is not kept is removed with its holes.
/// A `LineString` or a polygon that is removed is an empty one. `transform` is not called for the empty elements
/// of a multi-geometry.
template <typename F>
void rebuildParts(const GeometryView & geometry, EmptyElements empty_elements, Geometry & result, F && transform)
{
    /// Returns whether the polygon is kept.
    auto add_polygon = [&](std::span<const Part> rings)
    {
        const size_t parts_begin = result.part_ends.size();
        for (size_t i = 0; i < rings.size(); ++i)
        {
            checkInterrupt();
            const size_t begin = result.points.size();
            if (transform(rings[i].points(), true))
            {
                result.endPart();
                continue;
            }
            result.points.resize(begin);
            if (i == 0)
            {
                result.part_ends.resize(parts_begin);
                return false;
            }
        }
        return true;
    };

    switch (geometry.type)
    {
        case GeometryType::Point:
        case GeometryType::MultiPoint:
            result.assign(geometry);
            break;

        case GeometryType::LineString:
        case GeometryType::Ring:
        case GeometryType::Box:
        {
            const bool is_ring = geometry.type != GeometryType::LineString;
            result.clear(is_ring ? GeometryType::Ring : GeometryType::LineString);
            for (const Part & part : geometry.parts)
                if (part.size != 0 && !transform(part.points(), is_ring))
                    result.points.clear();
            break;
        }

        case GeometryType::MultiLineString:
            result.clear(GeometryType::MultiLineString);
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                if (part.size == 0)
                {
                    if (empty_elements == EmptyElements::Keep)
                        result.endPart();
                    continue;
                }
                const size_t begin = result.points.size();
                if (transform(part.points(), false))
                    result.endPart();
                else
                    result.points.resize(begin);
            }
            break;

        case GeometryType::Polygon:
            result.clear(GeometryType::Polygon);
            if (!isEmpty(geometry))
                add_polygon(geometry.parts);
            break;

        case GeometryType::MultiPolygon:
            result.clear(GeometryType::MultiPolygon);
            forEachPolygon(geometry, [&](std::span<const Part> rings)
            {
                if (rings.empty())
                {
                    if (empty_elements == EmptyElements::Keep)
                        result.endPolygon();
                }
                else if (add_polygon(rings))
                    result.endPolygon();
            });
            break;
    }
}

/// The order of the coordinates: NaN is equal to NaN and greater than every number, so that the comparison
/// is a strict weak ordering for any input.
int compareCoordinate(Float64 a, Float64 b)
{
    const bool a_nan = std::isnan(a);
    const bool b_nan = std::isnan(b);
    if (a_nan || b_nan)
        return static_cast<int>(a_nan) - static_cast<int>(b_nan);
    return a < b ? -1 : (a > b ? 1 : 0);
}

/// By `x`, then by `y`.
int comparePoints(const Point & a, const Point & b)
{
    const int by_x = compareCoordinate(a.x, b.x);
    return by_x != 0 ? by_x : compareCoordinate(a.y, b.y);
}

/// The order of lines and of rings in the normal form of GEOS: the one with more points is greater;
/// if the numbers are equal, the first pair of different points decides.
int compareSequences(PointsView a, PointsView b)
{
    if (a.size() != b.size())
        return a.size() < b.size() ? -1 : 1;
    /// The comparison is called from a sort, which does not look at the query: two long components with a long
    /// common prefix are a long pass, done for every comparison.
    for (size_t i = 0; i < a.size(); ++i)
    {
        checkInterruptAtStep(i);
        if (const int by_point = comparePoints(a[i], b[i]))
            return by_point;
    }
    return 0;
}

/// The order of the polygons of a `MultiPolygon` in the normal form of GEOS: by the exterior ring, then by the number
/// of holes, then by the holes, one by one. A polygon without rings is less than any other.
int comparePolygons(const Geometry & geometry, size_t a, size_t b)
{
    const size_t a_begin = geometry.polygonBegin(a);
    const size_t b_begin = geometry.polygonBegin(b);
    const size_t a_rings = geometry.polygonEnd(a) - a_begin;
    const size_t b_rings = geometry.polygonEnd(b) - b_begin;
    if (a_rings == 0 || b_rings == 0)
        return static_cast<int>(a_rings != 0) - static_cast<int>(b_rings != 0);
    if (const int by_exterior = compareSequences(geometry.part(a_begin), geometry.part(b_begin)))
        return by_exterior;
    if (a_rings != b_rings)
        return a_rings < b_rings ? -1 : 1;
    for (size_t i = 1; i < a_rings; ++i)
    {
        checkInterruptAtStep(i);
        if (const int by_hole = compareSequences(geometry.part(a_begin + i), geometry.part(b_begin + i)))
            return by_hole;
    }
    return 0;
}

/// Whether a ring is counterclockwise, by the angle at its highest point, as `Orientation.isCCW` of JTS finds it.
/// The ring is `count` points without the closing one. A ring where the orientation is not defined (it has less than
/// three points, it is flat, or its highest point is the end of a spike) is not counterclockwise.
bool isRingCounterclockwise(const Point * ring, size_t count)
{
    if (count < 3)
        return false;

    /// The first highest point at the end of a rising segment; the point `count` is the first point again.
    Point up_high = ring[0];
    Point up_low;
    size_t up_high_index = 0;
    Float64 previous_y = up_high.y;
    for (size_t i = 1; i <= count; ++i)
    {
        checkInterruptAtStep(i);
        const Point & point = ring[i == count ? 0 : i];
        if (point.y > previous_y && point.y >= up_high.y)
        {
            up_high = point;
            up_high_index = i;
            up_low = ring[i - 1];
        }
        previous_y = point.y;
    }
    /// The ring is flat.
    if (up_high_index == 0)
        return false;

    /// The next point that is lower: the end of the falling segment after the top.
    size_t down_low_index = up_high_index;
    do
    {
        /// A flat top can be of millions of points.
        checkInterrupt();
        down_low_index = (down_low_index + 1) % count;
    } while (down_low_index != up_high_index && ring[down_low_index].y == up_high.y);

    const Point & down_low = ring[down_low_index];
    const Point & down_high = ring[down_low_index > 0 ? down_low_index - 1 : count - 1];

    if (up_high == down_high)
    {
        /// A pointed top: the orientation of the angle, if it is an angle and not a spike.
        if (up_low == up_high || down_low == up_high || up_low == down_low)
            return false;
        return sideExact(up_low, up_high, down_low) > 0;
    }

    /// A flat top: its direction.
    return down_high.x - up_high.x < 0;
}

/// Brings a ring to the normal form of GEOS: it starts from its least point and goes clockwise or counterclockwise.
/// `is_line` is for a closed `LineString`, which is normalized as a ring too. Returns the new number of points:
/// GEOS loses a point in one case, see below.
size_t normalizeRing(Point * data, size_t size, bool clockwise, bool is_line)
{
    if (size == 0)
        return 0;

    /// The points without the closing one. A ring that is not closed is processed as if it were, and stays not closed.
    const bool is_closed = size > 1 && data[0] == data[size - 1];
    const size_t count = is_closed ? size - 1 : size;

    /// GEOS finds the orientation of the ring as it is given. It matters for a ring that intersects itself:
    /// its orientation is not defined, and what is found depends on the point the ring starts from.
    const bool is_reversed = isRingCounterclockwise(data, count) == clockwise;

    size_t min_index = 0;
    for (size_t i = 1; i < count; ++i)
    {
        checkInterruptAtStep(i);
        if (comparePoints(data[min_index], data[i]) > 0)
            min_index = i;
    }
    rotateWithInterrupt(data, data + min_index, data + count);
    if (is_closed)
        data[size - 1] = data[0];

    if (!is_reversed)
        return size;

    /// To reverse a ring of a polygon, GEOS takes it without the closing point, closes it and reverses it.
    /// If the ring ends with two points equal to the first one, it is closed already without the closing point,
    /// which is so lost. A closed line is reversed as it is.
    if (!is_line && is_closed && count > 1 && data[0] == data[count - 1])
    {
        reverseWithInterrupt(data, data + count);
        return count;
    }

    /// The first point stays the first.
    reverseWithInterrupt(data + 1, data + count);
    return size;
}

/// Brings a line to the normal form of GEOS. A closed line is a ring that is made clockwise. Another line is reversed
/// if it makes its points less: the first pair of different points at the same distance from the ends decides.
void normalizeLine(Point * data, size_t size)
{
    if (size > 1 && data[0] == data[size - 1])
    {
        normalizeRing(data, size, true, true);
        return;
    }

    for (size_t i = 0; i < size / 2; ++i)
    {
        checkInterruptAtStep(i);
        const size_t j = size - 1 - i;
        if (!(data[i] == data[j]))
        {
            if (comparePoints(data[i], data[j]) > 0)
                reverseWithInterrupt(data, data + size);
            return;
        }
    }
}

/// The memory for `normalize`.
struct NormalizeScratch
{
    /// The rings of one polygon in the normal form, before the holes are sorted.
    Geometry rings{GeometryType::Polygon};
    /// The elements of a multi-geometry in the normal form, before they are sorted.
    Geometry elements;
    Vector<size_t> order;
};

/// Adds the rings of a polygon in the normal form to `out`: the exterior ring is clockwise, the holes are
/// counterclockwise and in the descending order.
void addNormalizedPolygon(std::span<const Part> rings, NormalizeScratch & scratch, Geometry & out)
{
    Geometry & normalized = scratch.rings;
    normalized.clear(GeometryType::Polygon);
    for (size_t i = 0; i < rings.size(); ++i)
    {
        checkInterrupt();
        const size_t begin = normalized.points.size();
        normalized.add(rings[i].points());
        const size_t size = normalizeRing(normalized.points.data() + begin, rings[i].size, i == 0, false);
        normalized.points.resize(begin + size);
        normalized.endPart();
    }
    if (rings.empty())
        return;

    Vector<size_t> & order = scratch.order;
    order.resize(rings.size() - 1);
    DB::iota(order.data(), order.size(), size_t(1));
    /// No two holes are equivalent here, so the result does not depend on how the sort is done.
    interruptibleSort(order.begin(), order.end(), [&](size_t a, size_t b)
    {
        const int by_points = compareSequences(normalized.part(a), normalized.part(b));
        return by_points != 0 ? by_points > 0 : a < b;
    });

    out.addPart(normalized.part(0));
    for (size_t hole : order)
    {
        checkInterrupt();
        out.addPart(normalized.part(hole));
    }
}

/// `ST_RemoveRepeatedPoints` for a line or a ring: adds its points to `result`.
void addWithoutRepeatedPoints(PointsView points, size_t min_points, Float64 tolerance, Geometry & result)
{
    const size_t size = points.size();
    if (size <= min_points)
    {
        result.add(points);
        return;
    }

    const bool with_tolerance = tolerance > 0;
    const Float64 tolerance_squared = tolerance * tolerance;
    auto is_repeated = [&](const Point & a, const Point & b)
    {
        if (!with_tolerance)
            return a == b;
        const Float64 dx = a.x - b.x;
        const Float64 dy = a.y - b.y;
        return dx * dx + dy * dy <= tolerance_squared;
    };

    result.add(points[0]);
    /// The number of the points that are kept and the last of them are in local variables: read from the result,
    /// they are loaded from the memory on every step, right after they are stored there.
    size_t kept = 1;
    Point last = points[0];
    /// Tens of millions of points are gone through in blocks, with a look at the query between them.
    findIndexWithInterrupt(1, size, [&](size_t i)
    {
        /// All the rest is needed to have the least number of points.
        if (kept + (size - i) <= min_points)
        {
            result.add(points.subspan(i));
            return true;
        }
        const Point point = points[i];
        if (i + 1 == size)
        {
            /// The last point is always kept: the point before it is removed instead.
            if (kept > 1 && is_repeated(last, point))
                result.points.pop_back();
            result.add(point);
        }
        else if (!is_repeated(last, point))
        {
            result.add(point);
            last = point;
            ++kept;
        }
        return false;
    });
}

/// The memory of the sweeps of `removeRepeatedPointsOfMultiPoint`.
struct NearPointsScratch
{
    Vector<size_t> by_across;
    Vector<size_t> strip_of;
    Vector<Float64> strip_min;
    Vector<Float64> strip_max;
    /// The last point of the strip that is kept, and for a point that is kept, the previous one of its strip.
    Vector<size_t> strip_last;
    Vector<size_t> previous;
};

/// One sweep of `ST_RemoveRepeatedPoints` for a `MultiPoint`. The points `order` are sorted along the coordinate
/// of the sweep (`y` if `sweep_by_y`, otherwise `x`) and are taken one by one; a point is marked in `removed` if there
/// is a point before it that is not marked, whose coordinate of the sweep is less by no more than the tolerance and
/// which is within the tolerance. The distances are compared by their squares, as PostGIS does.
///
/// The points are split into strips across the sweep, so that a point can be near the points of a few strips around
/// its own only. The points that are kept are linked into a list for every strip, which is in the order of the sweep,
/// so only the end of a list is looked at: every point is compared with a few points.
void markNearPoints(
    const Vector<Point> & points, const Vector<size_t> & order, bool sweep_by_y, Float64 tolerance,
    NearPointsScratch & scratch, Vector<UInt8> & removed, size_t & removed_count)
{
    const size_t none = std::numeric_limits<size_t>::max();
    auto along = [&](size_t index) { return sweep_by_y ? points[index].y : points[index].x; };
    auto across = [&](size_t index) { return sweep_by_y ? points[index].x : points[index].y; };

    /// The width of a strip is the tolerance, unless its square is not a number to compare with:
    /// - if it is infinite, every point is within the tolerance, and there is one strip;
    /// - if it is zero, the points within the tolerance are the ones for which the squares of the differences of
    ///   the coordinates are zero too, and the square of a difference of 2^-537 or more is not zero.
    const Float64 tolerance_squared = tolerance * tolerance;
    Float64 width = tolerance;
    if (tolerance_squared == 0)
        width = 0x1p-537;
    else if (std::isinf(tolerance_squared))
        width = std::numeric_limits<Float64>::infinity();

    Vector<size_t> & by_across = scratch.by_across;
    by_across.clear();
    by_across.reserve(order.size());
    appendWithInterrupt(by_across, order.data(), order.data() + order.size());
    interruptibleSort(by_across.begin(), by_across.end(), [&](size_t a, size_t b)
    {
        return across(a) != across(b) ? across(a) < across(b) : a < b;
    });

    assignWithInterrupt(scratch.strip_of, points.size(), none);
    assignWithInterrupt(scratch.previous, points.size(), none);
    scratch.strip_min.clear();
    scratch.strip_max.clear();
    scratch.strip_last.clear();
    for (size_t index : by_across)
    {
        checkInterrupt();
        const Float64 coordinate = across(index);
        if (scratch.strip_min.empty() || coordinate - scratch.strip_min.back() > width)
        {
            scratch.strip_min.push_back(coordinate);
            scratch.strip_max.push_back(coordinate);
            scratch.strip_last.push_back(none);
        }
        scratch.strip_max.back() = coordinate;
        scratch.strip_of[index] = scratch.strip_min.size() - 1;
    }

    for (size_t index : order)
    {
        checkInterrupt();
        const Point & point = points[index];
        auto is_near_kept = [&](size_t strip)
        {
            for (size_t kept = scratch.strip_last[strip]; kept != none; kept = scratch.previous[kept])
            {
                /// The points before it in the list are farther along the sweep.
                if (!(along(index) - along(kept) <= tolerance))
                    return false;
                const Float64 dx = point.x - points[kept].x;
                const Float64 dy = point.y - points[kept].y;
                if (dx * dx + dy * dy <= tolerance_squared)
                    return true;
            }
            return false;
        };

        const size_t strip = scratch.strip_of[index];
        bool is_near = is_near_kept(strip);
        for (size_t other = strip; !is_near && other > 0; --other)
        {
            const Float64 gap = across(index) - scratch.strip_max[other - 1];
            if (gap * gap > tolerance_squared)
                break;
            is_near = is_near_kept(other - 1);
        }
        for (size_t other = strip + 1; !is_near && other < scratch.strip_min.size(); ++other)
        {
            const Float64 gap = scratch.strip_min[other] - across(index);
            if (gap * gap > tolerance_squared)
                break;
            is_near = is_near_kept(other);
        }

        if (is_near)
        {
            removed[index] = 1;
            ++removed_count;
        }
        else
        {
            scratch.previous[index] = scratch.strip_last[strip];
            scratch.strip_last[strip] = index;
        }
    }
}

/// `ST_RemoveRepeatedPoints` for a `MultiPoint`.
///
/// PostGIS takes the points in the order of `y` (the ones with equal `y` in the order they are in) and removes a point
/// if it is within the tolerance of a point that is kept and whose `y` is less by no more than the tolerance. Then it
/// does the same in the order of `x`, and what is left is written in this order: by `x`, then by `y`.
/// The second sweep finds something only if the first one misses a pair of near points, which happens if the square
/// of the tolerance or of a difference of coordinates is zero or infinite.
/// The points with a coordinate that is not finite are not near any point here.
///
/// With a tolerance of zero only the points that are equal to another one are removed: the coordinates are compared,
/// and no distance is calculated. PostGIS compares the square of the distance with zero, so it also removes a point
/// that is closer than 1e-162 to another one.
void removeRepeatedPointsOfMultiPoint(const GeometryView & geometry, Float64 tolerance, Geometry & result)
{
    result.assign(geometry);
    const size_t count = result.points.size();
    /// PostGIS does nothing to points if the tolerance is negative or NaN.
    if (count < 2 || !(tolerance >= 0))
        return;

    Vector<Point> points;
    points.reserve(count);
    appendWithInterrupt(points, result.points.data(), result.points.data() + count);
    Vector<UInt8> removed(count, 0);
    size_t removed_count = 0;
    NearPointsScratch scratch;

    Vector<size_t> order;
    order.reserve(count);
    for (size_t i = 0; i < count; ++i)
    {
        checkInterruptAtStep(i);
        if (std::isfinite(points[i].x) && std::isfinite(points[i].y))
            order.push_back(i);
    }

    /// No two elements are equivalent in the sorts here, so their results do not depend on how the sort is done.
    if (tolerance == 0)
    {
        /// The first one of the equal points stays.
        interruptibleSort(order.begin(), order.end(), [&](size_t a, size_t b)
        {
            if (points[a].x != points[b].x)
                return points[a].x < points[b].x;
            return points[a].y != points[b].y ? points[a].y < points[b].y : a < b;
        });
        for (size_t i = 1; i < order.size(); ++i)
        {
            checkInterruptAtStep(i);
            if (points[order[i]] == points[order[i - 1]])
            {
                removed[order[i]] = 1;
                ++removed_count;
            }
        }
    }
    else
    {
        interruptibleSort(order.begin(), order.end(), [&](size_t a, size_t b)
        {
            return points[a].y != points[b].y ? points[a].y < points[b].y : a < b;
        });
        markNearPoints(points, order, true, tolerance, scratch, removed, removed_count);

        size_t kept_count = 0;
        for (size_t i = 0; i < order.size(); ++i)
        {
            checkInterruptAtStep(i);
            if (!removed[order[i]])
            {
                order[kept_count] = order[i];
                ++kept_count;
            }
        }
        order.resize(kept_count);
        interruptibleSort(order.begin(), order.end(), [&](size_t a, size_t b)
        {
            if (points[a].x != points[b].x)
                return points[a].x < points[b].x;
            return points[a].y != points[b].y ? points[a].y < points[b].y : a < b;
        });
        markNearPoints(points, order, false, tolerance, scratch, removed, removed_count);
    }

    if (removed_count == 0)
        return;

    /// By `x`, then by `y`, as the second sweep goes; the points that are not finite are put by the same order.
    order.clear();
    for (size_t i = 0; i < count; ++i)
    {
        checkInterruptAtStep(i);
        if (!removed[i])
            order.push_back(i);
    }
    interruptibleSort(order.begin(), order.end(), [&](size_t a, size_t b)
    {
        const int by_point = comparePoints(points[a], points[b]);
        return by_point != 0 ? by_point < 0 : a < b;
    });

    result.points.clear();
    for (size_t i = 0; i < order.size(); ++i)
    {
        checkInterruptAtStep(i);
        result.add(points[order[i]]);
    }
}

/// One axis of the grid of `ST_SnapToGrid`.
struct GridAxis
{
    Float64 origin = 0;
    /// The size of the cells, or the number of cells in a unit of length if `by_reciprocal`.
    Float64 size = 0;
    /// The size of the cells as it is given.
    Float64 given_size = 0;
    bool by_reciprocal = false;
    /// A coordinate is not changed if the size is not positive.
    bool is_active = false;

    GridAxis(Float64 origin_, Float64 size_) : origin(origin_), size(size_), given_size(size_), is_active(size_ > 0)
    {
        if (!is_active)
            return;
        /// A size that is a decimal fraction (0.001) is not exact in binary, but its reciprocal (1000) is:
        /// PostGIS multiplies by the reciprocal and takes it as a whole number if it is near one.
        const Float64 whole_tolerance = 1e-6;
        if (size < 1)
        {
            by_reciprocal = true;
            size = 1 / size;
        }
        const Float64 rounded = std::rint(size);
        if (std::fabs(size - rounded) < whole_tolerance)
            size = rounded;
    }

    [[nodiscard]] Float64 snap(Float64 value) const
    {
        if (!is_active)
            return value;
        if (by_reciprocal)
            return std::rint((value - origin) * size) / size + origin;
        return std::rint((value - origin) / size) * size + origin;
    }

    /// Whether every step of `snap` is a number of `Float64` for the coordinates that are not greater than
    /// `magnitude` by their absolute value. The number of cells from the origin of the grid to a coordinate is not
    /// a number for every coordinate and size: 1e300 is 1e600 cells of 1e-300, the number of cells in a unit
    /// of length is infinite for a size of 1e-320, and the distance from an origin at -1e308 to 1e308 is infinite.
    [[nodiscard]] bool hasFiniteSteps(Float64 magnitude) const
    {
        if (!is_active)
            return true;
        /// Far from the end of the range, so that the sums of a few of such numbers are numbers too.
        constexpr Float64 limit = 0x1p1000;
        const Float64 largest_distance = magnitude + std::fabs(origin);
        /// The comparisons are false for NaN, which the product of a zero and of an infinite number of cells is.
        return largest_distance < limit && (by_reciprocal ? largest_distance * size < limit : size < limit);
    }

    /// The same where a step of the formula can be not a number of `Float64`.
    [[nodiscard]] Float64 snapOfAnyMagnitude(Float64 value) const
    {
        const Float64 snapped = snap(value);
        if (!is_active || std::isfinite(snapped)) [[likely]]
            return snapped;
        return snapWithWideExponent(value);
    }

    /// The formula of `snap` with a wide exponent. It is apart from its caller, which is a few operations without it.
    [[nodiscard]] NO_INLINE Float64 snapWithWideExponent(Float64 value) const
    {
        const WideExponent wide_origin(origin);
        const WideExponent distance = WideExponent(value) - wide_origin;
        if (!by_reciprocal)
        {
            const WideExponent wide_size(size);
            return ((distance / wide_size).rounded() * wide_size + wide_origin).value();
        }
        const WideExponent cells_in_unit = std::isfinite(size) ? WideExponent(size) : WideExponent(1) / WideExponent(given_size);
        return ((distance * cells_in_unit).rounded() / cells_in_unit + wide_origin).value();
    }
};

/// `ST_QuantizeCoordinates` for one coordinate: keeps as many of the leading bits of the mantissa as there are bits in
/// the whole part of the number plus `digit_bits` for the digits after the point, and at least one.
Float64 quantizeCoordinate(Float64 value, Int64 digit_bits)
{
    if (value == 0 || !std::isfinite(value))
        return value;

    /// The number of bits of the whole part is taken from the exponent field, so every subnormal number has as many of
    /// them as the least normal number.
    const UInt64 bits = std::bit_cast<UInt64>(value);
    const Int64 whole_bits = static_cast<Int64>((bits >> 52) & 0x7FF) - 1022;

    const Int64 mantissa_bits = 52;
    const Int64 kept = std::clamp<Int64>(whole_bits + digit_bits, 1, mantissa_bits);
    const UInt64 mask = ~((UInt64(1) << (mantissa_bits - kept)) - 1);
    return std::bit_cast<Float64>(bits & mask);
}

/// The number of bits for `precision` decimal digits as PostGIS counts them. It is not the `ceil(precision * log2(10))`
/// that one expects, but one more for some precisions starting from 31 (and one less for some starting from -31).
/// The formula is found by experiments: it gives the numbers of PostGIS for every precision from -307 to 322,
/// and outside of this range no number depends on the precision: either one bit or all of them are kept.
Int64 digitBits(Int64 precision)
{
    const Float64 digits = static_cast<Float64>(std::clamp<Int64>(precision, -400, 400));
    return static_cast<Int64>(std::ceil(digits * 3.32423 - 0.005));
}

/// The point at the distance from `end` on the continuation of the segment from `previous` to `end`.
Point extendSegment(const Point & previous, const Point & end, Float64 distance)
{
    Float64 dx = end.x - previous.x;
    Float64 dy = end.y - previous.y;
    const Float64 length = std::sqrt(dx * dx + dy * dy);
    const Float64 ratio = distance / length;
    if (TopologyDetail::isUsualLength(length) && TopologyDetail::isUsualLength(ratio)) [[likely]]
        return Point(end.x + dx * ratio, end.y + dy * ratio);

    /// The square of a tiny or of a huge difference of coordinates is not a number, and neither is the ratio
    /// of a distance to a length of another magnitude (a line of the length 1e-300 that is extended by 1).
    /// Only the direction of the segment matters, so the differences are divided by a power of two, and the distance
    /// by another one: these are the same operations with the same digits, and the result is the one of the formula
    /// above wherever that one has a result. A half of a huge difference is a number when the difference is not.
    if (!std::isfinite(dx) || !std::isfinite(dy))
    {
        dx = end.x * 0.5 - previous.x * 0.5;
        dy = end.y * 0.5 - previous.y * 0.5;
    }
    const int exponent_of_segment = std::ilogb(std::max(std::abs(dx), std::abs(dy)));
    const int exponent_of_distance = std::ilogb(distance);
    dx = std::scalbn(dx, -exponent_of_segment);
    dy = std::scalbn(dy, -exponent_of_segment);
    const Float64 unit_ratio = std::scalbn(distance, -exponent_of_distance) / std::sqrt(dx * dx + dy * dy);
    return Point(
        end.x + std::scalbn(dx * unit_ratio, exponent_of_distance),
        end.y + std::scalbn(dy * unit_ratio, exponent_of_distance));
}

void forceOrientation(const GeometryView & geometry, bool exterior_clockwise, Geometry & result)
{
    result.assign(geometry);
    if (result.dimension() != Dimension::Areal)
        return;

    Point * data = result.points.data();
    for (size_t polygon = 0; polygon < result.polygonCount(); ++polygon)
    {
        const size_t begin = result.polygonBegin(polygon);
        const size_t end = result.polygonEnd(polygon);
        for (size_t i = begin; i < end; ++i)
        {
            checkInterrupt();
            const bool must_be_clockwise = (i == begin) == exterior_clockwise;
            if (isRingClockwise(result.part(i)) != must_be_clockwise)
                reverseWithInterrupt(data + result.partBegin(i), data + result.partEnd(i));
        }
    }
}

bool isMultiType(GeometryType type)
{
    return type == GeometryType::MultiPoint || type == GeometryType::MultiLineString || type == GeometryType::MultiPolygon;
}

}


void addPoint(const GeometryView & line, const GeometryView & point, Geometry & result)
{
    addPointAt(line, point, -1, result);
}

void addPointAt(const GeometryView & line, const GeometryView & point, Int64 position, Geometry & result)
{
    const PointsView points = pointsOfLine(line);
    Point added;
    const bool has_point = pointOfArgument(point, added);

    result.clear(GeometryType::LineString);
    /// An empty point is not added, wherever it is asked to be.
    if (!has_point)
    {
        result.add(points);
        return;
    }

    const Int64 size = static_cast<Int64>(points.size());
    if (position < -1 || position > size)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The position to add a point at must be from 0 to {} (the number of points of the line), or -1 for the end, got {}",
            size, position);

    const size_t index = position == -1 ? points.size() : static_cast<size_t>(position);
    result.points.reserve(points.size() + 1);
    result.add(points.first(index));
    result.add(added);
    result.add(points.subspan(index));
}

void removePoint(const GeometryView & line, Int64 index, Geometry & result)
{
    const PointsView points = pointsOfLine(line);
    if (points.size() < 3)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot remove a point from a line of {} points: a line must have at least 2 points", points.size());
    if (index < 0 || index >= static_cast<Int64>(points.size()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The index of the point to remove must be from 0 to {}, got {}", points.size() - 1, index);

    result.clear(GeometryType::LineString);
    result.points.reserve(points.size() - 1);
    result.add(points.first(static_cast<size_t>(index)));
    result.add(points.subspan(static_cast<size_t>(index) + 1));
}

void setPoint(const GeometryView & line, Int64 index, const GeometryView & point, Geometry & result)
{
    const PointsView points = pointsOfLine(line);
    Point replacement;
    if (!pointOfArgument(point, replacement))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The point to set must not be an empty point");

    const Int64 size = static_cast<Int64>(points.size());
    const Int64 from_start = index < 0 ? index + size : index;
    if (from_start < 0 || from_start >= size)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The index of the point to set must be from {} to {} for a line of {} points, got {}", -size, size - 1, size, index);

    result.clear(GeometryType::LineString);
    result.add(points);
    result.points[static_cast<size_t>(from_start)] = replacement;
}

void reverse(const GeometryView & geometry, Geometry & result)
{
    result.assign(geometry);
    if (result.dimension() == Dimension::Pointlike)
        return;

    Point * data = result.points.data();
    for (size_t i = 0; i < result.partCount(); ++i)
    {
        checkInterrupt();
        reverseWithInterrupt(data + result.partBegin(i), data + result.partEnd(i));
    }
}

void forcePolygonCW(const GeometryView & geometry, Geometry & result)
{
    forceOrientation(geometry, true, result);
}

void forcePolygonCCW(const GeometryView & geometry, Geometry & result)
{
    forceOrientation(geometry, false, result);
}

void forceRHR(const GeometryView & geometry, Geometry & result)
{
    forceOrientation(geometry, true, result);
}

void multi(const GeometryView & geometry, Geometry & result)
{
    result.assign(geometry);
    result.wrapInMulti();
}

void collectionExtract(const GeometryView & geometry, Geometry & result)
{
    switch (geometry.type)
    {
        case GeometryType::MultiLineString:
            result.clear(GeometryType::MultiLineString);
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                if (part.size != 0)
                    result.addPart(part.points());
            }
            break;

        case GeometryType::MultiPolygon:
            result.clear(GeometryType::MultiPolygon);
            forEachPolygon(geometry, [&](std::span<const Part> rings)
            {
                if (rings.empty())
                    return;
                for (const Part & ring : rings)
                {
                    checkInterrupt();
                    result.addPart(ring.points());
                }
                result.endPolygon();
            });
            break;

        default:
            result.assign(geometry);
            break;
    }
}

void collectionExtractType(const GeometryView & geometry, Int64 type, Geometry & result)
{
    if (type < 0 || type > 3)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The type of the elements to extract must be 1 (points), 2 (lines) or 3 (polygons), got {}", type);

    const Dimension dimension = dimensionOf(geometry.type);
    const Dimension wanted = type == 1 ? Dimension::Pointlike : (type == 2 ? Dimension::Linear : Dimension::Areal);
    if (type == 0 || dimension == wanted)
    {
        collectionExtract(geometry, result);
        return;
    }

    /// Nothing of the type: the empty geometry of it.
    const bool is_multi = isMultiType(geometry.type);
    switch (wanted)
    {
        case Dimension::Pointlike:
            result.clear(is_multi ? GeometryType::MultiPoint : GeometryType::Point);
            break;
        case Dimension::Linear:
            result.clear(is_multi ? GeometryType::MultiLineString : GeometryType::LineString);
            break;
        case Dimension::Areal:
            result.clear(is_multi ? GeometryType::MultiPolygon : GeometryType::Polygon);
            break;
    }
}

void collectionHomogenize(const GeometryView & geometry, Geometry & result)
{
    if (isEmpty(geometry))
    {
        result.clear(geometry.type == GeometryType::Box ? GeometryType::Ring : geometry.type);
        return;
    }
    result.assign(geometry);
    result.unwrapSingle();
}

void normalize(const GeometryView & geometry, Geometry & result)
{
    switch (geometry.type)
    {
        case GeometryType::Point:
            result.assign(geometry);
            break;

        case GeometryType::MultiPoint:
            result.assign(geometry);
            /// Descending. Equal points can differ by the signs of zeros: the order of the bits makes the result
            /// independent of the algorithm of sorting.
            interruptibleSort(result.points.begin(), result.points.end(), [](const Point & a, const Point & b)
            {
                if (const int by_point = comparePoints(a, b))
                    return by_point > 0;
                const UInt64 a_x = std::bit_cast<UInt64>(a.x);
                const UInt64 b_x = std::bit_cast<UInt64>(b.x);
                return a_x != b_x ? a_x > b_x : std::bit_cast<UInt64>(a.y) > std::bit_cast<UInt64>(b.y);
            });
            break;

        case GeometryType::LineString:
            result.assign(geometry);
            normalizeLine(result.points.data(), result.points.size());
            break;

        case GeometryType::Ring:
        case GeometryType::Box:
            result.assign(geometry);
            result.points.resize(normalizeRing(result.points.data(), result.points.size(), true, false));
            break;

        case GeometryType::MultiLineString:
        {
            NormalizeScratch scratch;
            Geometry & lines = scratch.elements;
            lines.assign(geometry);
            for (size_t i = 0; i < lines.partCount(); ++i)
            {
                checkInterrupt();
                normalizeLine(lines.points.data() + lines.partBegin(i), lines.partEnd(i) - lines.partBegin(i));
            }

            /// Descending; the empty lines are the last, as they have the least number of points.
            Vector<size_t> & order = scratch.order;
            order.resize(lines.partCount());
            DB::iota(order.data(), order.size(), size_t(0));
            interruptibleSort(order.begin(), order.end(), [&](size_t a, size_t b)
            {
                const int by_points = compareSequences(lines.part(a), lines.part(b));
                return by_points != 0 ? by_points > 0 : a < b;
            });

            result.clear(GeometryType::MultiLineString);
            result.points.reserve(lines.points.size());
            for (size_t line : order)
            {
                checkInterrupt();
                result.addPart(lines.part(line));
            }
            break;
        }

        case GeometryType::Polygon:
        {
            NormalizeScratch scratch;
            result.clear(GeometryType::Polygon);
            if (!isEmpty(geometry))
                addNormalizedPolygon(geometry.parts, scratch, result);
            break;
        }

        case GeometryType::MultiPolygon:
        {
            NormalizeScratch scratch;
            Geometry & polygons = scratch.elements;
            polygons.clear(GeometryType::MultiPolygon);
            forEachPolygon(geometry, [&](std::span<const Part> rings)
            {
                addNormalizedPolygon(rings, scratch, polygons);
                polygons.endPolygon();
            });

            /// Descending; the empty polygons are the last.
            Vector<size_t> order(polygons.polygonCount());
            DB::iota(order.data(), order.size(), size_t(0));
            interruptibleSort(order.begin(), order.end(), [&](size_t a, size_t b)
            {
                const int by_rings = comparePolygons(polygons, a, b);
                return by_rings != 0 ? by_rings > 0 : a < b;
            });

            result.clear(GeometryType::MultiPolygon);
            result.points.reserve(polygons.points.size());
            for (size_t polygon : order)
            {
                for (size_t i = polygons.polygonBegin(polygon); i < polygons.polygonEnd(polygon); ++i)
                {
                    checkInterrupt();
                    result.addPart(polygons.part(i));
                }
                result.endPolygon();
            }
            break;
        }
    }
}

void removeRepeatedPoints(const GeometryView & geometry, Geometry & result)
{
    removeRepeatedPointsWithTolerance(geometry, 0, result);
}

void removeRepeatedPointsWithTolerance(const GeometryView & geometry, Float64 tolerance, Geometry & result)
{
    switch (geometry.type)
    {
        case GeometryType::Point:
            result.assign(geometry);
            break;
        case GeometryType::MultiPoint:
            removeRepeatedPointsOfMultiPoint(geometry, tolerance, result);
            break;
        default:
        {
            /// PostGIS removes the empty lines of a `MultiLineString` always, and the empty polygons of a `MultiPolygon`
            /// only if it removed a point.
            const EmptyElements empty_elements
                = geometry.type == GeometryType::MultiLineString ? EmptyElements::Drop : EmptyElements::Keep;
            rebuildParts(geometry, empty_elements, result, [&](PointsView points, bool is_ring)
            {
                addWithoutRepeatedPoints(points, is_ring ? 4 : 2, tolerance, result);
                return true;
            });

            if (geometry.type == GeometryType::MultiPolygon && result.points.size() != pointCount(geometry))
            {
                /// A polygon without rings ends where the previous polygon ends.
                size_t kept = 0;
                UInt64 previous_end = 0;
                for (const UInt64 end : result.polygon_ends)
                {
                    if (end != previous_end)
                    {
                        result.polygon_ends[kept] = end;
                        ++kept;
                    }
                    previous_end = end;
                }
                checkInterruptAfterPass(result.polygon_ends.size());
                result.polygon_ends.resize(kept);
            }
            break;
        }
    }
}

bool segmentize(const GeometryView & geometry, Float64 max_segment_length, Geometry & result)
{
    /// Points have no segments, and PostGIS does not look at the length for them.
    if (dimensionOf(geometry.type) == Dimension::Pointlike)
    {
        result.assign(geometry);
        return true;
    }

    if (max_segment_length <= 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The maximum length of a segment must be positive, got {}", max_segment_length);

    if (isEmpty(geometry))
    {
        result.assign(geometry);
        return true;
    }

    /// PostGIS counts the parts of a segment in `int`.
    const Float64 max_parts = 2147483647;
    bool has_too_many_parts = false;

    rebuildParts(geometry, EmptyElements::Keep, result, [&](PointsView points, bool)
    {
        if (has_too_many_parts || points.empty())
            return true;

        result.add(points[0]);
        for (size_t i = 1; i < points.size(); ++i)
        {
            checkInterruptAtStep(i);
            const Point & from = points[i - 1];
            const Point & to = points[i];
            const Float64 dx = to.x - from.x;
            const Float64 dy = to.y - from.y;
            const Float64 parts = std::ceil(std::sqrt(dx * dx + dy * dy) / max_segment_length);
            if (parts >= max_parts)
            {
                has_too_many_parts = true;
                return true;
            }

            /// Not for NaN: a segment with a coordinate that is NaN is not split.
            if (parts > 1)
            {
                const UInt64 count = static_cast<UInt64>(parts);
                if (result.points.size() + count > max_segmentize_points)
                    throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                        "Too many points are needed to make the segments not longer than {}: the maximum is {}",
                        max_segment_length, max_segmentize_points);
                checkInterrupt(count);

                const Float64 divisor = static_cast<Float64>(count);
                for (UInt64 j = 1; j < count; ++j)
                {
                    /// One segment can be split into millions of them.
                    checkInterruptAtStep(j);
                    const Float64 step = static_cast<Float64>(j);
                    const Point point(from.x + dx * step / divisor, from.y + dy * step / divisor);
                    if (!(point == result.points.back()))
                        result.add(point);
                }
            }

            /// PostGIS does not add a point that is equal to the previous one, but a line of two points keeps both.
            if (points.size() == 2 || !(to == result.points.back()))
                result.add(to);
        }
        return true;
    });

    return !has_too_many_parts;
}

namespace
{

/// Rounds the points of a geometry by `snap`, and removes the repeated points and what collapsed.
template <typename Snap>
void snapPoints(const GeometryView & geometry, Geometry & result, Snap && snap)
{
    if (dimensionOf(geometry.type) == Dimension::Pointlike)
    {
        result.assign(geometry);
        forEachWithInterrupt(result.points, [&](Point & point)
        {
            point = snap(point);
        });
        return;
    }

    rebuildParts(geometry, EmptyElements::Drop, result, [&](PointsView points, bool is_ring)
    {
        const size_t begin = result.points.size();
        for (size_t i = 0; i < points.size(); ++i)
        {
            checkInterruptAtStep(i);
            const Point snapped = snap(points[i]);
            if (result.points.size() == begin || !(snapped == result.points.back()))
                result.add(snapped);
        }
        /// What is left of a line or of a ring that collapsed is removed.
        const size_t min_points = is_ring ? 4 : 2;
        return result.points.size() - begin >= min_points;
    });
}

}

void snapToGrid(const GeometryView & geometry, Float64 size, Geometry & result)
{
    snapToGridWithOrigin(geometry, 0, 0, size, size, result);
}

void snapToGridXY(const GeometryView & geometry, Float64 size_x, Float64 size_y, Geometry & result)
{
    snapToGridWithOrigin(geometry, 0, 0, size_x, size_y, result);
}

void snapToGridWithOriginPoint(
    const GeometryView & geometry, const GeometryView & origin,
    Float64 size_x, Float64 size_y, Float64 /*size_z*/, Float64 /*size_m*/, Geometry & result)
{
    if (isEmpty(geometry))
    {
        result.assign(geometry);
        return;
    }
    Point point;
    if (origin.type != GeometryType::Point)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The origin of the grid must be a Point, got {}", geometryTypeName(origin.type));
    if (!pointOfArgument(origin, point))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The origin of the grid must not be an empty point");
    snapToGridWithOrigin(geometry, point.x, point.y, size_x, size_y, result);
}

void snapToGridWithOrigin(
    const GeometryView & geometry, Float64 origin_x, Float64 origin_y, Float64 size_x, Float64 size_y, Geometry & result)
{
    const GridAxis axis_x(origin_x, size_x);
    const GridAxis axis_y(origin_y, size_y);
    /// Without a grid the geometry is returned as it is. With a size that is negative or NaN the coordinate is not
    /// changed either, but the repeated points and what collapsed are removed, as PostGIS does.
    if (isEmpty(geometry) || (size_x == 0 && size_y == 0))
    {
        result.assign(geometry);
        return;
    }

    /// One pass over the coordinates tells whether the steps of the rounding are numbers of `Float64` for all of them.
    /// A geometry of a few points is not worth the pass: every result of its rounding is checked instead.
    bool has_finite_steps = false;
    if (geometry.parts.size() != 1 || geometry.parts[0].size > 4)
    {
        const Float64 magnitude = TopologyDetail::magnitudeOf(geometry);
        has_finite_steps = axis_x.hasFiniteSteps(magnitude) && axis_y.hasFiniteSteps(magnitude);
    }

    if (has_finite_steps)
    {
        snapPoints(geometry, result, [&](const Point & point)
        {
            return Point(axis_x.snap(point.x), axis_y.snap(point.y));
        });
    }
    else
    {
        snapPoints(geometry, result, [&](const Point & point)
        {
            return Point(axis_x.snapOfAnyMagnitude(point.x), axis_y.snapOfAnyMagnitude(point.y));
        });
    }
}

void flipCoordinates(const GeometryView & geometry, Geometry & result)
{
    result.assign(geometry);
    forEachWithInterrupt(result.points, [](Point & point) { std::swap(point.x, point.y); });
}

void swapOrdinates(const GeometryView & geometry, std::string_view ordinates, Geometry & result)
{
    if (ordinates.size() != 2)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The ordinates to swap must be two letters, each of them `x` or `y`, got '{}'", excerptForMessage(ordinates));

    auto index_of = [&](char letter)
    {
        if (letter == 'x' || letter == 'X')
            return 0;
        if (letter == 'y' || letter == 'Y')
            return 1;
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The ordinates to swap must be `x` or `y` (geometries have no other ordinates), got '{}'",
            excerptForMessage(ordinates));
    };

    const int first = index_of(ordinates[0]);
    const int second = index_of(ordinates[1]);
    result.assign(geometry);
    if (first != second)
        forEachWithInterrupt(result.points, [](Point & point) { std::swap(point.x, point.y); });
}

void scroll(const GeometryView & line, const GeometryView & point, Geometry & result)
{
    const PointsView points = pointsOfLine(line);
    Point start;
    if (!pointOfArgument(point, start))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The point to start the line from must not be an empty point");
    if (points.empty() || !(points.front() == points.back()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The line to scroll must be closed: its last point must be equal to the first one");

    const auto found = std::find(points.begin(), points.end(), start);
    checkInterruptAfterPass(points.size());
    if (found == points.end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The point to start the line from is not a point of the line");
    const size_t index = static_cast<size_t>(found - points.begin());

    /// The points from the new start to the one before the closing point, then from the old start to the new one.
    result.clear(GeometryType::LineString);
    result.points.reserve(points.size());
    result.add(points.subspan(index, points.size() - 1 - index));
    result.add(points.first(index + 1));
}

void quantizeCoordinates(const GeometryView & geometry, Int64 precision, Geometry & result)
{
    quantizeCoordinatesXY(geometry, precision, precision, result);
}

void quantizeCoordinatesXY(const GeometryView & geometry, Int64 precision_x, Int64 precision_y, Geometry & result)
{
    const Int64 digit_bits_x = digitBits(precision_x);
    const Int64 digit_bits_y = digitBits(precision_y);
    result.assign(geometry);
    forEachWithInterrupt(result.points, [&](Point & point)
    {
        point.x = quantizeCoordinate(point.x, digit_bits_x);
        point.y = quantizeCoordinate(point.y, digit_bits_y);
    });
}

void shiftLongitude(const GeometryView & geometry, Geometry & result)
{
    result.assign(geometry);
    forEachWithInterrupt(result.points, [](Point & point)
    {
        if (point.x < 0)
            point.x += 360;
        else if (point.x > 180)
            point.x -= 360;
    });
}

bool lineExtend(const GeometryView & line, Float64 distance_forward, Geometry & result)
{
    return lineExtendBoth(line, distance_forward, 0, result);
}

bool lineExtendBoth(const GeometryView & line, Float64 distance_forward, Float64 distance_backward, Geometry & result)
{
    const PointsView points = pointsOfLine(line);
    if (points.empty())
        return false;

    result.clear(GeometryType::LineString);

    /// A line without length has no direction, and it is returned whatever the distances are, as PostGIS does.
    /// It is a line whose points are all equal: the sum of the lengths of the segments is not asked, because
    /// the length of a segment of 1e-200 is zero for it.
    bool has_length = false;
    forEachIndexWithInterrupt(1, points.size(), [&](size_t i) { has_length |= !(points[i] == points.front()); });
    if (!has_length)
    {
        result.add(points);
        return true;
    }

    if (distance_forward < 0 || distance_backward < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The distances to extend a line by must not be negative, got {} and {}", distance_forward, distance_backward);

    /// A line that is extended further than the numbers reach has no last point.
    auto add_extension = [&](const Point & previous, const Point & end, Float64 distance)
    {
        const Point extension = extendSegment(previous, end, distance);
        if (!std::isfinite(extension.x) || !std::isfinite(extension.y))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The line that is extended by {} has coordinates that are not finite", distance);
        result.add(extension);
    };

    result.points.reserve(points.size() + 2);
    if (distance_backward > 0)
    {
        /// The first point that is not the start gives the direction.
        for (size_t i = 1; i < points.size(); ++i)
        {
            checkInterruptAtStep(i);
            if (!(points[i] == points.front()))
            {
                add_extension(points[i], points.front(), distance_backward);
                break;
            }
        }
    }
    result.add(points);
    if (distance_forward > 0)
    {
        for (size_t i = points.size() - 1; i > 0; --i)
        {
            checkInterruptAtStep(i);
            if (!(points[i - 1] == points.back()))
            {
                add_extension(points[i - 1], points.back(), distance_forward);
                break;
            }
        }
    }
    return true;
}

void removeSmallParts(const GeometryView & geometry, Float64 min_size_x, Float64 min_size_y, Geometry & result)
{
    if ((min_size_x <= 0 && min_size_y <= 0) || dimensionOf(geometry.type) == Dimension::Pointlike)
    {
        result.assign(geometry);
        return;
    }

    rebuildParts(geometry, EmptyElements::Drop, result, [&](PointsView points, bool)
    {
        if (points.empty())
            return false;

        Float64 x_min = points[0].x;
        Float64 x_max = points[0].x;
        Float64 y_min = points[0].y;
        Float64 y_max = points[0].y;
        forEachWithInterrupt(points, [&](const Point & point)
        {
            x_min = std::min(x_min, point.x);
            x_max = std::max(x_max, point.x);
            y_min = std::min(y_min, point.y);
            y_max = std::max(y_max, point.y);
        });
        if ((min_size_x > 0 && x_max - x_min < min_size_x) || (min_size_y > 0 && y_max - y_min < min_size_y))
            return false;

        result.add(points);
        return true;
    });
}

}

}
