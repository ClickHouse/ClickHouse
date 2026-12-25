#include <Common/Geometry/Simplify.h>

#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/TopologyScaling.h>

#include <Common/Exception.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

}

namespace DB::Geo
{

namespace
{

constexpr size_t no_index = std::numeric_limits<size_t>::max();

/// Calls `f(std::span<const Part> rings)` for every polygon of an areal geometry: a polygon without rings is given
/// as no rings.
template <typename F>
void forEachPolygon(const GeometryView & geometry, F && f)
{
    const std::span<const Part> parts = geometry.parts;
    size_t begin = 0;
    while (begin < parts.size())
    {
        checkInterrupt();
        size_t end = begin + 1;
        while (end < parts.size() && !parts[end].starts_polygon)
            ++end;
        checkInterruptAfterPass(end - begin);
        /// A polygon without rings is one empty exterior ring.
        if (end - begin == 1 && parts[begin].size == 0)
            f(parts.subspan(begin, 0));
        else
            f(parts.subspan(begin, end - begin));
        begin = end;
    }
}

/// The geometry as it is; a ring becomes a polygon, as in all results of this file.
void assignAsIs(const GeometryView & geometry, Geometry & result)
{
    result.assign(geometry);
    result.ringToPolygon();
}

/// The empty geometry of the type of the geometry, without elements.
void assignEmpty(const GeometryView & geometry, Geometry & result)
{
    result.clear(geometry.type == GeometryType::Ring || geometry.type == GeometryType::Box ? GeometryType::Polygon : geometry.type);
}

/// Douglas-Peucker.

struct SimplifyMemory
{
    Vector<UInt8> keep;
    Vector<std::pair<size_t, size_t>> stack;
};

/// What `ST_Simplify` does with the tolerance 0: a point is removed if it is exactly on the segment between
/// the last kept point and the next point of the line.
void appendWithoutCollinearPoints(PointsView points, Vector<Point> & out)
{
    const size_t n = points.size();
    out.push_back(points[0]);
    Point a = points[0];
    for (size_t i = 1; i + 1 < n; ++i)
    {
        checkInterruptAtStep(i);
        const Point & p = points[i];
        const Point & b = points[i + 1];
        bool keep = true;
        if (!(a == b))
        {
            const Float64 bax = b.x - a.x;
            const Float64 bay = b.y - a.y;
            const Float64 cax = p.x - a.x;
            const Float64 cay = p.y - a.y;
            const Float64 squared_length = bax * bax + bay * bay;
            const Float64 dot = cax * bax + cay * bay;
            const Float64 cross = bax * cay - bay * cax;
            keep = dot < 0 || dot > squared_length || cross != 0;
        }
        if (keep)
        {
            out.push_back(p);
            a = p;
        }
    }
    out.push_back(points[n - 1]);
}

/// The points of a range `(i, j)` are compared by the squares of their distances to the segment multiplied by
/// the square of its length, which needs neither a division nor a square root; the first of the farthest points
/// splits the range, and the left part is processed before the right one. This order matters when `min_points`
/// forces points to be kept. All of that is what the reference implementation does: the results are the same
/// point for point. The recursion is replaced by a stack of ranges.
void appendDouglasPeucker(PointsView points, Float64 tolerance, size_t min_points, SimplifyMemory & memory, Vector<Point> & out)
{
    const size_t n = points.size();
    Vector<UInt8> & keep = memory.keep;
    assignWithInterrupt(keep, n, 0);
    keep[0] = 1;
    keep[n - 1] = 1;
    size_t kept = 2;

    const Float64 squared_tolerance = tolerance * tolerance;
    auto & stack = memory.stack;
    stack.clear();
    stack.emplace_back(0, n - 1);
    while (!stack.empty())
    {
        const auto [i, j] = stack.back();
        stack.pop_back();
        if (j - i < 2)
            continue;

        /// Every range is searched for its farthest point, and the ranges can shrink by one point at a time.
        /// The search of a range of millions of points looks at the query in its loop as well.
        checkInterrupt(j - i);
        const Point & a = points[i];
        const Point & b = points[j];
        const Float64 bax = b.x - a.x;
        const Float64 bay = b.y - a.y;
        const Float64 squared_length = bax * bax + bay * bay;

        Float64 best = -1;
        size_t split = no_index;
        Float64 threshold = 0;
        if (squared_length < std::numeric_limits<Float64>::epsilon())
        {
            /// The ends of the range are (almost) one point: the distances to it.
            forEachIndexWithInterrupt(i + 1, j, [&](size_t k)
            {
                const Float64 cax = points[k].x - a.x;
                const Float64 cay = points[k].y - a.y;
                const Float64 distance = cax * cax + cay * cay;
                if (distance > best)
                {
                    best = distance;
                    split = k;
                }
            });
            threshold = squared_tolerance;
        }
        else
        {
            forEachIndexWithInterrupt(i + 1, j, [&](size_t k)
            {
                const Point & p = points[k];
                const Float64 cax = p.x - a.x;
                const Float64 cay = p.y - a.y;
                const Float64 dot = cax * bax + cay * bay;
                Float64 distance = 0;
                if (dot <= 0)
                {
                    distance = (cax * cax + cay * cay) * squared_length;
                }
                else if (dot >= squared_length)
                {
                    const Float64 cbx = p.x - b.x;
                    const Float64 cby = p.y - b.y;
                    distance = (cbx * cbx + cby * cby) * squared_length;
                }
                else
                {
                    const Float64 cross = bax * cay - bay * cax;
                    distance = cross * cross;
                }
                if (distance > best)
                {
                    best = distance;
                    split = k;
                }
            });
            threshold = squared_tolerance * squared_length;
        }

        /// `split` is not set if all distances are NaN (the coordinates overflow): then nothing is kept, as in PostGIS.
        if (split != no_index && (best > threshold || kept < min_points))
        {
            keep[split] = 1;
            ++kept;
            stack.emplace_back(split, j);
            stack.emplace_back(i, split);
        }
    }

    for (size_t i = 0; i < n; ++i)
    {
        checkInterruptAtStep(i);
        if (keep[i])
            out.push_back(points[i]);
    }
}

void appendSimplified(PointsView points, Float64 tolerance, size_t min_points, SimplifyMemory & memory, Vector<Point> & out)
{
    if (points.size() < 3)
        out.insert(out.end(), points.begin(), points.end());
    else if (tolerance == 0 && min_points <= 2)
        appendWithoutCollinearPoints(points, out);
    else
        appendDouglasPeucker(points, tolerance, min_points, memory, out);
}

/// Returns false, with nothing appended, if the line is two equal points after simplification (or was before it).
/// `is_modified` is set if the simplification removed a point.
bool appendSimplifiedLine(
    PointsView line, Float64 tolerance, bool preserve_collapsed, SimplifyMemory & memory, Vector<Point> & out, bool & is_modified)
{
    const size_t begin = out.size();
    appendSimplified(line, tolerance, 2, memory, out);
    if (out.size() - begin != line.size())
        is_modified = true;
    if (!preserve_collapsed && out.size() - begin == 2 && out[begin] == out[begin + 1])
    {
        out.resize(begin);
        return false;
    }
    return true;
}

/// Returns false, with nothing appended, if the exterior ring has less than four points after simplification.
/// `is_modified` is set if the simplification removed a point.
bool appendSimplifiedPolygon(
    std::span<const Part> rings, Float64 tolerance, bool preserve_collapsed, SimplifyMemory & memory, Geometry & result, bool & is_modified)
{
    for (size_t ring = 0; ring < rings.size(); ++ring)
    {
        checkInterrupt();
        const size_t begin = result.points.size();
        /// Only the exterior ring is protected from collapsing: the holes use the filter of collinear points
        /// with the tolerance 0 even when the exterior ring does not.
        const size_t min_points = preserve_collapsed && ring == 0 ? 4 : 0;
        appendSimplified(rings[ring].points(), tolerance, min_points, memory, result.points);
        if (result.points.size() - begin != rings[ring].size)
            is_modified = true;
        if (result.points.size() - begin < 4)
        {
            result.points.resize(begin);
            /// Without the exterior ring there is no polygon. Nothing of it was appended yet.
            if (ring == 0)
                return false;
            continue;
        }
        result.endPart();
    }
    return true;
}

/// Visvalingam-Whyatt.

/// The reference implementation keeps the areas of the end points as the largest `float`, and fails with an internal
/// error on the triangles that are larger (coordinates around 1e19). Here such triangles have this area too,
/// so their points are never removed.
constexpr Float64 max_effective_area = static_cast<Float64>(std::numeric_limits<Float32>::max());

Float64 triangleArea(const Point & p0, const Point & p1, const Point & p2)
{
    const Float64 area = std::abs(0.5 * ((p1.x - p0.x) * (p2.y - p1.y) - (p1.x - p2.x) * (p0.y - p1.y)));
    /// Also for NaN.
    return area < max_effective_area ? area : max_effective_area;
}

struct EffectiveAreaMemory
{
    Vector<Float64> area;
    Vector<Float64> effective;
    Vector<size_t> heap;
    Vector<size_t> position;
    Vector<size_t> previous;
    Vector<size_t> next;
};

/// A binary heap of the points by the areas of their triangles. Which of the points with equal areas is removed
/// first changes the result, so the heap is the one of the reference implementation: it starts as the points sorted
/// by area (stable), and an element moves only past the elements that are strictly greater or strictly less.
class AreaHeap
{
public:
    explicit AreaHeap(EffectiveAreaMemory & memory_)
        : area(memory_.area), heap(memory_.heap), position(memory_.position)
    {
        const size_t n = area.size();
        resizeWithInterrupt(heap, n);
        resizeWithInterrupt(position, n);
        forEachIndexWithInterrupt(0, n, [&](size_t i) { heap[i] = i; });
        /// The same order as of a stable sort by area. The areas are not NaN.
        interruptibleSort(heap.begin(), heap.end(), [&](size_t a, size_t b) { return area[a] < area[b] || (area[a] == area[b] && a < b); });
        for (size_t i = 0; i < n; ++i)
        {
            checkInterruptAtStep(i);
            position[heap[i]] = i;
        }
        size = n;
    }

    [[nodiscard]] bool empty() const { return size == 0; }

    size_t pop()
    {
        const size_t top = heap[0];
        --size;
        if (size != 0)
        {
            place(0, heap[size]);
            moveDown(0);
        }
        return top;
    }

    /// After the area of the point changed from `old_area`.
    void update(size_t point, Float64 old_area)
    {
        if (area[point] < old_area)
            moveUp(position[point]);
        else
            moveDown(position[point]);
    }

private:
    void place(size_t at, size_t point)
    {
        heap[at] = point;
        position[point] = at;
    }

    void swap(size_t a, size_t b)
    {
        const size_t point = heap[a];
        place(a, heap[b]);
        place(b, point);
    }

    void moveUp(size_t at)
    {
        while (at > 0)
        {
            const size_t parent = (at - 1) / 2;
            if (!(area[heap[at]] < area[heap[parent]]))
                break;
            swap(at, parent);
            at = parent;
        }
    }

    void moveDown(size_t at)
    {
        while (true)
        {
            const size_t left = 2 * at + 1;
            if (left >= size)
                break;
            const size_t right = left + 1;
            size_t child = left;
            if (right < size && area[heap[right]] < area[heap[left]])
                child = right;
            if (!(area[heap[child]] < area[heap[at]]))
                break;
            swap(at, child);
            at = child;
        }
    }

    const Vector<Float64> & area;
    Vector<size_t> & heap;
    Vector<size_t> & position;
    size_t size = 0;
};

/// The effective areas of the points of a line of at least three points, to `memory.effective`.
/// The removal stops when `min_points` points are left: the rest keeps the largest area.
void calculateEffectiveAreas(PointsView points, size_t min_points, EffectiveAreaMemory & memory)
{
    const size_t n = points.size();
    Vector<Float64> & area = memory.area;
    assignWithInterrupt(area, n, max_effective_area);
    forEachIndexWithInterrupt(1, n - 1, [&](size_t i) { area[i] = triangleArea(points[i - 1], points[i], points[i + 1]); });
    assignWithInterrupt(memory.effective, n, max_effective_area);

    Vector<size_t> & previous = memory.previous;
    Vector<size_t> & next = memory.next;
    resizeWithInterrupt(previous, n);
    resizeWithInterrupt(next, n);
    forEachIndexWithInterrupt(0, n, [&](size_t i)
    {
        previous[i] = i == 0 ? 0 : i - 1; /// Not used for the first point.
        next[i] = i + 1;
    });

    AreaHeap heap(memory);
    size_t remaining = n;
    while (!heap.empty() && remaining > min_points)
    {
        checkInterrupt();
        const size_t point = heap.pop();
        /// An end point is the smallest: only the triangles of the largest area are left.
        if (point == 0 || point == n - 1)
            break;
        const Float64 removed_area = area[point];
        memory.effective[point] = removed_area;
        --remaining;

        const size_t before = previous[point];
        const size_t after = next[point];
        next[before] = after;
        previous[after] = before;
        for (const size_t neighbor : {before, after})
        {
            if (neighbor == 0 || neighbor == n - 1)
                continue;
            const Float64 old_area = area[neighbor];
            Float64 new_area = triangleArea(points[previous[neighbor]], points[neighbor], points[next[neighbor]]);
            /// A point is not removed before a point with a smaller triangle that was removed already.
            new_area = std::max(new_area, removed_area);
            area[neighbor] = new_area;
            heap.update(neighbor, old_area);
        }
    }
}

void appendSimplifiedVW(PointsView points, Float64 tolerance, size_t min_points, EffectiveAreaMemory & memory, Vector<Point> & out)
{
    if (points.size() < 3)
    {
        out.insert(out.end(), points.begin(), points.end());
        return;
    }
    calculateEffectiveAreas(points, min_points, memory);
    for (size_t i = 0; i < points.size(); ++i)
    {
        checkInterruptAtStep(i);
        if (memory.effective[i] >= tolerance)
            out.push_back(points[i]);
    }
}

/// Returns false, with nothing appended, if the exterior ring has less than four points after simplification.
bool appendSimplifiedPolygonVW(std::span<const Part> rings, Float64 tolerance, EffectiveAreaMemory & memory, Geometry & result)
{
    const size_t parts_begin = result.part_ends.size();
    for (size_t ring = 0; ring < rings.size(); ++ring)
    {
        checkInterrupt();
        const size_t begin = result.points.size();
        appendSimplifiedVW(rings[ring].points(), tolerance, ring == 0 ? 4 : 2, memory, result.points);
        if (result.points.size() - begin < 4)
        {
            result.points.resize(begin);
            if (ring == 0)
            {
                result.part_ends.resize(parts_begin);
                return false;
            }
            continue;
        }
        result.endPart();
    }
    return true;
}

/// Chaikin.

/// The point at a quarter of the way from `a` to `b`.
inline Point quarterOfTheWay(const Point & a, const Point & b)
{
    return Point(a.x + 0.25 * (b.x - a.x), a.y + 0.25 * (b.y - a.y));
}

/// The same for the coordinates at the two ends of the range of `Float64` (-1e308 and 1e308): their difference
/// is not a number of it, but the difference of their quarters is one, and it has the same digits.
inline Float64 quarterOfTheWayBetweenTheEnds(Float64 a, Float64 b)
{
    const Float64 difference = b - a;
    if (std::isfinite(difference))
        return a + 0.25 * difference;
    return a + (0.25 * b - 0.25 * a);
}

inline Point quarterOfTheWayBetweenTheEnds(const Point & a, const Point & b)
{
    return Point(quarterOfTheWayBetweenTheEnds(a.x, b.x), quarterOfTheWayBetweenTheEnds(a.y, b.y));
}

/// The coordinates below it have differences that are numbers of `Float64`.
constexpr Float64 least_magnitude_of_infinite_differences = 0x1p1023;

/// One iteration on a line: the end points stay.
template <typename Quarter>
void smoothLineWith(const Vector<Point> & in, Vector<Point> & out, Quarter && quarter)
{
    out.clear();
    const size_t n = in.size();
    if (n < 2)
    {
        out.insert(out.end(), in.begin(), in.end());
        return;
    }
    /// The memory of the result at once: an array of millions of points is not copied while it grows.
    out.reserve(2 * n);
    out.push_back(in[0]);
    /// Every iteration doubles the number of the points. A long line looks at the query in its loop;
    /// the short lines of a geometry of many lines are counted.
    checkInterrupt(n & (interrupt_period - 1));
    for (size_t i = 0; i + 1 < n; ++i)
    {
        checkInterruptAtStep(i);
        const Point & a = in[i];
        const Point & b = in[i + 1];
        if (i != 0)
            out.push_back(quarter(a, b));
        if (i + 2 != n)
            out.push_back(quarter(b, a));
    }
    out.push_back(in[n - 1]);
}

/// One iteration on a closed ring: every vertex is replaced, and the ring is closed with its new first point.
template <typename Quarter>
void smoothRingWith(const Vector<Point> & in, Vector<Point> & out, Quarter && quarter)
{
    out.clear();
    const size_t n = in.size();
    if (n < 2)
    {
        out.insert(out.end(), in.begin(), in.end());
        return;
    }
    out.reserve(2 * n);
    checkInterrupt(n & (interrupt_period - 1));
    for (size_t i = 0; i + 1 < n; ++i)
    {
        checkInterruptAtStep(i);
        const Point & a = in[i];
        const Point & b = in[i + 1];
        out.push_back(quarter(a, b));
        out.push_back(quarter(b, a));
    }
    out.push_back(out[0]);
}

/// `between_the_ends`: the geometry has coordinates whose differences can be not numbers of `Float64`.
/// The points of an iteration are between the points of the line, so it is known for all iterations at once.
void smoothLine(const Vector<Point> & in, Vector<Point> & out, bool between_the_ends)
{
    if (!between_the_ends) [[likely]]
        smoothLineWith(in, out, [](const Point & a, const Point & b) { return quarterOfTheWay(a, b); });
    else
        smoothLineWith(in, out, [](const Point & a, const Point & b) { return quarterOfTheWayBetweenTheEnds(a, b); });
}

void smoothRing(const Vector<Point> & in, Vector<Point> & out, bool between_the_ends)
{
    if (!between_the_ends) [[likely]]
        smoothRingWith(in, out, [](const Point & a, const Point & b) { return quarterOfTheWay(a, b); });
    else
        smoothRingWith(in, out, [](const Point & a, const Point & b) { return quarterOfTheWayBetweenTheEnds(a, b); });
}

void chaikinSmoothingImpl(const GeometryView & geometry, Int64 iterations, bool preserve_end_points, Geometry & result)
{
    /// The geometries of points are returned before the number of iterations is checked.
    if (geometry.type == GeometryType::Point || geometry.type == GeometryType::MultiPoint)
    {
        result.assign(geometry);
        return;
    }

    if (iterations < 1 || iterations > 5)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Number of iterations must be between 1 and 5, got {}", iterations);

    /// A geometry of empty elements only loses them, but they stay next to the elements that are not empty.
    if (isEmpty(geometry))
    {
        assignEmpty(geometry, result);
        return;
    }

    const bool is_areal = geometry.dimension == Dimension::Areal;
    /// One pass over the coordinates instead of a check of every difference of every iteration.
    const bool between_the_ends = !(TopologyDetail::magnitudeOf(geometry) < least_magnitude_of_infinite_differences);
    Vector<Point> buffer;
    Vector<Point> other_buffer;
    auto append_smoothed = [&](PointsView points)
    {
        buffer.clear();
        appendWithInterrupt(buffer, points);
        for (Int64 i = 0; i < iterations; ++i)
        {
            if (is_areal && !preserve_end_points)
                smoothRing(buffer, other_buffer, between_the_ends);
            else
                smoothLine(buffer, other_buffer, between_the_ends);
            buffer.swap(other_buffer);
        }
        result.add(PointsView(buffer.data(), buffer.size()));
        /// The copy of a line that five iterations have made 32 times longer.
        checkInterrupt(buffer.size());
    };

    switch (geometry.type)
    {
        case GeometryType::Point:
        case GeometryType::MultiPoint:
            break;

        case GeometryType::LineString:
            result.clear(GeometryType::LineString);
            for (const Part & part : geometry.parts)
                append_smoothed(part.points());
            break;

        case GeometryType::MultiLineString:
            result.clear(GeometryType::MultiLineString);
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                append_smoothed(part.points());
                result.endPart();
            }
            break;

        case GeometryType::Ring:
        case GeometryType::Box:
        case GeometryType::Polygon:
            result.clear(GeometryType::Polygon);
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                if (part.size == 0)
                    continue;
                append_smoothed(part.points());
                result.endPart();
            }
            break;

        case GeometryType::MultiPolygon:
            result.clear(GeometryType::MultiPolygon);
            forEachPolygon(geometry, [&](std::span<const Part> rings)
            {
                for (const Part & part : rings)
                {
                    checkInterrupt();
                    if (part.size == 0)
                        continue;
                    append_smoothed(part.points());
                    result.endPart();
                }
                result.endPolygon();
            });
            break;
    }
}

}

bool simplifyPreserveCollapsed(const GeometryView & geometry, Float64 tolerance, bool preserve_collapsed, Geometry & result)
{
    if (geometry.dimension == Dimension::Pointlike || isEmpty(geometry))
    {
        assignAsIs(geometry, result);
        return true;
    }

    /// The distances are compared as squares of cross products and as squared distances multiplied by squared
    /// lengths, which are products of four differences of coordinates: with coordinates of extreme magnitudes
    /// they are infinite or have no digits. Such coordinates are moved to the usual ones and back (`TopologyScaling.h`).
    if (const int shift = TopologyDetail::extremeShift(TopologyDetail::magnitudeOf(geometry), TopologyDetail::usual_exponent_of_four);
        shift != 0) [[unlikely]]
    {
        const TopologyDetail::ShiftedGeometry shifted(geometry, shift);
        const bool has_result
            = simplifyPreserveCollapsed(shifted.view, TopologyDetail::shiftLength(tolerance, shift), preserve_collapsed, result);
        TopologyDetail::shiftPoints(result.points, -shift);
        return has_result;
    }

    SimplifyMemory memory;
    bool is_modified = false;
    /// The geometry has an element that did not collapse.
    bool has_element = false;

    switch (geometry.type)
    {
        case GeometryType::Point:
        case GeometryType::MultiPoint:
            break;

        case GeometryType::LineString:
            result.clear(GeometryType::LineString);
            for (const Part & part : geometry.parts)
                if (appendSimplifiedLine(part.points(), tolerance, preserve_collapsed, memory, result.points, is_modified))
                    has_element = true;
            break;

        case GeometryType::Ring:
        case GeometryType::Box:
        case GeometryType::Polygon:
            result.clear(GeometryType::Polygon);
            has_element = appendSimplifiedPolygon(geometry.parts, tolerance, preserve_collapsed, memory, result, is_modified);
            break;

        case GeometryType::MultiLineString:
            result.clear(GeometryType::MultiLineString);
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                if (part.size != 0
                    && appendSimplifiedLine(part.points(), tolerance, preserve_collapsed, memory, result.points, is_modified))
                {
                    result.endPart();
                    has_element = true;
                }
            }
            break;

        case GeometryType::MultiPolygon:
            result.clear(GeometryType::MultiPolygon);
            forEachPolygon(geometry, [&](std::span<const Part> rings)
            {
                if (!rings.empty() && appendSimplifiedPolygon(rings, tolerance, preserve_collapsed, memory, result, is_modified))
                {
                    result.endPolygon();
                    has_element = true;
                }
            });
            break;
    }

    /// If the simplification removed no point, the geometry is returned as it is: with its empty elements
    /// and with the lines of two equal points, which are removed otherwise.
    if (!is_modified)
    {
        assignAsIs(geometry, result);
        return true;
    }
    return has_element;
}

bool simplify(const GeometryView & geometry, Float64 tolerance, Geometry & result)
{
    return simplifyPreserveCollapsed(geometry, tolerance, false, result);
}

bool simplifyVW(const GeometryView & geometry, Float64 area_tolerance, Geometry & result)
{
    if (geometry.dimension == Dimension::Pointlike)
    {
        result.assign(geometry);
        return true;
    }
    /// A geometry of empty elements only loses them, but they stay next to the elements that are not empty.
    if (isEmpty(geometry))
    {
        assignEmpty(geometry, result);
        return true;
    }

    EffectiveAreaMemory memory;

    switch (geometry.type)
    {
        case GeometryType::Point:
        case GeometryType::MultiPoint:
            return true;

        case GeometryType::LineString:
            result.clear(GeometryType::LineString);
            for (const Part & part : geometry.parts)
                appendSimplifiedVW(part.points(), area_tolerance, 2, memory, result.points);
            return true;

        case GeometryType::MultiLineString:
            /// The lines stay in the collection even if they become empty.
            result.clear(GeometryType::MultiLineString);
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                appendSimplifiedVW(part.points(), area_tolerance, 2, memory, result.points);
                result.endPart();
            }
            return true;

        case GeometryType::Ring:
        case GeometryType::Box:
        case GeometryType::Polygon:
            result.clear(GeometryType::Polygon);
            return appendSimplifiedPolygonVW(geometry.parts, area_tolerance, memory, result);

        case GeometryType::MultiPolygon:
            /// The polygons that collapse are removed, the empty ones stay, and the collection is returned even if it is empty.
            result.clear(GeometryType::MultiPolygon);
            forEachPolygon(geometry, [&](std::span<const Part> rings)
            {
                if (rings.empty() || appendSimplifiedPolygonVW(rings, area_tolerance, memory, result))
                    result.endPolygon();
            });
            return true;
    }
    return true;
}

void chaikinSmoothing(const GeometryView & geometry, Geometry & result)
{
    chaikinSmoothingImpl(geometry, 1, false, result);
}

void chaikinSmoothingIterations(const GeometryView & geometry, Int64 iterations, Geometry & result)
{
    chaikinSmoothingImpl(geometry, iterations, false, result);
}

void chaikinSmoothingPreserveEndPoints(const GeometryView & geometry, Int64 iterations, bool preserve_end_points, Geometry & result)
{
    chaikinSmoothingImpl(geometry, iterations, preserve_end_points, result);
}

}
