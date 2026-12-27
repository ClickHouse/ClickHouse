#include <Common/Geometry/Centroid.h>

#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/Predicates.h>
#include <Common/Geometry/TopologyScaling.h>

#include <algorithm>
#include <cmath>
#include <functional>
#include <limits>

namespace DB::Geo
{

namespace
{

inline Float64 pointDistance(const Point & a, const Point & b)
{
    const Float64 dx = a.x - b.x;
    const Float64 dy = a.y - b.y;
    return std::sqrt(dx * dx + dy * dy);
}

/// `Orientation.isCCW` of JTS: the orientation of a ring by the turn at its highest point.
/// False for a ring that is flat or does not have three different points.
bool isCounterClockwise(PointsView ring)
{
    if (ring.size() < 4)
        return false;

    /// The number of points without the closing one.
    const size_t count = ring.size() - 1;

    /// The first highest point after a lower one: the end of a rising segment.
    Point up_high = ring[0];
    Point up_low;
    Float64 previous_y = up_high.y;
    size_t up_high_index = 0;
    for (size_t i = 1; i <= count; ++i)
    {
        checkInterruptAtStep(i);
        const Float64 y = ring[i].y;
        if (y > previous_y && y >= up_high.y)
        {
            up_high = ring[i];
            up_high_index = i;
            up_low = ring[i - 1];
        }
        previous_y = y;
    }

    /// The ring is flat.
    if (up_high_index == 0)
        return false;

    /// The next lower point after the high one: the end of a falling segment.
    size_t down_low_index = up_high_index;
    for (size_t step = 0; step < count; ++step)
    {
        checkInterruptAtStep(step);
        down_low_index = (down_low_index + 1) % count;
        if (down_low_index == up_high_index || ring[down_low_index].y != up_high.y)
            break;
    }

    const Point & down_low = ring[down_low_index];
    const Point & down_high = ring[down_low_index > 0 ? down_low_index - 1 : count - 1];

    if (up_high == down_high)
    {
        /// A pointed cap. It tells nothing if its sides coincide.
        if (up_low == up_high || down_low == up_high || up_low == down_low)
            return false;
        return sideExact(up_low, up_high, down_low) > 0;
    }

    /// A flat cap: its direction is the orientation.
    return down_high.x - up_high.x < 0;
}

/// `Centroid` of JTS.
class CentroidSums
{
public:
    void addPoint(const Point & point)
    {
        point_count += 1;
        point_sum.x += point.x;
        point_sum.y += point.y;
    }

    void addLine(PointsView points)
    {
        Float64 line_length = 0;
        for (size_t i = 0; i + 1 < points.size(); ++i)
        {
            checkInterruptAtStep(i);
            const Float64 segment_length = pointDistance(points[i], points[i + 1]);
            if (segment_length == 0)
                continue;

            line_length += segment_length;

            const Float64 middle_x = (points[i].x + points[i + 1].x) / 2;
            line_sum.x += segment_length * middle_x;
            const Float64 middle_y = (points[i].y + points[i + 1].y) / 2;
            line_sum.y += segment_length * middle_y;
        }
        total_length += line_length;
        if (line_length == 0 && !points.empty())
            addPoint(points[0]);
    }

    /// The area is cut into triangles with one common point, the first point of the exterior ring of the polygon.
    void addRing(PointsView points, bool is_exterior)
    {
        if (is_exterior && !points.empty())
            base = points[0];

        const bool is_positive = is_exterior ? !isCounterClockwise(points) : isCounterClockwise(points);
        const Float64 sign = is_positive ? 1.0 : -1.0;
        for (size_t i = 0; i + 1 < points.size(); ++i)
        {
            checkInterruptAtStep(i);
            const Point & p2 = points[i];
            const Point & p3 = points[i + 1];
            const Float64 triple_x = base.x + p2.x + p3.x;
            const Float64 triple_y = base.y + p2.y + p3.y;
            const Float64 double_area = (p2.x - base.x) * (p3.y - base.y) - (p3.x - base.x) * (p2.y - base.y);
            area_sum.x += sign * double_area * triple_x;
            area_sum.y += sign * double_area * triple_y;
            double_area_sum += sign * double_area;
        }
        addLine(points);
    }

    /// The sums of an area are numbers of the usual magnitudes: products of three coordinates neither overflowed in them
    /// nor came to the smallest numbers, where the digits of a product are lost. Sums that are zero are not such
    /// either: the area of a polygon with coordinates of 1e-170 is zero for these sums.
    [[nodiscard]] bool hasUsualAreaSums() const
    {
        constexpr Float64 least = 0x1p-700;
        const auto is_usual = [](Float64 sum) { return std::fabs(sum) >= least && std::isfinite(sum); };
        return is_usual(double_area_sum) && is_usual(area_sum.x) && is_usual(area_sum.y);
    }

    bool get(Point & result) const
    {
        if (std::fabs(double_area_sum) > 0)
        {
            result.x = area_sum.x / 3 / double_area_sum;
            result.y = area_sum.y / 3 / double_area_sum;
        }
        else if (total_length > 0)
        {
            result.x = line_sum.x / total_length;
            result.y = line_sum.y / total_length;
        }
        else if (point_count > 0)
        {
            result.x = point_sum.x / point_count;
            result.y = point_sum.y / point_count;
        }
        else
            return false;
        return true;
    }

private:
    Point base;
    Float64 double_area_sum = 0;
    /// The sum of the centroids of the triangles multiplied by 3 and by their doubled areas.
    Point area_sum;

    Point line_sum;
    Float64 total_length = 0;

    Float64 point_count = 0;
    Point point_sum;
};

/// Calls `f(begin, end)` for the parts of every polygon that has an exterior ring with points.
template <typename F>
void forEachPolygon(const GeometryView & geometry, F && f)
{
    const size_t part_count = geometry.parts.size();
    size_t begin = 0;
    while (begin < part_count)
    {
        /// A geometry can have millions of polygons: a polygon is a step.
        checkInterrupt();
        size_t end = begin + 1;
        while (end < part_count && !geometry.parts[end].starts_polygon)
            ++end;
        if (geometry.parts[begin].size != 0)
            f(begin, end);
        begin = end;
    }
}

/// `InteriorPointPoint` and `InteriorPointLine` of JTS: the nearest to the centroid.
class NearestToCentroid
{
public:
    explicit NearestToCentroid(const Point & centroid_) : centroid(centroid_) {}

    void add(const Point & point)
    {
        const Float64 distance = pointDistance(point, centroid);
        if (distance < min_distance)
        {
            nearest = point;
            min_distance = distance;
            found = true;
        }
    }

    bool get(Point & result) const
    {
        if (found)
            result = nearest;
        return found;
    }

private:
    Point centroid;
    Point nearest;
    Float64 min_distance = std::numeric_limits<Float64>::max();
    bool found = false;
};

/// `InteriorPointArea` of JTS for one polygon: the parts `[begin, end)`.
class InteriorPointOfPolygon
{
public:
    InteriorPointOfPolygon(const GeometryView & geometry_, size_t begin_, size_t end_, Vector<Float64> & crossings_)
        : geometry(geometry_), begin(begin_), end(end_), crossings(crossings_)
    {
    }

    void process()
    {
        const PointsView shell = geometry.parts[begin].points();
        point = shell[0];
        scan_y = findScanLine(shell);

        crossings.clear();
        for (size_t i = begin; i < end; ++i)
        {
            checkInterrupt();
            scanRing(geometry.parts[i].points());
        }

        /// A polygon of zero area has no crossings. A ring of millions of points can cross the line as many times.
        interruptibleSort(crossings.begin(), crossings.end(), std::less<>());
        for (size_t i = 0; i + 1 < crossings.size(); i += 2)
        {
            checkInterruptAtStep(i / 2);
            const Float64 x1 = crossings[i];
            const Float64 x2 = crossings[i + 1];
            const Float64 section_width = x2 - x1;
            if (section_width > width)
            {
                width = section_width;
                point = Point((x1 + x2) / 2.0, scan_y);
            }
        }
    }

    [[nodiscard]] Float64 getWidth() const { return width; }
    [[nodiscard]] const Point & getPoint() const { return point; }

private:
    const GeometryView & geometry;
    size_t begin;
    size_t end;
    Vector<Float64> & crossings;

    Float64 scan_y = 0;
    Float64 width = 0;
    Point point;

    /// Halfway between the vertices that are the nearest to the middle of the bounding box from above and from below.
    [[nodiscard]] Float64 findScanLine(PointsView shell) const
    {
        Float64 high = shell[0].y;
        Float64 low = shell[0].y;
        forEachWithInterrupt(shell, [&](const Point & p)
        {
            high = std::max(high, p.y);
            low = std::min(low, p.y);
        });
        const Float64 centre = (low + high) / 2.0;

        for (size_t i = begin; i < end; ++i)
        {
            checkInterrupt();
            forEachWithInterrupt(geometry.parts[i].points(), [&](const Point & p)
            {
                if (p.y <= centre)
                    low = std::max(low, p.y);
                else if (p.y < high)
                    high = p.y;
            });
        }
        return (high + low) / 2.0;
    }

    void scanRing(PointsView ring)
    {
        if (ring.empty())
            return;

        /// A ring that does not reach the line is skipped.
        Float64 min_y = ring[0].y;
        Float64 max_y = ring[0].y;
        forEachWithInterrupt(ring, [&](const Point & p)
        {
            min_y = std::min(min_y, p.y);
            max_y = std::max(max_y, p.y);
        });
        if (scan_y < min_y || scan_y > max_y)
            return;

        for (size_t i = 1; i < ring.size(); ++i)
        {
            checkInterruptAtStep(i);
            addCrossing(ring[i - 1], ring[i]);
        }
    }

    void addCrossing(const Point & p0, const Point & p1)
    {
        /// Both ends are above or both are below.
        if ((p0.y > scan_y && p1.y > scan_y) || (p0.y < scan_y && p1.y < scan_y))
            return;

        /// A horizontal segment does not count; a segment that goes down does not include its start,
        /// a segment that goes up does not include its end.
        if (p0.y == p1.y || (p0.y == scan_y && p1.y < scan_y) || (p1.y == scan_y && p0.y < scan_y))
            return;

        if (p0.x == p1.x)
        {
            crossings.push_back(p0.x);
            return;
        }

        const Float64 slope = (p1.y - p0.y) / (p1.x - p0.x);
        crossings.push_back(p0.x + ((scan_y - p0.y) / slope));
    }
};

}

bool centroidOf(const GeometryView & geometry, Point & result)
{
    CentroidSums sums;
    switch (geometry.dimension)
    {
        case Dimension::Pointlike:
        {
            size_t step = 0;
            forEachPoint(geometry, [&](const Point & point)
            {
                checkInterruptAtStep(step);
                ++step;
                sums.addPoint(point);
            });
            break;
        }
        case Dimension::Linear:
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                if (part.size != 0)
                    sums.addLine(part.points());
            }
            break;
        case Dimension::Areal:
            forEachPolygon(geometry, [&](size_t begin, size_t end)
            {
                for (size_t i = begin; i < end; ++i)
                {
                    checkInterrupt();
                    sums.addRing(geometry.parts[i].points(), i == begin);
                }
            });
            /// The sums of an area are of the doubled areas of triangles multiplied by coordinates, products of three
            /// coordinates: coordinates of extreme magnitudes are moved to the usual ones and back (`TopologyScaling.h`).
            /// The sums tell that there can be such coordinates, so a geometry is looked through for them only then:
            /// a polygon without an area, or with the centroid on an axis, has a zero sum with any coordinates.
            if (!sums.hasUsualAreaSums()) [[unlikely]]
            {
                if (const int shift = TopologyDetail::extremeShift(TopologyDetail::magnitudeOf(geometry)); shift != 0)
                {
                    const TopologyDetail::ShiftedGeometry shifted(geometry, shift);
                    if (!centroidOf(shifted.view, result))
                        return false;
                    result = Point(TopologyDetail::shiftCoordinate(result.x, -shift), TopologyDetail::shiftCoordinate(result.y, -shift));
                    return true;
                }
            }
            break;
    }
    return sums.get(result);
}

bool pointOnSurfaceOf(const GeometryView & geometry, Point & result)
{
    if (isEmpty(geometry))
        return false;

    if (geometry.dimension == Dimension::Areal)
    {
        Vector<Float64> crossings;
        Float64 max_width = -1;
        bool found = false;
        forEachPolygon(geometry, [&](size_t begin, size_t end)
        {
            InteriorPointOfPolygon polygon(geometry, begin, end, crossings);
            polygon.process();
            if (polygon.getWidth() > max_width)
            {
                max_width = polygon.getWidth();
                result = polygon.getPoint();
                found = true;
            }
        });
        return found;
    }

    Point centre;
    if (!centroidOf(geometry, centre))
        return false;

    NearestToCentroid nearest(centre);
    if (geometry.dimension == Dimension::Pointlike)
    {
        size_t step = 0;
        forEachPoint(geometry, [&](const Point & point)
        {
            checkInterruptAtStep(step);
            ++step;
            nearest.add(point);
        });
        return nearest.get(result);
    }

    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        for (size_t i = 1; i + 1 < part.size; ++i)
        {
            checkInterruptAtStep(i);
            nearest.add(part.data[i]);
        }
    }
    if (nearest.get(result))
        return true;

    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        if (part.size != 0)
        {
            nearest.add(part.data[0]);
            nearest.add(part.data[part.size - 1]);
        }
    }
    return nearest.get(result);
}

}
