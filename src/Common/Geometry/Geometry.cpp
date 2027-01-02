#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Interrupt.h>

#include <algorithm>
#include <utility>

namespace DB::Geo
{

Dimension dimensionOf(GeometryType type)
{
    switch (type)
    {
        case GeometryType::Point:
        case GeometryType::MultiPoint:
            return Dimension::Pointlike;
        case GeometryType::LineString:
        case GeometryType::MultiLineString:
            return Dimension::Linear;
        case GeometryType::Ring:
        case GeometryType::Polygon:
        case GeometryType::MultiPolygon:
        case GeometryType::Box:
            return Dimension::Areal;
    }
    return Dimension::Areal;
}

size_t polygonCount(const GeometryView & geometry)
{
    if (geometry.dimension != Dimension::Areal)
        return 0;
    size_t count = 0;
    for (const Part & part : geometry.parts)
        count += part.starts_polygon;
    return count;
}

Dimension Geometry::dimension() const
{
    return dimensionOf(type);
}

void Geometry::addLong(PointsView sequence)
{
    /// The points can be the ones of the geometry itself (a ring that is added once more): then the memory
    /// is taken first, and the points are found again in it.
    const Point * const begin = points.data();
    if (sequence.data() >= begin && sequence.data() < begin + points.size())
    {
        const size_t offset = static_cast<size_t>(sequence.data() - begin);
        const size_t count = sequence.size();
        const size_t old_size = points.size();
        resizeWithInterrupt(points, old_size + count);
        Point * const data = points.data();
        forEachIndexWithInterrupt(0, count, [&](size_t i) { data[old_size + i] = data[offset + i]; });
        return;
    }

    appendWithInterrupt(points, sequence);
}

void Geometry::addToFull(Point point)
{
    growWithInterrupt(points);
    points.push_back(point);
}

void Geometry::assign(const GeometryView & view)
{
    /// A box is a view of a ring.
    clear(view.type == GeometryType::Box ? GeometryType::Ring : view.type);

    size_t point_count = 0;
    for (const Part & part : view.parts)
        point_count += part.size;
    points.reserve(point_count);
    /// A geometry can have millions of parts: a part is a step of the loops below.
    checkInterruptAfterPass(view.parts.size());

    switch (type)
    {
        case GeometryType::Point:
        case GeometryType::MultiPoint:
        case GeometryType::LineString:
        case GeometryType::Ring:
        case GeometryType::Box:
            for (const Part & part : view.parts)
                add(part.points());
            break;

        case GeometryType::MultiLineString:
            for (const Part & part : view.parts)
            {
                checkInterrupt();
                addPart(part.points());
            }
            break;

        case GeometryType::Polygon:
            /// A polygon without rings can be given as one empty exterior ring.
            if (point_count != 0)
            {
                for (const Part & part : view.parts)
                {
                    checkInterrupt();
                    addPart(part.points());
                }
            }
            break;

        case GeometryType::MultiPolygon:
        {
            bool polygon_is_open = false;
            for (const Part & part : view.parts)
            {
                checkInterrupt();
                if (part.starts_polygon && polygon_is_open)
                    endPolygon();
                /// A polygon without rings is given as one empty exterior ring: it stays a polygon without rings.
                if (!(part.starts_polygon && part.size == 0))
                    addPart(part.points());
                polygon_is_open = true;
            }
            if (polygon_is_open)
                endPolygon();
            break;
        }
    }
}

void Geometry::assign(FlatMultiPolygon && flat)
{
    type = GeometryType::MultiPolygon;
    points = std::move(flat.points);
    part_ends = std::move(flat.ring_ends);
    polygon_ends = std::move(flat.polygon_ends);
    flat.clear();
}

void Geometry::assign(FlatMultiLineString && flat)
{
    type = GeometryType::MultiLineString;
    points = std::move(flat.points);
    part_ends = std::move(flat.line_ends);
    polygon_ends.clear();
    flat.clear();
}

void Geometry::unwrapSingle()
{
    switch (type)
    {
        case GeometryType::MultiPoint:
            if (points.size() == 1)
                type = GeometryType::Point;
            break;
        case GeometryType::MultiLineString:
            if (part_ends.size() == 1)
            {
                type = GeometryType::LineString;
                part_ends.clear();
            }
            break;
        case GeometryType::MultiPolygon:
            if (polygon_ends.size() == 1)
            {
                type = GeometryType::Polygon;
                polygon_ends.clear();
            }
            break;
        default:
            break;
    }
}

void Geometry::wrapInMulti()
{
    switch (type)
    {
        case GeometryType::Point:
            type = GeometryType::MultiPoint;
            break;
        case GeometryType::LineString:
            type = GeometryType::MultiLineString;
            part_ends.clear();
            if (!points.empty())
                endPart();
            break;
        case GeometryType::Ring:
            ringToPolygon();
            [[fallthrough]];
        case GeometryType::Polygon:
            type = GeometryType::MultiPolygon;
            polygon_ends.clear();
            if (!part_ends.empty())
                endPolygon();
            break;
        default:
            break;
    }
}

void Geometry::ringToPolygon()
{
    if (type != GeometryType::Ring)
        return;
    type = GeometryType::Polygon;
    part_ends.clear();
    if (!points.empty())
        endPart();
}

GeometryView Geometry::view(Vector<Part> & parts) const
{
    parts.clear();
    const Point * data = points.data();

    switch (type)
    {
        case GeometryType::Point:
        case GeometryType::MultiPoint:
        case GeometryType::LineString:
            parts.push_back(Part{data, points.size(), false});
            break;

        case GeometryType::Ring:
        case GeometryType::Box:
            parts.push_back(Part{data, points.size(), true});
            break;

        case GeometryType::MultiLineString:
            for (size_t i = 0; i < part_ends.size(); ++i)
            {
                checkInterruptAtStep(i);
                parts.push_back(Part{data + partBegin(i), partEnd(i) - partBegin(i), false});
            }
            break;

        case GeometryType::Polygon:
            for (size_t i = 0; i < part_ends.size(); ++i)
            {
                checkInterruptAtStep(i);
                parts.push_back(Part{data + partBegin(i), partEnd(i) - partBegin(i), i == 0});
            }
            break;

        case GeometryType::MultiPolygon:
            for (size_t polygon = 0; polygon < polygon_ends.size(); ++polygon)
            {
                checkInterruptAtStep(polygon);
                const size_t begin = polygonBegin(polygon);
                const size_t end = polygonEnd(polygon);
                /// A polygon without rings is one empty exterior ring.
                if (begin == end)
                    parts.push_back(Part{data, 0, true});
                for (size_t i = begin; i < end; ++i)
                    parts.push_back(Part{data + partBegin(i), partEnd(i) - partBegin(i), i == begin});
            }
            break;
    }

    return GeometryView{dimension(), std::span<const Part>(parts.data(), parts.size()), type};
}

}
