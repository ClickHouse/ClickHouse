#include <Common/Geometry/Types.h>

namespace DB::Geo
{

GeometryParts::GeometryParts(const Point & point)
    : dimension(Dimension::Pointlike)
    , type(GeometryType::Point)
{
    parts.push_back(Part{&point, 1, false});
}

GeometryParts::GeometryParts(const MultiPoint & multi_point)
    : dimension(Dimension::Pointlike)
    , type(GeometryType::MultiPoint)
{
    parts.push_back(Part{multi_point.data(), multi_point.size(), false});
}

GeometryParts::GeometryParts(const LineString & line_string)
    : dimension(Dimension::Linear)
    , type(GeometryType::LineString)
{
    parts.push_back(Part{line_string.data(), line_string.size(), false});
}

GeometryParts::GeometryParts(const MultiLineString & multi_line_string)
    : dimension(Dimension::Linear)
    , type(GeometryType::MultiLineString)
{
    parts.reserve(multi_line_string.size());
    for (const auto & line_string : multi_line_string)
        parts.push_back(Part{line_string.data(), line_string.size(), false});
}

GeometryParts::GeometryParts(const Ring & ring)
    : dimension(Dimension::Areal)
    , type(GeometryType::Ring)
{
    parts.push_back(Part{ring.data(), ring.size(), true});
}

GeometryParts::GeometryParts(const Polygon & polygon)
    : dimension(Dimension::Areal)
    , type(GeometryType::Polygon)
{
    parts.reserve(1 + polygon.inners.size());
    parts.push_back(Part{polygon.outer.data(), polygon.outer.size(), true});
    for (const auto & ring : polygon.inners)
        parts.push_back(Part{ring.data(), ring.size(), false});
}

GeometryParts::GeometryParts(const MultiPolygon & multi_polygon)
    : dimension(Dimension::Areal)
    , type(GeometryType::MultiPolygon)
{
    size_t count = 0;
    for (const auto & polygon : multi_polygon)
        count += 1 + polygon.inners.size();
    parts.reserve(count);

    for (const auto & polygon : multi_polygon)
    {
        parts.push_back(Part{polygon.outer.data(), polygon.outer.size(), true});
        for (const auto & ring : polygon.inners)
            parts.push_back(Part{ring.data(), ring.size(), false});
    }
}

GeometryParts::GeometryParts(const FlatMultiPolygon & multi_polygon)
    : dimension(Dimension::Areal)
    , type(GeometryType::MultiPolygon)
{
    parts.reserve(multi_polygon.ring_ends.size());
    for (size_t polygon = 0; polygon < multi_polygon.polygonCount(); ++polygon)
    {
        for (size_t ring_index = multi_polygon.ringBegin(polygon); ring_index < multi_polygon.ringEnd(polygon); ++ring_index)
        {
            PointsView ring = multi_polygon.ring(ring_index);
            parts.push_back(Part{ring.data(), ring.size(), ring_index == multi_polygon.ringBegin(polygon)});
        }
    }
}

GeometryParts::GeometryParts(const Box & box)
    : dimension(Dimension::Areal)
    , type(GeometryType::Box)
{
    box_points[0] = Point(box.min_corner.x, box.min_corner.y);
    box_points[1] = Point(box.min_corner.x, box.max_corner.y);
    box_points[2] = Point(box.max_corner.x, box.max_corner.y);
    box_points[3] = Point(box.max_corner.x, box.min_corner.y);
    box_points[4] = Point(box.min_corner.x, box.min_corner.y);
    parts.push_back(Part{box_points, 5, true});
}

MultiPolygon toMultiPolygon(const FlatMultiPolygon & flat)
{
    MultiPolygon res;
    res.resize(flat.polygonCount());
    for (size_t polygon = 0; polygon < flat.polygonCount(); ++polygon)
    {
        size_t ring_begin = flat.ringBegin(polygon);
        size_t ring_end = flat.ringEnd(polygon);
        if (ring_begin == ring_end)
            continue;

        PointsView outer = flat.ring(ring_begin);
        res[polygon].outer.assign(outer.begin(), outer.end());
        res[polygon].inners.reserve(ring_end - ring_begin - 1);
        for (size_t ring_index = ring_begin + 1; ring_index < ring_end; ++ring_index)
        {
            PointsView inner = flat.ring(ring_index);
            res[polygon].inners.emplace_back(inner.begin(), inner.end());
        }
    }
    return res;
}

MultiLineString toMultiLineString(const FlatMultiLineString & flat)
{
    MultiLineString res;
    res.reserve(flat.lineCount());
    for (size_t i = 0; i < flat.lineCount(); ++i)
    {
        PointsView line = flat.line(i);
        res.emplace_back(line.begin(), line.end());
    }
    return res;
}

}
