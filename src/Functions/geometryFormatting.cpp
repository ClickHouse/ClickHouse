#include <Functions/geometryFormatting.h>

#include <Common/Geometry/Side.h>
#include <IO/WriteHelpers.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

void writePoint(WriteBuffer & out, const Geo::Point & point)
{
    writeFloatText(point.x, out);
    writeChar(' ', out);
    writeFloatText(point.y, out);
}

/// Points separated by commas, in parentheses. With `force_closure`, the first point is repeated at the end
/// if the last point differs from it.
void writeSequence(WriteBuffer & out, Geo::PointsView points, bool force_closure)
{
    writeChar('(', out);
    for (size_t i = 0; i < points.size(); ++i)
    {
        if (i)
            writeChar(',', out);
        writePoint(out, points[i]);
    }
    if (force_closure && points.size() > 1 && !Geo::PointEquals<Geo::Cartesian>::apply(points.front(), points.back()))
    {
        writeChar(',', out);
        writePoint(out, points.front());
    }
    writeChar(')', out);
}

/// The rings of the polygon that starts at `parts[begin]`, in parentheses; returns the position after its last ring.
size_t writePolygon(WriteBuffer & out, std::span<const Geo::Part> parts, size_t begin)
{
    size_t end = begin + 1;
    while (end < parts.size() && !parts[end].starts_polygon)
        ++end;

    size_t point_count = 0;
    for (size_t i = begin; i < end; ++i)
        point_count += parts[i].size;

    writeChar('(', out);
    if (point_count > 0)
    {
        for (size_t i = begin; i < end; ++i)
        {
            if (i != begin)
                writeChar(',', out);
            writeSequence(out, parts[i].points(), true);
        }
    }
    writeChar(')', out);
    return end;
}

}

void writeWKT(WriteBuffer & out, const Geo::GeometryView & geometry, GeometryKind kind)
{
    const auto & parts = geometry.parts;
    switch (kind)
    {
        case GeometryKind::Point:
            writeCString("POINT(", out);
            if (!parts.empty() && parts.front().size)
                writePoint(out, parts.front().data[0]);
            writeChar(')', out);
            break;

        case GeometryKind::MultiPoint:
            writeCString("MULTIPOINT(", out);
            if (!parts.empty())
            {
                Geo::PointsView points = parts.front().points();
                for (size_t i = 0; i < points.size(); ++i)
                {
                    if (i)
                        writeChar(',', out);
                    writeChar('(', out);
                    writePoint(out, points[i]);
                    writeChar(')', out);
                }
            }
            writeChar(')', out);
            break;

        case GeometryKind::LineString:
            writeCString("LINESTRING", out);
            writeSequence(out, parts.empty() ? Geo::PointsView{} : parts.front().points(), false);
            break;

        case GeometryKind::MultiLineString:
            writeCString("MULTILINESTRING(", out);
            for (size_t i = 0; i < parts.size(); ++i)
            {
                if (i)
                    writeChar(',', out);
                writeSequence(out, parts[i].points(), false);
            }
            writeChar(')', out);
            break;

        case GeometryKind::Ring:
        {
            /// A ring is written as it is, in double parentheses unless it is empty.
            writeCString("POLYGON(", out);
            Geo::PointsView points = parts.empty() ? Geo::PointsView{} : parts.front().points();
            if (!points.empty())
                writeSequence(out, points, false);
            writeChar(')', out);
            break;
        }

        case GeometryKind::Polygon:
            writeCString("POLYGON", out);
            if (parts.empty())
                writeCString("()", out);
            else
                writePolygon(out, parts, 0);
            break;

        case GeometryKind::MultiPolygon:
        {
            writeCString("MULTIPOLYGON(", out);
            size_t position = 0;
            while (position < parts.size())
            {
                if (position)
                    writeChar(',', out);
                position = writePolygon(out, parts, position);
            }
            writeChar(')', out);
            break;
        }

        case GeometryKind::Box:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A box is not a geometry data type");
    }
}

void writeWKT(WriteBuffer & out, ColumnGeometryCollections & collections, size_t row)
{
    const size_t begin = collections.memberBegin(row);
    const size_t end = collections.memberEnd(row);
    if (begin == end)
    {
        writeCString("GEOMETRYCOLLECTION EMPTY", out);
        return;
    }

    writeCString("GEOMETRYCOLLECTION(", out);
    for (size_t member = begin; member < end; ++member)
    {
        if (member != begin)
            writeChar(',', out);
        writeWKT(out, collections.getMember(member), collections.memberKind(member));
    }
    writeChar(')', out);
}

}
