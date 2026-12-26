#include <Common/Geometry/OverlayTypes.h>

namespace DB::Geo
{

ArealGeometry::ArealGeometry(const GeometryView & geometry) /// NOLINT(cppcoreguidelines-pro-type-member-init, hicpp-member-init): the inline lists are written before they are read.
{
    ArealRing * ring_list = inline_rings;
    size_t * polygon_list = inline_polygon_first_ring;
    if (geometry.parts.size() > inline_ring_count)
    {
        heap_rings.resize(geometry.parts.size());
        heap_polygon_first_ring.resize(geometry.parts.size());
        ring_list = heap_rings.data();
        polygon_list = heap_polygon_first_ring.data();
        rings = ring_list;
        polygon_first_ring = polygon_list;
    }

    Int32 multi_index = -1;
    Int32 ring_index = -1;
    for (const Part & part : geometry.parts)
    {
        if (part.starts_polygon || multi_index < 0)
        {
            ++multi_index;
            ring_index = -1;
            polygon_list[polygon_count] = ring_count;
            ++polygon_count;
        }
        ring_list[ring_count] = ArealRing{part.points(), multi_index, ring_index};
        ++ring_count;
        ++ring_index;
        total_points += part.size;
    }
}

void ArealGeometry::makeReversed() const
{
    Point * points_out = std::launder(reinterpret_cast<Point *>(inline_reversed_points));
    size_t * offsets_out = inline_reversed_offsets;
    if (total_points > inline_reversed_point_count || ring_count > inline_ring_count)
    {
        heap_reversed_points.resize(total_points);
        heap_reversed_offsets.resize(ring_count);
        points_out = heap_reversed_points.data();
        offsets_out = heap_reversed_offsets.data();
    }

    size_t offset = 0;
    for (size_t i = 0; i < ring_count; ++i)
    {
        offsets_out[i] = offset;
        PointsView points = rings[i].points;
        for (size_t j = 0; j < points.size(); ++j)
            points_out[offset + j] = points[points.size() - 1 - j];
        offset += points.size();
    }

    reversed_points = points_out;
    reversed_offsets = offsets_out;
}

PointsView ArealGeometry::ringPoints(Int32 multi_index, Int32 ring_index, bool reversed) const
{
    Int64 position = ringPosition(multi_index, ring_index);
    if (position < 0)
        return {};

    if (!reversed)
        return rings[position].points;

    if (!reversed_points)
        makeReversed();
    return PointsView(reversed_points + reversed_offsets[position], rings[position].points.size());
}

}
