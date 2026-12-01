#include <Common/Geometry/OverlayTypes.h>

namespace DB::Geo
{

ArealGeometry::ArealGeometry(const GeometryView & geometry)
{
    rings.reserve(geometry.parts.size());
    Int32 multi_index = -1;
    Int32 ring_index = -1;
    for (const Part & part : geometry.parts)
    {
        if (part.starts_polygon || multi_index < 0)
        {
            ++multi_index;
            ring_index = -1;
            polygon_first_ring.push_back(rings.size());
        }
        rings.push_back(ArealRing{part.points(), multi_index, ring_index});
        ++ring_index;
        total_points += part.size;
    }
}

void ArealGeometry::makeReversed() const
{
    reversed_points.resize(total_points);
    reversed_offsets.resize(rings.size());
    size_t offset = 0;
    for (size_t i = 0; i < rings.size(); ++i)
    {
        reversed_offsets[i] = offset;
        PointsView points = rings[i].points;
        for (size_t j = 0; j < points.size(); ++j)
            reversed_points[offset + j] = points[points.size() - 1 - j];
        offset += points.size();
    }
}

PointsView ArealGeometry::ringPoints(Int32 multi_index, Int32 ring_index, bool reversed) const
{
    Int64 position = ringPosition(multi_index, ring_index);
    if (position < 0)
        return {};

    if (!reversed)
        return rings[position].points;

    if (reversed_offsets.empty() && !rings.empty())
        makeReversed();
    return PointsView(reversed_points.data() + reversed_offsets[position], rings[position].points.size());
}

}
