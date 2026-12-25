#include <Common/Geometry/BufferImpl.h>

#include <Common/Geometry/Interrupt.h>

#include <span>

/** The buffer on a single side (`side=left`, `side=right`), as PostGIS computes it. Found by experiments with it:
  *
  * - every element of the geometry (a point, a line, a polygon) is buffered on its own, and the result is the union
  *   of the results (so the polygons come in the order of the union and not in the order of the buffer);
  * - the curve of a line is the line and its offset on the side, closed (`OffsetCurveBuilder` of JTS), and the curves
  *   of a polygon are the usual ones; the polygons that the curves bound are built as usual;
  * - then the lines of the element are united with the rings of these polygons, and the faces of that linework
  *   are found. If there is more than one face (the line or the ring cuts the polygons, or they have holes, which
  *   are faces too), the result is the face with the largest area, as it is: so the buffer of a line that goes
  *   around is either the band along it or what the band encloses, whichever is larger;
  * - the lines are noded with the rings in floating point; if that noding is not correct, everything is repeated with
  *   the polygons built on a grid of 12 decimal digits, then 11 and so on, as when the polygons cannot be built
  *   (the lines of the element stay as they are).
  */

namespace DB::Geo
{

bool BufferEngine::Impl::selectSideFace(bool check_noding, Geometry & result)
{
    if (!side_element || side_element->dimension == Dimension::Pointlike || result.empty())
        return true;

    side_lines.clear(GeometryType::MultiLineString);
    for (const Part & part : side_element->parts)
    {
        checkInterrupt();
        const PointsView line = side_element->dimension == Dimension::Areal ? closeRing(part.points()) : part.points();
        if (!line.empty())
            side_lines.addPart(line);
    }
    side_boundary.clear(GeometryType::MultiLineString);
    for (size_t i = 0; i < result.partCount(); ++i)
    {
        checkInterrupt();
        side_boundary.addPart(result.part(i));
    }

    if (check_noding)
    {
        side_strings.clear();
        for (size_t i = 0; i < side_lines.partCount(); ++i)
        {
            checkInterrupt();
            side_strings.add(side_lines.part(i), 0);
        }
        for (size_t i = 0; i < side_boundary.partCount(); ++i)
        {
            checkInterrupt();
            side_strings.add(side_boundary.part(i), 1);
        }
        noder.node(side_strings, NodingOptions{}, side_noded);
        if (!noder.isNoded(side_noded))
            return false;
    }

    overlay.overlay(side_lines.view(side_parts), side_boundary.view(side_other_parts), OverlayOperation::Union, 0, side_union);
    const GeometryView union_view = side_union.view(side_parts);
    polygonizer.polygonize(std::span<const GeometryView>(&union_view, 1), side_faces);
    if (side_faces.size() <= 1)
        return true;

    size_t largest = 0;
    Float64 largest_area = 0;
    for (size_t i = 0; i < side_faces.size(); ++i)
    {
        checkInterrupt();
        const Float64 area = BufferDetail::polygonArea(side_faces[i], 0);
        if (i == 0 || area > largest_area)
        {
            largest = i;
            largest_area = area;
        }
    }
    result = side_faces[largest];
    checkInterruptAfterPass(result.points.size());
    return true;
}

void BufferEngine::Impl::bufferSideElement(const GeometryView & element, Geometry & result)
{
    input_magnitude = BufferDetail::checkedMagnitude(element);
    curves.clear();
    addCurves(element);
    side_element = &element;
    buildPolygons(element, false, result);
    side_element = nullptr;
}

void BufferEngine::Impl::bufferSingleSided(const GeometryView & geometry, Geometry & result)
{
    /// The elements: the points, the lines, or the polygons with their rings.
    const size_t part_count = geometry.parts.size();
    size_t count = 0;
    auto add_element = [&](const GeometryView & element)
    {
        checkInterrupt();
        if (element_results.size() <= count)
        {
            growIfFullWithInterrupt(element_results);
            element_results.emplace_back();
            growIfFullWithInterrupt(element_parts);
            element_parts.emplace_back();
        }
        bufferSideElement(element, element_results[count]);
        if (!element_results[count].empty())
            ++count;
    };

    switch (geometry.dimension)
    {
        case Dimension::Pointlike:
        {
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                for (size_t i = 0; i < part.size; ++i)
                {
                    Part point = part;
                    point.data = part.data + i;
                    point.size = 1;
                    add_element(GeometryView{Dimension::Pointlike, std::span<const Part>(&point, 1), GeometryType::Point});
                }
            }
            break;
        }
        case Dimension::Linear:
        {
            for (size_t i = 0; i < part_count; ++i)
                add_element(GeometryView{Dimension::Linear, geometry.parts.subspan(i, 1), GeometryType::LineString});
            break;
        }
        case Dimension::Areal:
        {
            for (size_t begin = 0; begin < part_count;)
            {
                size_t end = begin + 1;
                while (end < part_count && !geometry.parts[end].starts_polygon)
                    ++end;
                checkInterruptAfterPass(end - begin);
                add_element(GeometryView{Dimension::Areal, geometry.parts.subspan(begin, end - begin), GeometryType::Polygon});
                begin = end;
            }
            break;
        }
    }

    result.clear(GeometryType::Polygon);
    if (count == 0)
        return;
    if (count == 1)
    {
        result = element_results[0];
        checkInterruptAfterPass(result.points.size());
        return;
    }
    element_views.clear();
    for (size_t i = 0; i < count; ++i)
    {
        checkInterrupt();
        element_views.push_back(element_results[i].view(element_parts[i]));
    }
    overlay.unionAll(std::span<const GeometryView>(element_views.data(), count), 0, result);
}

}
