#include <Common/Geometry/BufferImpl.h>

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/NodingIntersection.h>
#include <Common/Geometry/TopologyScaling.h>

#include <algorithm>
#include <cmath>
#include <span>

/** The offset curve of a line (`OffsetCurve`, `OffsetCurveSection` of JTS).
  *
  * The raw offset curve of the line (the segments moved aside and joined, as the buffer makes them) crosses itself
  * where the line turns sharply or comes near itself. The parts of it that are the offset curve are the ones that are
  * on the boundary of the buffer of the line with that distance: so the segments of the rings of the buffer are matched
  * with the segments of the raw curve (a segment matches if it lies along a segment of the raw curve within a small
  * share of the distance), and the runs of matched segments of the rings ("sections") are the lines of the result,
  * in the order of their positions along the raw curve.
  */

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

/// A segment of the buffer matches a segment of the raw curve if it is nearer to it than this share of the distance.
constexpr Float64 match_distance_factor = 10000;

/// The quality of the arcs of the buffer that the curve is taken from is at least this.
constexpr Int64 min_quadrant_segments = 8;

constexpr Float64 not_in_curve = -1;

/// The segment moved to its left by the distance (`LineSegment.offset` of JTS).
void offsetSegment(const Point & p0, const Point & p1, Float64 distance, Geometry & result)
{
    const Float64 dx = p1.x - p0.x;
    const Float64 dy = p1.y - p0.y;
    const Float64 length = std::sqrt(dx * dx + dy * dy);
    const Float64 ux = distance * dx / length;
    const Float64 uy = distance * dy / length;
    /// The ends are the points at the shares 0 and 1 of the segment.
    const Point start(p0.x + 0.0 * dx - uy, p0.y + 0.0 * dy + ux);
    const Point end(p0.x + 1.0 * dx - uy, p0.y + 1.0 * dy + ux);
    /// A huge distance, or a segment whose length overflows.
    if (!std::isfinite(start.x) || !std::isfinite(start.y) || !std::isfinite(end.x) || !std::isfinite(end.y))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The offset curve has coordinates that are not finite");
    result.add(start);
    result.add(end);
    result.endPart();
}

/// The share of the segment at which the projection of the point is, within the segment (`LineSegment.segmentFraction`).
Float64 segmentFraction(const Point & p0, const Point & p1, const Point & point)
{
    if (point == p0)
        return 0.0;
    if (point == p1)
        return 1.0;
    const Float64 dx = p1.x - p0.x;
    const Float64 dy = p1.y - p0.y;
    const Float64 length_squared = dx * dx + dy * dy;
    if (length_squared <= 0.0)
        return 1.0;
    const Float64 fraction = ((point.x - p0.x) * dx + (point.y - p0.y) * dy) / length_squared;
    if (fraction < 0.0)
        return 0.0;
    if (fraction > 1.0 || std::isnan(fraction))
        return 1.0;
    return fraction;
}

/// The segment of the buffer lies along the segment of the raw curve: both its ends are near it. (JTS now also takes
/// a segment of the buffer that is longer than the segment of the raw curve and has it near itself; PostGIS does not.)
bool isMatch(const Point & buffer0, const Point & buffer1, const Point & raw0, const Point & raw1, Float64 tolerance)
{
    return !(tolerance < NodingDetail::pointToSegmentDistance(buffer0, raw0, raw1))
        && !(tolerance < NodingDetail::pointToSegmentDistance(buffer1, raw0, raw1));
}

size_t nextIndex(size_t index, size_t size)
{
    return index + 1 < size ? index + 1 : 0;
}

size_t previousIndex(size_t index, size_t size)
{
    return index == 0 ? size - 1 : index - 1;
}

/// The end of the section that starts at `start`: the first segment after it that is not on the curve.
size_t findSectionEnd(const Vector<Float64> & positions, size_t start, size_t first_start)
{
    size_t end = start;
    do
    {
        checkInterrupt();
        const size_t next = nextIndex(end, positions.size());
        if (positions[next] == not_in_curve)
            return next;
        end = next;
    } while (end != start && end != first_start);
    return end;
}

/// The start of the next section after a section that ends at `end`.
size_t findSectionStart(const Vector<Float64> & positions, size_t end)
{
    size_t start = end;
    do
    {
        checkInterrupt();
        const size_t next = nextIndex(start, positions.size());
        if (positions[start] != not_in_curve && positions[previousIndex(start, positions.size())] == not_in_curve)
            return start;
        start = next;
    } while (start != end);
    return start;
}

}

void BufferEngine::Impl::extractSections(PointsView ring, size_t start_index)
{
    const size_t segment_count = raw_positions.size();
    size_t section_start = start_index;
    size_t section_end = 0;
    size_t section_count = 0;
    do
    {
        checkInterrupt();
        section_end = findSectionEnd(raw_positions, section_start, start_index);

        /// The points of the ring from the start of the first segment to the start of the segment after the last one;
        /// a section that does not end after its start goes over the end of the ring.
        const size_t length = section_end > section_start
            ? section_end + 1 - section_start
            : ring.size() - section_start + section_end;
        Section section;
        section.location = raw_positions[section_start];
        section.begin = section_points.size();
        for (size_t i = 0; i < length; ++i)
        {
            checkInterruptAtStep(i);
            section_points.push_back(ring[(section_start + i) % segment_count]);
        }
        section.end = section_points.size();
        sections.push_back(section);

        section_start = findSectionStart(raw_positions, section_end);
        if (section_count > ring.size())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot find the sections of the offset curve on the buffer of the line");
        ++section_count;
    } while (section_start != start_index && section_end != start_index);
}

void BufferEngine::Impl::addCurveSections(PointsView ring)
{
    if (ring.size() < 2)
        return;
    const size_t segment_count = ring.size() - 1;
    assignWithInterrupt(raw_positions, segment_count, not_in_curve);
    resizeWithInterrupt(segment_boxes, segment_count);
    forEachIndexWithInterrupt(0, segment_count, [&](size_t i)
    {
        Box & box = segment_boxes[i];
        box.min_corner = Point(std::min(ring[i].x, ring[i + 1].x), std::min(ring[i].y, ring[i + 1].y));
        box.max_corner = Point(std::max(ring[i].x, ring[i + 1].x), std::max(ring[i].y, ring[i + 1].y));
    });
    segment_tree.build(segment_boxes);

    bool has_first = false;
    size_t first_index = 0;
    Float64 min_position = 0;
    for (size_t i = 0; i + 1 < raw_curve.size(); ++i)
    {
        checkInterrupt();
        const Point & raw0 = raw_curve[i];
        const Point & raw1 = raw_curve[i + 1];

        Box query;
        query.min_corner = Point(std::min(raw0.x, raw1.x) - match_distance, std::min(raw0.y, raw1.y) - match_distance);
        query.max_corner = Point(std::max(raw0.x, raw1.x) + match_distance, std::max(raw0.y, raw1.y) + match_distance);
        matched_segments.clear();
        segment_tree.query(query, [&](UInt32 id) { matched_segments.push_back(id); });
        /// The numbers of the segments are different.
        interruptibleSort(matched_segments.begin(), matched_segments.end(), [](UInt32 a, UInt32 b) { return a < b; });

        /// The segment of the ring that is the first one along this segment of the raw curve.
        bool has_min = false;
        size_t min_index = 0;
        Float64 min_location = 0;
        for (const UInt32 id : matched_segments)
        {
            checkInterrupt();
            if (!isMatch(ring[id], ring[id + 1], raw0, raw1, match_distance))
                continue;
            const Float64 location = static_cast<Float64>(i) + segmentFraction(raw0, raw1, ring[id]);
            raw_positions[id] = location;
            if (!has_min || location < min_location)
            {
                has_min = true;
                min_location = location;
                min_index = id;
            }
        }
        if (has_min && (!has_first || raw_positions[min_index] < min_position))
        {
            has_first = true;
            min_position = raw_positions[min_index];
            first_index = min_index;
        }
    }
    if (has_first)
        extractSections(ring, first_index);
}

void BufferEngine::Impl::offsetCurveOfLine(const Part & line, Float64 offset_distance, Geometry & result)
{
    const PointsView points = line.points();
    if (points.size() < 2)
        return;
    /// The lengths of the segments are added in the order of the points.
    Float64 length = 0;
    forEachIndexWithInterrupt(0, points.size() - 1, [&](size_t i) { length += NodingDetail::pointDistance(points[i], points[i + 1]); });
    if (length == 0.0)
        return;

    if (points.size() == 2)
    {
        offsetSegment(points[0], points[1], offset_distance, result);
        return;
    }

    /// The raw curve, in the direction of the line.
    raw_curve.clear();
    curve_builder.offsetCurve(clean(points), offset_distance, raw_curve);
    if (raw_curve.empty())
        return;
    if (offset_distance < 0)
        reverseWithInterrupt(raw_curve.data(), raw_curve.data() + raw_curve.size());

    /// The buffer of the line: its largest polygon, with the rings in the direction of the curve.
    const GeometryView view{Dimension::Linear, std::span<const Part>(&line, 1), GeometryType::LineString};
    input_magnitude = BufferDetail::checkedMagnitude(view);
    distance = std::abs(offset_distance);
    curves.clear();
    addCurves(view);
    buildPolygons(view, true, buffer_area);
    if (buffer_area.empty())
        return;

    sections.clear();
    section_points.clear();
    for (size_t ring = 0; ring < buffer_area.partCount(); ++ring)
    {
        checkInterrupt();
        if (offset_distance < 0)
        {
            Point * const area_points = buffer_area.points.data();
            reverseWithInterrupt(area_points + buffer_area.partBegin(ring), area_points + buffer_area.partEnd(ring));
        }
        addCurveSections(buffer_area.part(ring));
    }

    /// In the order along the raw curve; sections of equal positions in the order they were found in.
    /// No two elements are equivalent: every section has points, so it begins where no other one does.
    if (sections.size() > 1)
    {
        interruptibleSort(sections.begin(), sections.end(), [](const Section & a, const Section & b)
        {
            if (a.location != b.location)
                return a.location < b.location;
            return a.begin < b.begin;
        });
    }
    for (const Section & section : sections)
    {
        checkInterrupt();
        result.addPart(PointsView(section_points.data() + section.begin, section.end - section.begin));
    }
}

void BufferEngine::Impl::offsetCurve(
    const GeometryView & geometry, Float64 offset_distance, const BufferParameters & parameters, Geometry & result)
{
    const Float64 magnitude = BufferDetail::checkedMagnitude(geometry);
    if (isEmpty(geometry))
    {
        /// As PostGIS: an empty geometry of any type is returned as it is.
        result.clear(geometry.type == GeometryType::Box ? GeometryType::Ring : geometry.type);
        return;
    }
    /// And so is every geometry if the distance is zero.
    if (offset_distance == 0.0)
    {
        result.assign(geometry);
        return;
    }
    result.clear(GeometryType::LineString);
    if (geometry.dimension != Dimension::Linear)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The offset curve is defined for lines only");
    if (!std::isfinite(offset_distance))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The distance of an offset curve must be finite");
    if (std::isnan(parameters.mitre_limit))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The mitre limit of an offset curve cannot be NaN");

    /// As for a buffer: a line or a distance of an extreme magnitude is moved to the usual ones, and the curve is moved back.
    if (const int shift = TopologyDetail::extremeShift(
            std::max(magnitude, std::abs(offset_distance)), TopologyDetail::usual_exponent_of_four);
        shift != 0) [[unlikely]]
    {
        const TopologyDetail::ShiftedGeometry shifted(geometry, shift);
        offsetCurve(shifted.view, TopologyDetail::shiftLength(offset_distance, shift), parameters, result);
        if (!TopologyDetail::shiftPointsOfLargerResult(result.points, -shift))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The offset curve has coordinates that are not finite");
        return;
    }

    /// Only the quality of the arcs, the join and its limit are used; the buffer has round ends.
    BufferParameters curve_parameters;
    curve_parameters.quad_segs = std::max(parameters.quad_segs, min_quadrant_segments);
    curve_parameters.join = parameters.join;
    curve_parameters.mitre_limit = parameters.mitre_limit;
    curve_builder.start(curve_parameters);
    side_element = nullptr;
    match_distance = std::abs(offset_distance) / match_distance_factor;

    result.clear(GeometryType::MultiLineString);
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        offsetCurveOfLine(part, offset_distance, result);
    }

    /// The lines of all lines together; a single line is a `LineString`. No lines: an empty geometry of the type
    /// of the argument.
    if (result.part_ends.empty())
        result.clear(geometry.type);
    else
        result.unwrapSingle();
}

}
