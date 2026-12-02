#pragma once

#include <Common/Geometry/Math.h>
#include <Common/Geometry/OverlayTypes.h>
#include <Common/Geometry/Partition.h>
#include <Common/Geometry/PointInGeometry.h>
#include <Common/Geometry/Sections.h>
#include <Common/Geometry/SegmentEnvelope.h>
#include <Common/Geometry/SegmentIntersection.h>
#include <Common/Geometry/SphericalSegmentEnvelope.h>
#include <Common/Geometry/SphericalSegmentIntersection.h>
#include <Common/Geometry/Types.h>

#include <base/defines.h>

#include <algorithm>
#include <limits>

/** The search for the pairs of segments of two geometries (lines or rings in any combination) that have a common point.
  *
  * The boundaries are cut into sections, the pairs of sections with overlapping boxes are found by `Partition`,
  * and in every such pair the segments that can reach the box of the other section are intersected.
  * These are the pairs of segments that Boost.Geometry intersects in `get_turns`: its predicates (`disjoint`, `relate`)
  * decide by the turns of exactly these pairs, so no other pair may be looked at, and none of them skipped.
  */

namespace DB::Geo::Detail
{

/** The ranges of the coordinates of all points of a geometry in the plane, and what they tell before any segment
  * is looked at. The tests below are not approximations: each of them holds only if every comparison that
  * Boost.Geometry would make gives the answer assumed here, whatever the tolerance of that comparison is.
  */
struct PlaneExtent
{
    Float64 min_x = std::numeric_limits<Float64>::infinity();
    Float64 max_x = -std::numeric_limits<Float64>::infinity();
    Float64 min_y = std::numeric_limits<Float64>::infinity();
    Float64 max_y = -std::numeric_limits<Float64>::infinity();
    /// There are points, and all their coordinates are numbers. Nothing is concluded from the ranges otherwise.
    bool usable = false;
};

/// Extends the ranges with the coordinates of the points. Coordinates that are not numbers do not get into the ranges;
/// `all_numbers` is cleared if there are any.
///
/// A minimum is a chain of operations each of which waits for the previous one, so the points are taken four at a time,
/// with a range of its own for every one of the four: the chains are four times shorter, and each step is the same
/// operation on four points, which the compiler turns into operations on vectors.
inline void accumulateExtent(
    const Point * data, size_t size, Float64 & min_x, Float64 & max_x, Float64 & min_y, Float64 & max_y, bool & all_numbers)
{
    size_t i = 0;
    if (size >= 8)
    {
        constexpr Float64 infinity = std::numeric_limits<Float64>::infinity();
        Float64 mins_x[4] = {infinity, infinity, infinity, infinity};
        Float64 maxs_x[4] = {-infinity, -infinity, -infinity, -infinity};
        Float64 mins_y[4] = {infinity, infinity, infinity, infinity};
        Float64 maxs_y[4] = {-infinity, -infinity, -infinity, -infinity};
        bool numbers[4] = {true, true, true, true};

        for (; i + 4 <= size; i += 4)
        {
            for (size_t k = 0; k < 4; ++k)
            {
                const Float64 x = data[i + k].x;
                const Float64 y = data[i + k].y;
                mins_x[k] = x < mins_x[k] ? x : mins_x[k];
                maxs_x[k] = x > maxs_x[k] ? x : maxs_x[k];
                mins_y[k] = y < mins_y[k] ? y : mins_y[k];
                maxs_y[k] = y > maxs_y[k] ? y : maxs_y[k];
                numbers[k] &= (x == x) & (y == y);
            }
        }

        for (size_t k = 0; k < 4; ++k)
        {
            min_x = mins_x[k] < min_x ? mins_x[k] : min_x;
            max_x = maxs_x[k] > max_x ? maxs_x[k] : max_x;
            min_y = mins_y[k] < min_y ? mins_y[k] : min_y;
            max_y = maxs_y[k] > max_y ? maxs_y[k] : max_y;
            all_numbers &= numbers[k];
        }
    }

    for (; i < size; ++i)
    {
        const Float64 x = data[i].x;
        const Float64 y = data[i].y;
        min_x = x < min_x ? x : min_x;
        max_x = x > max_x ? x : max_x;
        min_y = y < min_y ? y : min_y;
        max_y = y > max_y ? y : max_y;
        all_numbers &= (x == x) & (y == y);
    }
}

inline PlaneExtent planeExtent(const GeometryView & geometry)
{
    PlaneExtent res;
    bool all_numbers = true;
    size_t count = 0;
    for (const Part & part : geometry.parts)
    {
        accumulateExtent(part.data, part.size, res.min_x, res.max_x, res.min_y, res.max_y, all_numbers);
        count += part.size;
    }
    res.usable = all_numbers && count != 0;
    return res;
}

/// Every point of one geometry is on one side, in `x`, of every point of the other geometry, and by more than
/// the tolerance of the comparison of the coordinates. Then:
/// - no two segments have a common point (see `segmentsCertainlyApart`);
/// - a point of one geometry is outside every ring of the other one and on no segment of it: the winding strategy
///   looks only at the segments that reach the vertical line of the point (see `PointInRing<Cartesian>::certainlyOutside`,
///   whose margins are used here: they do not get smaller when the coordinate moves away);
/// - no two points are equal.
/// So the geometries have no common point by any rule of Boost.Geometry. (In `y` it is not so: a point can be taken
/// to be on a segment that is far above it, if the segment is short enough for the tolerance of the side.)
inline bool certainlyApartInX(const PlaneExtent & a, const PlaneExtent & b)
{
    using Strategy = PointInRing<Cartesian>;
    return (a.max_x < Strategy::probe(Point(b.min_x, 0)).lower && b.min_x > Strategy::probe(Point(a.max_x, 0)).upper)
        || (b.max_x < Strategy::probe(Point(a.min_x, 0)).lower && a.min_x > Strategy::probe(Point(b.max_x, 0)).upper);
}

/// The ranges of the geometries are apart in one of the dimensions by more than the tolerance: then every pair
/// of their segments is found disjoint by the first check of the intersection of segments (which compares
/// the ranges of the two segments the same way, and a gap between the geometries is a gap between any two segments).
inline bool segmentsCertainlyApart(const PlaneExtent & a, const PlaneExtent & b)
{
    return Math::smaller(a.max_x, b.min_x) || Math::smaller(b.max_x, a.min_x)
        || Math::smaller(a.max_y, b.min_y) || Math::smaller(b.max_y, a.min_y);
}

/// The lines or the rings of a geometry, cut into sections.
/// The sections of an areal geometry get the number of the polygon and the number of the ring in it (-1 for
/// the exterior ring); the sections of a linear geometry get the number of the line.
template <typename CS>
class SectionedGeometry
{
public:
    explicit SectionedGeometry(const GeometryView & geometry)
    {
        if (geometry.dimension == Dimension::Areal)
        {
            Int32 multi_index = -1;
            Int32 ring_index = -1;
            for (const Part & part : geometry.parts)
            {
                if (part.starts_polygon || multi_index < 0)
                {
                    ++multi_index;
                    ring_index = -1;
                }
                sectionalizeRing<CS>(part.points(), multi_index, ring_index, sections);
                ++ring_index;
            }
        }
        else
        {
            for (size_t i = 0; i < geometry.parts.size(); ++i)
                sectionalizeRing<CS>(geometry.parts[i].points(), static_cast<Int32>(i), -1, sections);
        }
    }

    [[nodiscard]] const SectionList & sectionList() const { return sections; }

private:
    SectionList sections;
};

/// The first and the last segment of every line of a linear geometry: the segments that have no previous
/// or no next segment. Segments of zero length at the ends of a line do not count.
class LineEnds
{
public:
    /// `sections` are the sections of the geometry, in the order of its lines.
    LineEnds(size_t line_count, const SectionList & sections)
    {
        if (line_count > inline_capacity)
        {
            heap_ends.resize(line_count);
            ends = heap_ends.data();
        }
        for (size_t i = 0; i < line_count; ++i)
            ends[i] = Ends{};

        for (const Section & section : sections)
        {
            if (section.duplicate)
                continue;
            Ends & line = ends[section.multi_index];
            if (line.first_segment < 0)
                line.first_segment = static_cast<Int64>(section.begin_index);
            line.last_segment = static_cast<Int64>(section.endIndex()) - 1;
        }
    }

    [[nodiscard]] bool isFirstSegment(const Section & section, size_t segment_index) const
    {
        return ends[section.multi_index].first_segment == static_cast<Int64>(segment_index);
    }

    [[nodiscard]] bool isLastSegment(const Section & section, size_t segment_index) const
    {
        return ends[section.multi_index].last_segment == static_cast<Int64>(segment_index);
    }

private:
    struct Ends
    {
        Int64 first_segment = -1;
        Int64 last_segment = -1;
    };

    static constexpr size_t inline_capacity = 8;

    Ends inline_ends[inline_capacity];
    Vector<Ends> heap_ends;
    Ends * ends = inline_ends;
};

/// Calls `visitor(section1, index1, section2, index2, intersection)` for the pairs of segments of two sections
/// that have a common point; `intersection` tells how they meet. The visitor returns true to stop the search.
/// Returns false if the search was stopped.
template <typename CS, typename Visitor>
bool visitIntersectingSegments(const Section & section1, const Section & section2, SegmentIntersectionResult & intersection, Visitor & visitor)
{
    /// A section of zero-length segments is skipped: what it touches is found with the adjacent sections.
    /// Unless it is the only section of its line or ring.
    if ((section1.duplicate && section1.segmentCount() + 1 < section1.range_count)
        || (section2.duplicate && section2.segmentCount() + 1 < section2.range_count))
        return true;

    const Point * points1 = section1.points;
    const Point * points2 = section2.points;
    const int direction1 = section1.directions[0];
    const int direction2 = section2.directions[0];

    /// A section goes in one direction in the first dimension, so its segments that can meet the box of the other section
    /// are consecutive: the first segments are skipped while their ends are before the box,
    /// and the segments are taken until one starts after the box.
    const size_t section_end1 = section1.endIndex();
    const size_t section_end2 = section2.endIndex();

    size_t begin2 = section2.begin_index;
    while (begin2 < section_end2 && SectionStrategy<CS>::preceding(direction2, points2[begin2 + 1], section2.bounding_box, section1.bounding_box))
        ++begin2;
    size_t end2 = begin2;
    while (end2 < section_end2 && !SectionStrategy<CS>::preceding(-direction2, points2[end2], section2.bounding_box, section1.bounding_box))
        ++end2;
    if (begin2 == end2)
        return true;

    size_t index1 = section1.begin_index;
    while (index1 < section_end1 && SectionStrategy<CS>::preceding(direction1, points1[index1 + 1], section1.bounding_box, section2.bounding_box))
        ++index1;

    using Intersection = SegmentIntersection<CS>;
    using Prepared = typename Intersection::Prepared;

    constexpr size_t max_segments = max_segments_in_section + 1;
    chassert(end2 - begin2 <= max_segments);
    Prepared prepared2[max_segments];
    bool is_prepared2 = false;

    for (; index1 < section_end1 && !SectionStrategy<CS>::preceding(-direction1, points1[index1], section1.bounding_box, section2.bounding_box); ++index1)
    {
        if (!is_prepared2)
        {
            for (size_t index2 = begin2; index2 < end2; ++index2)
                prepared2[index2 - begin2] = Intersection::prepare(points2[index2], points2[index2 + 1]);
            is_prepared2 = true;
        }

        const Point & pi = points1[index1];
        const Point & pj = points1[index1 + 1];
        const Prepared prepared1 = Intersection::prepare(pi, pj);

        for (size_t index2 = begin2; index2 < end2; ++index2)
        {
            if (!Intersection::apply(pi, pj, prepared1, points2[index2], points2[index2 + 1], prepared2[index2 - begin2], intersection))
                continue;

            if (visitor(section1, index1, section2, index2, intersection))
                return false;
        }
    }
    return true;
}

/// The same for all sections of two geometries.
template <typename CS, typename Visitor>
bool forEachIntersectingSegmentPair(const SectionList & sections1, const SectionList & sections2, Visitor && visitor)
{
    if (sections1.empty() || sections2.empty())
        return true;

    SegmentIntersectionResult intersection;
    auto section_visitor = [&](const Section & section1, const Section & section2)
    {
        return visitIntersectingSegments<CS>(section1, section2, intersection, visitor);
    };

    PartitionScratch scratch;
    Partition<CS, decltype(section_visitor)> partition(section_visitor, scratch);
    return partition.apply(
        std::span<const Section>(sections1.data(), sections1.size()), std::span<const Section>(sections2.data(), sections2.size()));
}

}
