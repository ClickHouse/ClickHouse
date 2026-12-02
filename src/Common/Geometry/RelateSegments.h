#pragma once

#include <Common/Geometry/OverlayTypes.h>
#include <Common/Geometry/Partition.h>
#include <Common/Geometry/Sections.h>
#include <Common/Geometry/SegmentEnvelope.h>
#include <Common/Geometry/SegmentIntersection.h>
#include <Common/Geometry/SphericalSegmentEnvelope.h>
#include <Common/Geometry/SphericalSegmentIntersection.h>
#include <Common/Geometry/Types.h>

#include <base/defines.h>

/** The search for the pairs of segments of two geometries (lines or rings in any combination) that have a common point.
  *
  * The boundaries are cut into sections, the pairs of sections with overlapping boxes are found by `Partition`,
  * and in every such pair the segments that can reach the box of the other section are intersected.
  * These are the pairs of segments that Boost.Geometry intersects in `get_turns`: its predicates (`disjoint`, `relate`)
  * decide by the turns of exactly these pairs, so no other pair may be looked at, and none of them skipped.
  */

namespace DB::Geo::Detail
{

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
