#pragma once

#include <Common/Geometry/Math.h>
#include <Common/Geometry/OverlayTypes.h> // IWYU pragma: keep
#include <Common/Geometry/Partition.h>
#include <Common/Geometry/PointInGeometry.h>
#include <Common/Geometry/Sections.h>
#include <Common/Geometry/SegmentEnvelope.h> // IWYU pragma: keep
#include <Common/Geometry/SegmentIntersection.h>
#include <Common/Geometry/SphericalSegmentEnvelope.h> // IWYU pragma: keep
#include <Common/Geometry/SphericalSegmentIntersection.h> // IWYU pragma: keep
#include <Common/Geometry/Types.h>

#include <base/defines.h>

#include <algorithm>
#include <cmath>
#include <limits>

#if defined(__aarch64__) && defined(__ARM_NEON)
#    include <arm_neon.h>
#elif defined(__SSE2__)
#    include <emmintrin.h>
#endif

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

/// Extends the ranges with the coordinates of the points, and clears `all_numbers` if a coordinate is not a number
/// (the ranges are not meaningful then).
///
/// A minimum is a chain of operations each of which waits for the previous one, and the compiler does not make
/// vector operations of it by itself (it must keep the order of the comparisons because of the values that are not
/// numbers). So it is written with vector operations: a point is a vector of its two coordinates,
/// and two points are taken at a time, each into ranges of its own.
inline void accumulateExtent(
    const Point * data, size_t size, Float64 & min_x, Float64 & max_x, Float64 & min_y, Float64 & max_y, bool & all_numbers)
{
    static_assert(sizeof(Point) == 2 * sizeof(Float64));

    Float64 low_x = min_x;
    Float64 high_x = max_x;
    Float64 low_y = min_y;
    Float64 high_y = max_y;
    bool numbers = true;
    size_t i = 0;

#if defined(__aarch64__) && defined(__ARM_NEON)
    if (size >= 4)
    {
        float64x2_t low0 = vdupq_n_f64(std::numeric_limits<Float64>::infinity());
        float64x2_t low1 = low0;
        float64x2_t high0 = vdupq_n_f64(-std::numeric_limits<Float64>::infinity());
        float64x2_t high1 = high0;
        uint64x2_t valid = vdupq_n_u64(~0ULL);
        for (; i + 2 <= size; i += 2)
        {
            const float64x2_t point0 = vld1q_f64(&data[i].x);
            const float64x2_t point1 = vld1q_f64(&data[i + 1].x);
            low0 = vminq_f64(low0, point0);
            high0 = vmaxq_f64(high0, point0);
            low1 = vminq_f64(low1, point1);
            high1 = vmaxq_f64(high1, point1);
            valid = vandq_u64(valid, vandq_u64(vceqq_f64(point0, point0), vceqq_f64(point1, point1)));
        }
        const float64x2_t low = vminq_f64(low0, low1);
        const float64x2_t high = vmaxq_f64(high0, high1);
        low_x = std::min(low_x, vgetq_lane_f64(low, 0));
        low_y = std::min(low_y, vgetq_lane_f64(low, 1));
        high_x = std::max(high_x, vgetq_lane_f64(high, 0));
        high_y = std::max(high_y, vgetq_lane_f64(high, 1));
        numbers = (vgetq_lane_u64(valid, 0) & vgetq_lane_u64(valid, 1)) == ~0ULL;
    }
#elif defined(__SSE2__)
    if (size >= 4)
    {
        __m128d low0 = _mm_set1_pd(std::numeric_limits<Float64>::infinity());
        __m128d low1 = low0;
        __m128d high0 = _mm_set1_pd(-std::numeric_limits<Float64>::infinity());
        __m128d high1 = high0;
        __m128d valid = _mm_cmpeq_pd(low0, low0);
        for (; i + 2 <= size; i += 2)
        {
            const __m128d point0 = _mm_loadu_pd(&data[i].x);
            const __m128d point1 = _mm_loadu_pd(&data[i + 1].x);
            low0 = _mm_min_pd(low0, point0);
            high0 = _mm_max_pd(high0, point0);
            low1 = _mm_min_pd(low1, point1);
            high1 = _mm_max_pd(high1, point1);
            valid = _mm_and_pd(valid, _mm_and_pd(_mm_cmpeq_pd(point0, point0), _mm_cmpeq_pd(point1, point1)));
        }
        Float64 low[2];
        Float64 high[2];
        _mm_storeu_pd(low, _mm_min_pd(low0, low1));
        _mm_storeu_pd(high, _mm_max_pd(high0, high1));
        low_x = std::min(low_x, low[0]);
        low_y = std::min(low_y, low[1]);
        high_x = std::max(high_x, high[0]);
        high_y = std::max(high_y, high[1]);
        numbers = _mm_movemask_pd(valid) == 3;
    }
#endif

    for (; i < size; ++i)
    {
        const Float64 x = data[i].x;
        const Float64 y = data[i].y;
        low_x = x < low_x ? x : low_x;
        high_x = x > high_x ? x : high_x;
        low_y = y < low_y ? y : low_y;
        high_y = y > high_y ? y : high_y;
        numbers &= (x == x) & (y == y);
    }

    min_x = low_x;
    max_x = high_x;
    min_y = low_y;
    max_y = high_y;
    all_numbers &= numbers;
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

/// The ranges of the coordinates of a few points of a geometry: of up to eight points, spread evenly, of each
/// of its first parts. They are inside the ranges of all points and cost almost nothing to find.
/// A coordinate that is not a number is left out.
inline PlaneExtent sampleExtent(const GeometryView & geometry)
{
    PlaneExtent res;
    size_t part_count = 0;
    for (const Part & part : geometry.parts)
    {
        if (part.size == 0)
            continue;

        const size_t count = std::min<size_t>(part.size, 8);
        const size_t step = part.size / count;
        for (size_t i = 0; i < count; ++i)
        {
            const Point & point = part.data[i * step];
            res.min_x = std::min(res.min_x, point.x);
            res.max_x = std::max(res.max_x, point.x);
            res.min_y = std::min(res.min_y, point.y);
            res.max_y = std::max(res.max_y, point.y);
        }

        if (++part_count == 4)
            break;
    }
    return res;
}

/// The ranges of the coordinates of two geometries certainly overlap in both dimensions: a few points of each
/// show it already. The ranges of all points are wider than the ranges of a few, so they overlap too:
/// neither `certainlyApartInX` nor `segmentsCertainlyApart` can hold, and the ranges of all points, which take
/// a pass over the points to find, would tell nothing. (This is the case of geometries that overlap or are nested;
/// for geometries that are apart, the points do not show an overlap, and the pass is made.)
inline bool extentsCertainlyOverlap(const GeometryView & a, const GeometryView & b)
{
    /// For a few points the pass costs less than this.
    if (pointCount(a) + pointCount(b) < 64)
        return false;

    /// (If a coordinate is not a number, the ranges of all points are not used either.)
    const PlaneExtent sample_a = sampleExtent(a);
    const PlaneExtent sample_b = sampleExtent(b);
    return sample_a.min_x <= sample_b.max_x && sample_b.min_x <= sample_a.max_x
        && sample_a.min_y <= sample_b.max_y && sample_b.min_y <= sample_a.max_y;
}

/// A guess that two geometries are at different places or of different sizes: the ranges of a few points of each
/// differ by more than a quarter of the size. Nothing follows from it; it is used to choose which test to make first.
inline bool extentsLikelyDiffer(const GeometryView & a, const GeometryView & b)
{
    const PlaneExtent sample_a = sampleExtent(a);
    const PlaneExtent sample_b = sampleExtent(b);
    const Float64 size = std::max(
        {sample_a.max_x - sample_a.min_x, sample_a.max_y - sample_a.min_y, sample_b.max_x - sample_b.min_x, sample_b.max_y - sample_b.min_y});
    const Float64 threshold = size / 4;
    return std::fabs(sample_a.min_x - sample_b.min_x) > threshold || std::fabs(sample_a.max_x - sample_b.max_x) > threshold
        || std::fabs(sample_a.min_y - sample_b.min_y) > threshold || std::fabs(sample_a.max_y - sample_b.max_y) > threshold;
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
