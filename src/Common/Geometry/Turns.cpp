#include <Common/Geometry/Turns.h>

#include <Common/Geometry/Partition.h>
#include <Common/Geometry/Sections.h>
#include <Common/Geometry/SegmentEnvelope.h>
#include <Common/Geometry/SegmentIntersection.h>
#include <Common/Geometry/SphericalSegmentEnvelope.h>
#include <Common/Geometry/SphericalSegmentIntersection.h>
#include <Common/Geometry/SphericalTrig.h>
#include <Common/Geometry/TurnInfo.h>
#include <Interpreters/CancellationBudget.h>

#include <algorithm>
#include <optional>

namespace DB::Geo
{

namespace
{

using Detail::Section;
using Detail::SectionList;

/// On the sphere a search needs the trigonometric functions of a point several times: for the boxes of the sections,
/// and for every pair of sections the point takes part in. If the caller has no table of them (`SphericalTrigCache`),
/// the search keeps its own.
template <typename CS>
struct OwnTrigCache
{
    explicit OwnTrigCache(size_t /*point_count*/) {}
};

template <>
struct OwnTrigCache<Spherical>
{
    explicit OwnTrigCache(size_t point_count)
    {
        if (!Detail::spherical_trig_table)
            cache.emplace(point_count);
    }

    std::optional<SphericalTrigCache> cache;
};

/// The sections of all rings, in the order of the rings.
template <typename CS>
void sectionalize(const ArealGeometry & geometry, bool reverse, SectionList & sections)
{
    const size_t ring_count = geometry.ringCount();
    for (size_t position = 0; position < ring_count; ++position)
    {
        const ArealRing & ring = geometry.ring(position);
        const PointsView points = reverse ? geometry.ringPoints(ring.multi_index, ring.ring_index, true) : ring.points;
        Detail::sectionalizeRing<CS>(points, ring.multi_index, ring.ring_index, sections);
    }
}

/// A section is monotonic in the first dimension, so its segments that can meet a box are consecutive:
/// the first segments are skipped while their ends are before the box...
template <typename CS>
size_t firstSegmentNearBox(const Section & section, const Box & other_box)
{
    const int direction = section.directions[0];
    const size_t end_index = section.endIndex();
    size_t index = section.begin_index;
    while (index < end_index && SectionStrategy<CS>::preceding(direction, section.points[index + 1], section.bounding_box, other_box))
        ++index;
    return index;
}

/// ... and the segments are taken until one starts after the box.
template <typename CS>
bool segmentIsAfterBox(const Section & section, size_t index, const Box & other_box)
{
    return SectionStrategy<CS>::preceding(-section.directions[0], section.points[index], section.bounding_box, other_box);
}

/// What a search for turns is made with.
struct TurnSearch
{
    Int32 source_index1;
    Int32 source_index2;
    TurnPolicy policy;
    TurnInterrupt interrupt;
    /// Charged with the pairs of segments that are intersected, if not null.
    CancellationBudget * cancellation;
    /// Do not look at the pairs of adjacent segments of one ring.
    bool skip_adjacent;
    Turns & turns;
    /// A scratch object.
    SegmentIntersectionResult intersection;
};

/// Appends the turns of the segments of two sections whose boxes are not disjoint.
/// Returns false if the search has been stopped by the callback.
template <typename CS>
bool turnsInSections(const Section & section1, const Section & section2, TurnSearch & search)
{
    /// A section of zero-length segments is skipped: what it touches is found with the adjacent sections.
    /// Unless it is the only section of its ring.
    if ((section1.duplicate && section1.segmentCount() + 1 < section1.range_count)
        || (section2.duplicate && section2.segmentCount() + 1 < section2.range_count))
        return true;

    /// The segments of the second section to look at are the same for every segment of the first one.
    const size_t section_end1 = section1.endIndex();
    const size_t section_end2 = section2.endIndex();
    const size_t begin2 = firstSegmentNearBox<CS>(section2, section1.bounding_box);
    size_t end2 = begin2;
    while (end2 < section_end2 && !segmentIsAfterBox<CS>(section2, end2, section1.bounding_box))
        ++end2;
    if (begin2 == end2)
        return true;

    const size_t begin1 = firstSegmentNearBox<CS>(section1, section2.bounding_box);
    if (begin1 == section_end1 || segmentIsAfterBox<CS>(section1, begin1, section2.bounding_box))
        return true;

    /// Adjacent segments are the ones that follow each other in a ring (zero-length segments in between do not count),
    /// and the first segment of a ring with its last one. Only the pairs where the second segment follows the first
    /// are recognized, as Boost.Geometry does: the opposite order makes no turns with the policies that are used with it.
    const bool check_adjacent = search.skip_adjacent && search.source_index1 == search.source_index2
        && section1.multi_index == section2.multi_index && section1.ring_index == section2.ring_index;
    const size_t last_segment = section1.range_count - 2;

    SegmentIntersectionResult & intersection = search.intersection;
    Turns & turns = search.turns;

    const Point * points1 = section1.points;
    const Point * points2 = section2.points;

    using Intersection = SegmentIntersection<CS>;
    using Prepared = typename Intersection::Prepared;

    /// A section has no more segments than this.
    constexpr size_t max_segments = Detail::max_segments_in_section + 1;
    chassert(end2 - begin2 <= max_segments);
    Prepared prepared2[max_segments];
    for (size_t index2 = begin2; index2 < end2; ++index2)
        prepared2[index2 - begin2] = Intersection::prepare(points2[index2], points2[index2 + 1]);

    /// Both sections go in one direction in the first dimension. So the segments of the second section that
    /// a segment of the first one can meet are consecutive (the ones before them have not reached it yet,
    /// the ones after them are past it), and from a segment of the first section to the next one both ends
    /// of this window can only move one way: forward if the sections go in the same direction, backward otherwise.
    /// Only the segments in the window are intersected; the others are apart for sure.
    const int direction1 = section1.directions[0];
    const int direction2 = section2.directions[0];
    const bool has_direction = direction2 == 1 || direction2 == -1;
    const bool window_moves_forward = has_direction && direction1 == direction2;
    const bool window_moves_backward = has_direction && direction1 == -direction2;

    size_t window_begin = begin2;
    size_t window_end = end2;
    if (window_moves_forward)
        window_end = begin2;
    else if (window_moves_backward)
        window_begin = end2;

    size_t index1 = begin1;
    do
    {
        const Point & pi = points1[index1];
        const Point & pj = points1[index1 + 1];
        const Prepared prepared1 = Intersection::prepare(pi, pj);
        const Detail::TurnSubRange<CS> range_p(points1, section1.range_count, index1, true);

        if (window_moves_forward)
        {
            /// If the current segment is past a segment of the second section, the next segments are past it too.
            while (window_begin < end2 && Intersection::isPast(prepared2[window_begin - begin2], prepared1, direction2))
                ++window_begin;
            window_end = std::max(window_end, window_begin);
            while (window_end < end2 && !Intersection::isPast(prepared1, prepared2[window_end - begin2], direction2))
                ++window_end;
        }
        else if (window_moves_backward)
        {
            /// A segment of the second section that is past the current segment is past the next ones as well.
            while (window_end > begin2 && Intersection::isPast(prepared1, prepared2[window_end - 1 - begin2], direction2))
                --window_end;
            window_begin = std::min(window_begin, window_end);
            while (window_begin > begin2 && !Intersection::isPast(prepared2[window_begin - 1 - begin2], prepared1, direction2))
                --window_begin;
        }

        if (search.cancellation)
            search.cancellation->chargeUnits(1 + window_end - window_begin);

        for (size_t index2 = window_begin; index2 < window_end; ++index2)
        {
            if (unlikely(check_adjacent))
            {
                const size_t non_duplicate_index1 = section1.non_duplicate_index + (index1 - section1.begin_index);
                const size_t non_duplicate_index2 = section2.non_duplicate_index + (index2 - section2.begin_index);
                if (non_duplicate_index2 == non_duplicate_index1 + 1 || (index1 == 0 && index2 >= last_segment))
                    continue;
            }

            if (!Intersection::apply(pi, pj, prepared1, points2[index2], points2[index2 + 1], prepared2[index2 - begin2], intersection))
                continue;

            /// The search for the next distinct point of the second ring does not skip the first point of the ring
            /// when it wraps around its end, unlike the search in the first ring. In a closed ring the first point
            /// repeats the last one, so the found point is the same; but the limit of steps is reached differently
            /// in rings of repeated points, and rings that are not closed exactly differ too.
            const Detail::TurnSubRange<CS> range_q(points2, section2.range_count, index2, false);

            const size_t size_before = turns.size();
            Detail::TurnInfo<CS>::apply(
                range_p, range_q, intersection,
                SegmentId{search.source_index1, section1.multi_index, section1.ring_index, static_cast<Int32>(index1)},
                SegmentId{search.source_index2, section2.multi_index, section2.ring_index, static_cast<Int32>(index2)},
                search.policy, turns);

            if (search.interrupt.function && turns.size() != size_before
                && search.interrupt.function(search.interrupt.context, turns, size_before))
                return false;
        }

        ++index1;
    } while (index1 < section_end1 && !segmentIsAfterBox<CS>(section1, index1, section2.bounding_box));

    return true;
}

/// The turns between the sections of two geometries.
template <typename CS>
bool turnsBetweenSections(
    const SectionList & sections1, Int32 source_index1, const SectionList & sections2, Int32 source_index2,
    const TurnPolicy & policy, const TurnInterrupt & interrupt, Turns & turns, CancellationBudget * cancellation)
{
    TurnSearch search{source_index1, source_index2, policy, interrupt, cancellation, false, turns, {}};
    auto visitor = [&](const Section & section1, const Section & section2)
    {
        return turnsInSections<CS>(section1, section2, search);
    };

    Detail::PartitionScratch scratch;
    Detail::Partition<CS, decltype(visitor)> partition(visitor, scratch, cancellation);
    return partition.apply(
        std::span<const Section>(sections1.data(), sections1.size()), std::span<const Section>(sections2.data(), sections2.size()));
}

/// The turns between the sections of one geometry.
template <typename CS>
bool turnsAmongSections(
    const SectionList & sections, Int32 source_index, bool skip_adjacent,
    const TurnPolicy & policy, const TurnInterrupt & interrupt, Turns & turns, CancellationBudget * cancellation)
{
    /// Every pair of different sections is visited once. The segments inside one section are not compared:
    /// a monotonic chain does not intersect itself.
    TurnSearch search{source_index, source_index, policy, interrupt, cancellation, skip_adjacent, turns, {}};
    auto visitor = [&](const Section & section1, const Section & section2)
    {
        if (section1.duplicate || section2.duplicate)
            return true;
        return turnsInSections<CS>(section1, section2, search);
    };

    Detail::PartitionScratch scratch;
    Detail::Partition<CS, decltype(visitor)> partition(visitor, scratch, cancellation);
    return partition.apply(std::span<const Section>(sections.data(), sections.size()));
}

}

template <typename CS>
TurnSections<CS>::TurnSections(const ArealGeometry & geometry, bool reverse)
    : point_count(geometry.pointCount())
{
    sectionalize<CS>(geometry, reverse, list);
}

template <typename CS>
bool getTurns(
    const TurnSections<CS> & sections1, Int32 source_index1, const TurnSections<CS> & sections2, Int32 source_index2,
    const TurnPolicy & policy, const TurnInterrupt & interrupt, Turns & turns, CancellationBudget * cancellation)
{
    [[maybe_unused]] OwnTrigCache<CS> trig_cache(sections1.pointCount() + sections2.pointCount());
    return turnsBetweenSections<CS>(
        sections1.sections(), source_index1, sections2.sections(), source_index2, policy, interrupt, turns, cancellation);
}

template <typename CS>
bool getSelfTurns(
    const TurnSections<CS> & sections, Int32 source_index, bool skip_adjacent,
    const TurnPolicy & policy, const TurnInterrupt & interrupt, Turns & turns, CancellationBudget * cancellation)
{
    [[maybe_unused]] OwnTrigCache<CS> trig_cache(sections.pointCount());
    return turnsAmongSections<CS>(sections.sections(), source_index, skip_adjacent, policy, interrupt, turns, cancellation);
}

template <typename CS>
bool getTurns(
    const ArealGeometry & geometry1, Int32 source_index1, bool reverse1,
    const ArealGeometry & geometry2, Int32 source_index2, bool reverse2,
    const TurnPolicy & policy, const TurnInterrupt & interrupt, Turns & turns, CancellationBudget * cancellation)
{
    [[maybe_unused]] OwnTrigCache<CS> trig_cache(geometry1.pointCount() + geometry2.pointCount());

    SectionList sections1;
    SectionList sections2;
    sectionalize<CS>(geometry1, reverse1, sections1);
    sectionalize<CS>(geometry2, reverse2, sections2);
    return turnsBetweenSections<CS>(sections1, source_index1, sections2, source_index2, policy, interrupt, turns, cancellation);
}

template <typename CS>
void getTurns(
    const ArealGeometry & geometry1, Int32 source_index1, bool reverse1,
    const ArealGeometry & geometry2, Int32 source_index2, bool reverse2,
    Turns & turns, CancellationBudget * cancellation)
{
    getTurns<CS>(
        geometry1, source_index1, reverse1, geometry2, source_index2, reverse2, turn_policy_overlay, TurnInterrupt{}, turns, cancellation);
}

template <typename CS>
void getTurns(const ArealGeometry & geometry1, const ArealGeometry & geometry2, bool reverse1, bool reverse2, Turns & turns)
{
    getTurns<CS>(geometry1, 0, reverse1, geometry2, 1, reverse2, turn_policy_overlay, TurnInterrupt{}, turns);
}

template <typename CS>
bool getSelfTurns(
    const ArealGeometry & geometry, bool reverse, Int32 source_index, bool skip_adjacent,
    const TurnPolicy & policy, const TurnInterrupt & interrupt, Turns & turns)
{
    [[maybe_unused]] OwnTrigCache<CS> trig_cache(geometry.pointCount());

    SectionList sections;
    sectionalize<CS>(geometry, reverse, sections);
    return turnsAmongSections<CS>(sections, source_index, skip_adjacent, policy, interrupt, turns, nullptr);
}

template <typename CS>
void getSelfTurns(const ArealGeometry & geometry, bool reverse, Int32 source_index, Turns & turns)
{
    getSelfTurns<CS>(geometry, reverse, source_index, false, turn_policy_overlay, TurnInterrupt{}, turns);
}

template bool getTurns<Cartesian>(
    const ArealGeometry &, Int32, bool, const ArealGeometry &, Int32, bool, const TurnPolicy &, const TurnInterrupt &, Turns &,
    CancellationBudget *);
template void getTurns<Cartesian>(const ArealGeometry &, Int32, bool, const ArealGeometry &, Int32, bool, Turns &, CancellationBudget *);
template void getTurns<Cartesian>(const ArealGeometry &, const ArealGeometry &, bool, bool, Turns &);
template bool getSelfTurns<Cartesian>(const ArealGeometry &, bool, Int32, bool, const TurnPolicy &, const TurnInterrupt &, Turns &);
template void getSelfTurns<Cartesian>(const ArealGeometry &, bool, Int32, Turns &);

template bool getTurns<Spherical>(
    const ArealGeometry &, Int32, bool, const ArealGeometry &, Int32, bool, const TurnPolicy &, const TurnInterrupt &, Turns &,
    CancellationBudget *);
template void getTurns<Spherical>(const ArealGeometry &, Int32, bool, const ArealGeometry &, Int32, bool, Turns &, CancellationBudget *);
template void getTurns<Spherical>(const ArealGeometry &, const ArealGeometry &, bool, bool, Turns &);
template bool getSelfTurns<Spherical>(const ArealGeometry &, bool, Int32, bool, const TurnPolicy &, const TurnInterrupt &, Turns &);
template void getSelfTurns<Spherical>(const ArealGeometry &, bool, Int32, Turns &);

template class TurnSections<Cartesian>;
template bool getTurns<Cartesian>(
    const TurnSections<Cartesian> &, Int32, const TurnSections<Cartesian> &, Int32, const TurnPolicy &, const TurnInterrupt &, Turns &,
    CancellationBudget *);
template bool getSelfTurns<Cartesian>(
    const TurnSections<Cartesian> &, Int32, bool, const TurnPolicy &, const TurnInterrupt &, Turns &, CancellationBudget *);

template class TurnSections<Spherical>;
template bool getTurns<Spherical>(
    const TurnSections<Spherical> &, Int32, const TurnSections<Spherical> &, Int32, const TurnPolicy &, const TurnInterrupt &, Turns &,
    CancellationBudget *);
template bool getSelfTurns<Spherical>(
    const TurnSections<Spherical> &, Int32, bool, const TurnPolicy &, const TurnInterrupt &, Turns &, CancellationBudget *);

}
