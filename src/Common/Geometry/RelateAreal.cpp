#include <Common/Geometry/RelateAreal.h>

#include <Common/Geometry/OverlayTypes.h>
#include <Common/Geometry/PointInGeometry.h>
#include <Common/Geometry/RelateSegments.h>
#include <Common/Geometry/RelateTurnOrder.h>
#include <Common/Geometry/Side.h>
#include <Common/Geometry/SphericalTrig.h>
#include <Common/Geometry/TurnInfo.h>
#include <Common/Geometry/Turns.h>

#include <algorithm>
#include <cstddef>
#include <new>
#include <span>
#include <type_traits>

/** The relation of two areal geometries, found the way Boost.Geometry does (`detail::relate::areal_areal`):
  * 1. The turns between the boundaries: every turn tells how the boundaries meet there (they cross, touch, or overlap).
  * 2. The polygons without turns: such a polygon is inside the other geometry or outside it as a whole,
  *    which a single point of it tells.
  * 3. The turns in their order along the rings of each geometry: where a ring enters the other geometry
  *    and where it leaves it.
  * 4. The rings without turns of the polygons that have turns (and the rings that only touch the other geometry).
  *
  * Every stage is skipped if nothing it could find can change the answer, and the search stops as soon as
  * the answer is certainly "no".
  */

namespace DB::Geo
{

namespace
{

using Detail::RelateField;
using Detail::RelateResult;
using Operation = TurnOperationType;
using TurnsView = std::span<const Turn>;

constexpr RelateField interior = RelateField::Interior;
constexpr RelateField boundary = RelateField::Boundary;
constexpr RelateField exterior = RelateField::Exterior;

/// Finds the rings of the polygons of an areal geometry by their numbers.
class PolygonIndex
{
public:
    /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-member-init, hicpp-member-init): the inline list is written as far as it is read.
    explicit PolygonIndex(const GeometryView & geometry_)
        : geometry(geometry_)
    {
        const auto & parts = geometry.parts;
        for (size_t i = 0; i < parts.size(); ++i)
            polygon_count += i == 0 || parts[i].starts_polygon;

        if (polygon_count > inline_capacity)
        {
            heap_first_parts.resize(polygon_count);
            first_parts = heap_first_parts.data();
        }

        size_t polygon = 0;
        for (size_t i = 0; i < parts.size(); ++i)
            if (i == 0 || parts[i].starts_polygon)
            {
                first_parts[polygon] = static_cast<UInt32>(i);
                ++polygon;
            }
    }

    PolygonIndex(const PolygonIndex &) = delete;
    PolygonIndex & operator=(const PolygonIndex &) = delete;

    [[nodiscard]] size_t polygonCount() const { return polygon_count; }

    [[nodiscard]] size_t interiorRingCount(Int32 multi_index) const { return partsEnd(multi_index) - first_parts[multi_index] - 1; }

    /// The points of a ring (-1 is the exterior ring), as they are stored. An empty view if there is no such ring.
    [[nodiscard]] PointsView ringPoints(Int32 multi_index, Int32 ring_index) const
    {
        if (multi_index < 0 || static_cast<size_t>(multi_index) >= polygon_count || ring_index < -1)
            return {};
        const size_t position = first_parts[multi_index] + static_cast<size_t>(ring_index + 1);
        return position < partsEnd(multi_index) ? geometry.parts[position].points() : PointsView();
    }

private:
    static constexpr size_t inline_capacity = 8;

    const GeometryView & geometry;
    size_t polygon_count = 0;
    UInt32 inline_first_parts[inline_capacity];
    Vector<UInt32> heap_first_parts;
    UInt32 * first_parts = inline_first_parts;

    [[nodiscard]] size_t partsEnd(Int32 multi_index) const
    {
        return static_cast<size_t>(multi_index) + 1 < polygon_count ? first_parts[multi_index + 1] : geometry.parts.size();
    }
};

/// The other geometry, as the place of a point is looked up in it.
struct PointLocator
{
    const GeometryView & geometry;
    /// It is known that every point that is asked about is outside (see `Detail::certainlyApartInX`).
    bool all_outside;

    template <typename CS>
    [[nodiscard]] int position(const Point & point) const
    {
        return all_outside ? -1 : pointInGeometry<CS>(point, geometry);
    }
};

/// What is known before the turns are looked for.
struct RelateHints
{
    /// No two segments of the geometries have a common point.
    bool no_turns = false;
    /// And no point of one geometry is in the other one or on its boundary.
    bool all_outside = false;
};

/// The interior of the first geometry reaches into the second one (and the boundary with it; and the exterior
/// of the second geometry does not cover the first one).
void updateInside(RelateResult & result, bool transpose)
{
    result.update(interior, interior, '2', transpose);
    result.update(boundary, interior, '1', transpose);
    result.update(exterior, interior, '2', transpose);
}

/// The interior of the first geometry reaches outside the second one.
void updateOutside(RelateResult & result, bool transpose)
{
    result.update(interior, exterior, '2', transpose);
    result.update(boundary, exterior, '1', transpose);
}

/// The turns of two geometries, as they are found. Most pairs of geometries have a few turns or none:
/// the first ones are kept inside this object, and nothing is allocated for them.
class TurnsBuffer
{
public:
    /// The inline turns are constructed as they are added.
    TurnsBuffer() {} /// NOLINT(cppcoreguidelines-pro-type-member-init, hicpp-member-init, modernize-use-equals-default, hicpp-use-equals-default)
    TurnsBuffer(const TurnsBuffer &) = delete;
    TurnsBuffer & operator=(const TurnsBuffer &) = delete;

    [[nodiscard]] size_t size() const { return count; }
    [[nodiscard]] bool empty() const { return count == 0; }
    [[nodiscard]] size_t capacity() const { return is_inline ? inline_capacity : heap.capacity(); }

    void reserve(size_t new_capacity)
    {
        if (new_capacity <= capacity())
            return;

        heap.reserve(new_capacity);
        if (is_inline)
        {
            heap.assign(turns, turns + count);
            is_inline = false;
        }
        turns = heap.data();
    }

    Turn & emplace_back() /// NOLINT(readability-identifier-naming)
    {
        if (is_inline)
        {
            if (count < inline_capacity)
            {
                Turn & res = *::new (static_cast<void *>(turns + count)) Turn();
                ++count;
                return res;
            }
            reserve(2 * inline_capacity);
        }

        heap.emplace_back();
        turns = heap.data();
        Turn & res = turns[count];
        ++count;
        return res;
    }

    [[nodiscard]] TurnsView view() const { return TurnsView(turns, count); }

private:
    static_assert(std::is_trivially_copyable_v<Turn> && std::is_trivially_destructible_v<Turn>);

    static constexpr size_t inline_capacity = 8;

    alignas(Turn) std::byte inline_storage[inline_capacity * sizeof(Turn)];
    Vector<Turn> heap;
    Turn * turns = std::launder(reinterpret_cast<Turn *>(inline_storage));
    size_t count = 0;
    bool is_inline = true;
};

/// What the turns of a pair of segments tell at once, while the turns are being found.
/// Returns true if the answer is known and the search can stop.
bool updateByNewTurns(RelateResult & result, TurnsView turns, size_t first_new_turn)
{
    for (size_t i = first_new_turn; i < turns.size(); ++i)
    {
        for (size_t op_id = 0; op_id < 2; ++op_id)
        {
            const bool transpose = op_id != 0;
            switch (turns[i].operations[op_id].operation)
            {
                case Operation::Union:
                case Operation::Intersection:
                    result.update(boundary, boundary, '0', transpose);
                    break;
                case Operation::Continue:
                    /// The boundaries go together, with the interiors on the same side.
                    result.update(boundary, boundary, '1', transpose);
                    result.update(interior, interior, '2', transpose);
                    break;
                case Operation::Blocked:
                    /// The boundaries go together, with the interiors on the opposite sides.
                    result.update(boundary, boundary, '1', transpose);
                    result.update(interior, exterior, '2', transpose);
                    break;
                case Operation::None:
                case Operation::Opposite:
                    break;
            }
        }
    }
    return result.interrupt;
}

/// Looks at a polygon that has no turns with the other geometry.
template <typename CS>
class NoTurnsPredicate
{
public:
    NoTurnsPredicate(const PointLocator & other_, RelateResult & result_, bool transpose_)
        : other(other_)
        , result(result_)
        , transpose(transpose_)
    {
        if (!result.mayUpdate(interior, interior, '2', transpose)
            && !result.mayUpdate(boundary, interior, '1', transpose)
            && !result.mayUpdate(exterior, interior, '2', transpose))
            flags |= 1;

        if (!result.mayUpdate(interior, exterior, '2', transpose)
            && !result.mayUpdate(boundary, exterior, '1', transpose))
            flags |= 2;
    }

    /// Returns false if the other polygons do not have to be looked at.
    bool operator()(const PolygonIndex & geometry, Int32 multi_index)
    {
        if (flags == 3)
            return false;

        const PointsView outer = geometry.ringPoints(multi_index, -1);
        if (outer.empty())
            return true;

        /// The first point of the exterior ring tells where the polygon is: it does not meet the other boundary.
        /// (A point on the boundary can be only if the geometries are not valid; it is taken as outside.)
        const bool inside = other.template position<CS>(outer[0]) > 0;
        if (inside)
        {
            updateInside(result, transpose);
            flags |= 1;
        }
        else
        {
            updateOutside(result, transpose);
            flags |= 2;
        }

        /// A hole of the polygon can surround a part of the other geometry (if the polygon is inside),
        /// or contain one (if it is outside): the first hole that is on the other side tells.
        const Int32 hole_count = static_cast<Int32>(geometry.interiorRingCount(multi_index));
        for (Int32 ring_index = 0; ring_index < hole_count; ++ring_index)
        {
            const PointsView hole = geometry.ringPoints(multi_index, ring_index);
            if (hole.empty())
                continue;

            const int hole_position = other.template position<CS>(hole[0]);
            if (inside && hole_position < 0)
            {
                updateOutside(result, transpose);
                flags |= 2;
                break;
            }
            if (!inside && hole_position > 0)
            {
                updateInside(result, transpose);
                flags |= 1;
                break;
            }
        }

        return flags != 3 && !result.interrupt;
    }

private:
    const PointLocator & other;
    RelateResult & result;
    bool transpose;
    /// 1: nothing to learn about the inside of the other geometry; 2: about its outside.
    int flags = 0;
};

/// Calls the predicate for the polygons of `geometry` that have no turns, until it returns false.
/// `op_id` tells which operation of a turn is of this geometry.
template <typename CS>
void forEachPolygonWithoutTurns(TurnsView turns, size_t op_id, const PolygonIndex & geometry, NoTurnsPredicate<CS> & predicate)
{
    const size_t polygon_count = geometry.polygonCount();
    if (turns.empty())
    {
        for (size_t i = 0; i < polygon_count; ++i)
            if (!predicate(geometry, static_cast<Int32>(i)))
                break;
        return;
    }

    if (polygon_count <= 1)
        return;

    Vector<UInt8> has_turns(polygon_count, 0);
    for (const Turn & turn : turns)
        has_turns[turn.operations[op_id].seg_id.multi_index] = 1;

    for (size_t i = 0; i < polygon_count; ++i)
        if (!has_turns[i] && !predicate(geometry, static_cast<Int32>(i)))
            break;
}

/// The order of operations at one point of a ring: `rank_union`, `rank_intersection`, then blocked and continue.
int operationRank(Operation operation, int rank_union, int rank_intersection)
{
    switch (operation)
    {
        case Operation::None: return 0;
        case Operation::Union: return rank_union;
        case Operation::Intersection: return rank_intersection;
        case Operation::Blocked: return 3;
        case Operation::Continue: return 4;
        case Operation::Opposite: return 0;
    }
    return -1;
}

/// The order of the turns at one point of a ring of one of the geometries (the one of the operation `op_id`).
/// Where the ring meets several rings of the other geometry, the operations are ordered so that the ring
/// first leaves what it was in and then enters the next thing; relative to the exterior ring and a hole
/// of the same polygon it is the other way round.
struct LessOperationAreal
{
    bool operator()(const Turn & left, const Turn & right, size_t op_id) const
    {
        const SegmentId & left_other_id = left.operations[1 - op_id].seg_id;
        const SegmentId & right_other_id = right.operations[1 - op_id].seg_id;
        const Operation left_operation = left.operations[op_id].operation;
        const Operation right_operation = right.operations[op_id].operation;

        if (left_other_id.multi_index == right_other_id.multi_index && left_other_id.ring_index != right_other_id.ring_index)
        {
            if (left_other_id.ring_index == -1)
            {
                if (left_operation == Operation::Union)
                    return false;
                if (left_operation == Operation::Intersection)
                    return true;
            }
            else if (right_other_id.ring_index == -1)
            {
                if (right_operation == Operation::Union)
                    return true;
                if (right_operation == Operation::Intersection)
                    return false;
            }
            return operationRank(left_operation, 2, 1) < operationRank(right_operation, 2, 1);
        }

        return operationRank(left_operation, 1, 2) < operationRank(right_operation, 1, 2);
    }
};

/// Walks the turns in their order along the rings of one geometry and finds where a ring really enters
/// the other geometry and where it really leaves it: at a point where it touches several rings of the other geometry,
/// it can leave one and enter another at once, which is neither.
template <typename CS>
class TurnsAnalyser
{
public:
    TurnsAnalyser(size_t op_id_, RelateResult & result_)
        : op_id(op_id_)
        , transpose(op_id_ != 0)
        , result(result_)
    {
    }

    void apply(const Turn & turn)
    {
        const Operation operation = turn.operations[op_id].operation;
        if (operation != Operation::Union && operation != Operation::Intersection
            && operation != Operation::Blocked && operation != Operation::Continue)
            return;

        const SegmentId & seg_id = turn.operations[op_id].seg_id;
        const bool first_in_ring = !previous_turn
            || previous_turn->operations[op_id].seg_id.multi_index != seg_id.multi_index
            || previous_turn->operations[op_id].seg_id.ring_index != seg_id.ring_index;

        if (previous_turn && (exit_detected || enter_detected))
        {
            const bool another_point = first_in_ring || !Detail::turnsOnTheSamePoint<CS>(op_id, *previous_turn, turn);

            if (exit_detected)
            {
                if (another_point)
                {
                    updateOutside(result, transpose);
                    exit_detected = false;
                }
                else if (operation != Operation::Union)
                    exit_detected = false;
            }

            if (enter_detected)
            {
                if (another_point)
                {
                    updateInside(result, transpose);
                    enter_detected = false;
                }
                else if (operation != Operation::Intersection)
                    enter_detected = false;
            }
        }

        if (operation == Operation::Union)
            exit_detected = true;
        else if (operation == Operation::Intersection && turn.operations[1 - op_id].operation != Operation::Intersection)
            enter_detected = true;

        previous_turn = &turn;
    }

    /// After the last turn.
    void finish()
    {
        if (exit_detected)
        {
            updateOutside(result, transpose);
            exit_detected = false;
        }

        if (enter_detected)
        {
            updateInside(result, transpose);
            enter_detected = false;
        }
    }

private:
    size_t op_id;
    bool transpose;
    RelateResult & result;
    const Turn * previous_turn = nullptr;
    bool enter_detected = false;
    bool exit_detected = false;
};

/// Looks at the rings that the walk along the turns tells nothing about: the rings without turns of the polygons
/// that have turns, and the rings whose turns only say that the ring touches the other geometry.
template <typename CS>
class UncertainRingsAnalyser
{
public:
    UncertainRingsAnalyser(size_t op_id_, RelateResult & result_, const PolygonIndex & geometry_, const PointLocator & other_)
        : op_id(op_id_)
        , transpose(op_id_ != 0)
        , result(result_)
        , geometry(geometry_)
        , other(other_)
        , interrupt(result_.interrupt)
    {
        if (!result.mayUpdate(interior, interior, '2', transpose))
            flags |= 1;

        if (!result.mayUpdate(interior, exterior, '2', transpose) && !result.mayUpdate(boundary, exterior, '1', transpose))
            flags |= 2;

        if (!result.mayUpdate(boundary, interior, '1', transpose) && !result.mayUpdate(exterior, interior, '2', transpose))
            flags |= 4;
    }

    /// `order` is the turns in their order along the rings of this geometry.
    void apply(TurnsView turns, const UInt32 * order, size_t count)
    {
        if (count == 0)
            return;

        const SegmentId * previous_id = &turns[order[0]].operations[op_id].seg_id;
        ringsWithoutTurns(previous_id->multi_index, -1, previous_id->ring_index);

        for (size_t i = 1; i < count; ++i)
        {
            const SegmentId * current_id = &turns[order[i]].operations[op_id].seg_id;
            if (previous_id->multi_index == current_id->multi_index)
            {
                if (previous_id->ring_index != current_id->ring_index)
                {
                    lastTurnOfRing(turns[order[i - 1]]);
                    ringsWithoutTurns(current_id->multi_index, previous_id->ring_index + 1, current_id->ring_index);
                }
            }
            else
            {
                lastTurnOfRing(turns[order[i - 1]]);
                ringsAfter(*previous_id);
                ringsWithoutTurns(current_id->multi_index, -1, current_id->ring_index);
            }

            if (interrupt)
                return;

            previous_id = current_id;
        }

        lastTurnOfRing(turns[order[count - 1]]);
        ringsAfter(*previous_id);
    }

private:
    size_t op_id;
    bool transpose;
    RelateResult & result;
    const PolygonIndex & geometry;
    const PointLocator & other;
    /// Nothing more can be learnt.
    bool interrupt;
    /// 1: the interior is known to reach inside the other geometry; 2: outside of it;
    /// 4: nothing to learn about the boundary and the exterior relative to the inside of the other geometry.
    int flags = 0;

    /// A ring without turns is inside the other geometry or outside it as a whole.
    void ringWithoutTurns(Int32 multi_index, Int32 ring_index)
    {
        if (flags == 7)
            return;

        const PointsView ring = geometry.ringPoints(multi_index, ring_index);
        if (ring.empty())
            return;

        if (other.template position<CS>(ring[0]) > 0)
        {
            updateInside(result, transpose);
            flags |= 1 | 4;
        }
        else
        {
            result.update(boundary, exterior, '1', transpose);
            result.update(interior, exterior, '2', transpose);
            flags |= 2;
        }

        interrupt = flags == 7 || result.interrupt;
    }

    /// The rings of a polygon from `first` to `last - 1` (-1 is the exterior ring).
    void ringsWithoutTurns(Int32 multi_index, Int32 first, Int32 last)
    {
        for (Int32 ring_index = first; ring_index < last; ++ring_index)
            ringWithoutTurns(multi_index, ring_index);
    }

    /// The rings of the polygon that follow the ring of a turn.
    void ringsAfter(const SegmentId & seg_id)
    {
        ringsWithoutTurns(seg_id.multi_index, seg_id.ring_index + 1, static_cast<Int32>(geometry.interiorRingCount(seg_id.multi_index)));
    }

    /// The last turn of a ring is taken to tell about the whole ring if both boundaries turn the same way there:
    /// then the ring only touches the other geometry (from the inside or from the outside).
    void lastTurnOfRing(const Turn & turn)
    {
        if ((flags & 6) == 6)
            return;

        if (turn.both(Operation::Intersection))
        {
            updateInside(result, transpose);
            flags |= 1 | 4;
        }
        else if (turn.both(Operation::Union))
        {
            result.update(boundary, exterior, '1', transpose);
            result.update(interior, exterior, '2', transpose);
            flags |= 2;
        }
        else
            return;

        interrupt = flags == 7 || result.interrupt;
    }
};

bool mayLearnFromTurns(const RelateResult & result, bool transpose)
{
    return result.mayUpdate(interior, interior, '2', transpose)
        || result.mayUpdate(interior, exterior, '2', transpose)
        || result.mayUpdate(boundary, interior, '1', transpose)
        || result.mayUpdate(boundary, exterior, '1', transpose)
        || result.mayUpdate(exterior, interior, '2', transpose);
}

/// The stages 3 and 4 for one of the geometries. Returns false if the answer is known.
template <typename CS>
bool analyseTurns(
    size_t op_id, TurnsView turns, Detail::RelateTurnOrder & order, const PolygonIndex & geometry, const PointLocator & other, RelateResult & result)
{
    const bool transpose = op_id != 0;
    if (!mayLearnFromTurns(result, transpose))
        return true;

    order.template sort<CS>(turns.data(), op_id, LessOperationAreal{});

    TurnsAnalyser<CS> analyser(op_id, result);
    for (size_t i = 0; i < order.size(); ++i)
    {
        analyser.apply(turns[order.data()[i]]);
        if (result.interrupt)
            return false;
    }
    analyser.finish();
    if (result.interrupt)
        return false;

    if (mayLearnFromTurns(result, transpose))
    {
        UncertainRingsAnalyser<CS> rings_analyser(op_id, result, geometry, other);
        rings_analyser.apply(turns, order.data(), order.size());
        if (result.interrupt)
            return false;
    }

    return true;
}

/// The turns of the two geometries, in the order in which Boost.Geometry finds them; `result` learns from every
/// pair of segments at once, and the search stops when the answer is known.
template <typename CS>
void findTurns(const GeometryView & geometry1, const GeometryView & geometry2, RelateResult & result, TurnsBuffer & turns)
{
    const Detail::SectionedGeometry<CS> sections1(geometry1);
    const Detail::SectionedGeometry<CS> sections2(geometry2);

    auto visitor = [&](const Detail::Section & section1, size_t index1, const Detail::Section & section2, size_t index2, const SegmentIntersectionResult & info)
    {
        const size_t size_before = turns.size();

        /// The search for the next distinct point wraps around the end of a ring differently in the two geometries.
        const Detail::TurnSubRange<CS> range_p(section1.points, section1.range_count, index1, true);
        const Detail::TurnSubRange<CS> range_q(section2.points, section2.range_count, index2, false);

        Detail::TurnInfo<CS>::apply(
            range_p, range_q, info,
            SegmentId{0, section1.multi_index, section1.ring_index, static_cast<Int32>(index1)},
            SegmentId{1, section2.multi_index, section2.ring_index, static_cast<Int32>(index2)},
            turn_policy_relate, turns);

        return turns.size() != size_before && updateByNewTurns(result, turns.view(), size_before);
    };
    Detail::forEachIntersectingSegmentPair<CS>(sections1.sectionList(), sections2.sectionList(), visitor);
}

/// With `reverse1` (`reverse2`), the rings of the geometry are oriented the other way round. Only the turns depend on it:
/// they are found with the rings read backwards. A point is inside a ring whatever its orientation is.
template <typename CS>
void relate(
    const GeometryView & view1, const GeometryView & view2, bool reverse1, bool reverse2, const RelateHints & hints,
    RelateResult & result, Detail::RelateDiagnostics * diagnostics)
{
    /// The geometries are bounded: their exteriors always have a common part.
    result.update(exterior, exterior, '2');
    if (result.interrupt)
        return;

    TurnsBuffer found_turns;
    /// The turns of rings that are read backwards are found by the general search, which has a container of its own.
    Turns turns_of_reversed;
    TurnsView turns;
    if (!hints.no_turns)
    {
        if (reverse1 || reverse2)
        {
            const ArealGeometry areal1(view1);
            const ArealGeometry areal2(view2);
            auto on_new_turns = [&](const Turns & found, size_t first_new_turn) { return updateByNewTurns(result, found, first_new_turn); };
            getTurns<CS>(areal1, 0, reverse1, areal2, 1, reverse2, turn_policy_relate, TurnInterrupt::of(on_new_turns), turns_of_reversed);
            turns = turns_of_reversed;
        }
        else
        {
            findTurns<CS>(view1, view2, result, found_turns);
            turns = found_turns.view();
        }

        if (result.interrupt)
            return;
    }

    const PolygonIndex geometry1(view1);
    const PolygonIndex geometry2(view2);
    const PointLocator locator1{view1, hints.all_outside};
    const PointLocator locator2{view2, hints.all_outside};

    NoTurnsPredicate<CS> predicate1(locator2, result, false);
    forEachPolygonWithoutTurns(turns, 0, geometry1, predicate1);
    if (result.interrupt)
        return;

    NoTurnsPredicate<CS> predicate2(locator1, result, true);
    forEachPolygonWithoutTurns(turns, 1, geometry2, predicate2);
    if (result.interrupt)
        return;

    if (turns.empty())
        return;

    Detail::RelateTurnOrder order(turns.size());
    if (analyseTurns<CS>(0, turns, order, geometry1, locator2, result))
        analyseTurns<CS>(1, turns, order, geometry2, locator1, result);

    if (diagnostics)
        diagnostics->undefined_turn_order = order.isUndefined();
}

}

namespace Detail
{

template <typename CS>
bool relateAreal(
    const GeometryView & a, const GeometryView & b, const RelateMask & mask, bool reverse_a, bool reverse_b, RelateDiagnostics * diagnostics)
{
    const TrigCacheFor<CS> trig_cache(pointCount(a) + pointCount(b));

    /// Geometries that are apart are the most frequent case: the ranges of their coordinates tell it at once.
    RelateHints hints;
    if constexpr (std::is_same_v<CS, Cartesian>)
    {
        if (!extentsCertainlyOverlap(a, b))
        {
            const PlaneExtent extent_a = planeExtent(a);
            const PlaneExtent extent_b = planeExtent(b);
            if (extent_a.usable && extent_b.usable)
            {
                hints.all_outside = certainlyApartInX(extent_a, extent_b);
                hints.no_turns = hints.all_outside || segmentsCertainlyApart(extent_a, extent_b);
            }
        }
    }

    RelateResult result(mask);
    relate<CS>(a, b, reverse_a, reverse_b, hints, result, diagnostics);
    return result.result();
}

template bool relateAreal<Cartesian>(const GeometryView &, const GeometryView &, const RelateMask &, bool, bool, RelateDiagnostics *);
template bool relateAreal<Spherical>(const GeometryView &, const GeometryView &, const RelateMask &, bool, bool, RelateDiagnostics *);

}

template <typename CS>
bool relateAreal(const GeometryView & a, const GeometryView & b, const RelateMask & mask, bool reverse_a, bool reverse_b)
{
    return Detail::relateAreal<CS>(a, b, mask, reverse_a, reverse_b, nullptr);
}

template bool relateAreal<Cartesian>(const GeometryView &, const GeometryView &, const RelateMask &, bool, bool);
template bool relateAreal<Spherical>(const GeometryView &, const GeometryView &, const RelateMask &, bool, bool);

}
