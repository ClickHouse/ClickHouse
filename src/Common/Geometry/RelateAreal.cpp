#include <Common/Geometry/RelateAreal.h>

#include <Common/Geometry/OverlayTypes.h>
#include <Common/Geometry/PointInGeometry.h>
#include <Common/Geometry/RelateTurnOrder.h>
#include <Common/Geometry/Side.h>
#include <Common/Geometry/SphericalTrig.h>
#include <Common/Geometry/Turns.h>

#include <algorithm>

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

constexpr RelateField interior = RelateField::Interior;
constexpr RelateField boundary = RelateField::Boundary;
constexpr RelateField exterior = RelateField::Exterior;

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

/// What the turns of a pair of segments tell at once, while the turns are being found.
/// Returns true if the answer is known and the search can stop.
bool updateByNewTurns(RelateResult & result, const Turns & turns, size_t first_new_turn)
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
    NoTurnsPredicate(const ArealGeometry & other_, RelateResult & result_, bool transpose_)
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
    bool operator()(const ArealGeometry & geometry, Int32 multi_index)
    {
        if (flags == 3)
            return false;

        const PointsView outer = geometry.ringPoints(multi_index, -1);
        if (outer.empty())
            return true;

        /// The first point of the exterior ring tells where the polygon is: it does not meet the other boundary.
        /// (A point on the boundary can be only if the geometries are not valid; it is taken as outside.)
        const bool inside = pointInGeometry<CS>(outer[0], other) > 0;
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

            const int hole_position = pointInGeometry<CS>(hole[0], other);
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
    const ArealGeometry & other;
    RelateResult & result;
    bool transpose;
    /// 1: nothing to learn about the inside of the other geometry; 2: about its outside.
    int flags = 0;
};

/// Calls the predicate for the polygons of `geometry` that have no turns, until it returns false.
/// `op_id` tells which operation of a turn is of this geometry.
template <typename CS>
void forEachPolygonWithoutTurns(const Turns & turns, size_t op_id, const ArealGeometry & geometry, NoTurnsPredicate<CS> & predicate)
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
    UncertainRingsAnalyser(size_t op_id_, RelateResult & result_, const ArealGeometry & geometry_, const ArealGeometry & other_)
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
    void apply(const Turns & turns, const UInt32 * order, size_t count)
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
    const ArealGeometry & geometry;
    const ArealGeometry & other;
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

        if (pointInGeometry<CS>(ring[0], other) > 0)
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
    size_t op_id, const Turns & turns, Detail::RelateTurnOrder & order, const ArealGeometry & geometry, const ArealGeometry & other, RelateResult & result)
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

/// With `reverse1` (`reverse2`), the rings of the geometry are oriented the other way round. Only the turns depend on it:
/// they are found with the rings read backwards. A point is inside a ring whatever its orientation is.
template <typename CS>
void relate(const ArealGeometry & geometry1, const ArealGeometry & geometry2, bool reverse1, bool reverse2, RelateResult & result)
{
    /// The geometries are bounded: their exteriors always have a common part.
    result.update(exterior, exterior, '2');
    if (result.interrupt)
        return;

    Turns turns;
    auto on_new_turns = [&](const Turns & found, size_t first_new_turn) { return updateByNewTurns(result, found, first_new_turn); };
    getTurns<CS>(geometry1, 0, reverse1, geometry2, 1, reverse2, turn_policy_relate, TurnInterrupt::of(on_new_turns), turns);
    if (result.interrupt)
        return;

    NoTurnsPredicate<CS> predicate1(geometry2, result, false);
    forEachPolygonWithoutTurns(turns, 0, geometry1, predicate1);
    if (result.interrupt)
        return;

    NoTurnsPredicate<CS> predicate2(geometry1, result, true);
    forEachPolygonWithoutTurns(turns, 1, geometry2, predicate2);
    if (result.interrupt)
        return;

    if (turns.empty())
        return;

    Detail::RelateTurnOrder order(turns.size());
    if (!analyseTurns<CS>(0, turns, order, geometry1, geometry2, result))
        return;
    analyseTurns<CS>(1, turns, order, geometry2, geometry1, result);
}

}

template <typename CS>
bool relateAreal(const GeometryView & a, const GeometryView & b, const RelateMask & mask, bool reverse_a, bool reverse_b)
{
    const ArealGeometry geometry1(a);
    const ArealGeometry geometry2(b);
    const TrigCacheFor<CS> trig_cache(geometry1.pointCount() + geometry2.pointCount());

    RelateResult result(mask);
    relate<CS>(geometry1, geometry2, reverse_a, reverse_b, result);
    return result.result();
}

template bool relateAreal<Cartesian>(const GeometryView &, const GeometryView &, const RelateMask &, bool, bool);
template bool relateAreal<Spherical>(const GeometryView &, const GeometryView &, const RelateMask &, bool, bool);

}
