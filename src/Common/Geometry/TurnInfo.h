#pragma once

#include <Common/Geometry/OverlayTypes.h>
#include <Common/Geometry/SegmentIntersection.h>
#include <Common/Geometry/Side.h>
#include <Common/Geometry/Turns.h>

/** Makes the turns of a pair of intersecting segments of two rings: decides, from the intersection of the segments
  * and from the directions in which both rings continue after it, which ring bounds the union and which one
  * bounds the intersection after the turn.
  *
  * The rules are those of `get_turn_info` of Boost.Geometry for areal geometries, including the corrections
  * for the cases where rounding makes the sides of points inconsistent with each other.
  */

namespace DB::Geo
{

/// `TurnDistanceMeasure<CS>::apply(p1, p2, p)`: a value that is positive if `p` is to the left of the line from `p1` to `p2`,
/// negative if it is to the right. Unlike `Side`, it has no tolerance: it is zero only if the point is exactly on the line.
/// It tells apart the points that `Side` considers collinear. Not a distance in any unit.
template <typename CS>
struct TurnDistanceMeasure;

template <>
struct TurnDistanceMeasure<Cartesian>
{
    static Float64 apply(const Point & p1, const Point & p2, const Point & p)
    {
        /// The line as `a * x + b * y + c = 0`.
        const Float64 a = p1.y - p2.y;
        const Float64 b = p2.x - p1.x;
        const Float64 c = -a * p1.x - b * p1.y;
        return a * p.x + b * p.y + c;
    }
};

/// On the sphere there is no such measure: points that `Side` considers to be on one great circle are taken as such.
template <>
struct TurnDistanceMeasure<Spherical>
{
    static Float64 apply(const Point &, const Point &, const Point &) { return 0; }
};

namespace Detail
{

/// A segment of a ring (from the point `i` to the point `j`) and the point `k` where the ring goes after it.
/// `k` is the next point of the ring that differs from `j`: it is looked for only when it is needed.
template <typename CS>
class TurnSubRange
{
public:
    /// `segment_index` is the index of the first point of the segment in the ring of `point_count` points (at least two).
    /// The search for `k` goes around the ring: after the last point it continues from the second point
    /// with `skip_first` (in a closed ring the first point repeats the last one), and from the first point otherwise.
    TurnSubRange(const Point * points_, size_t point_count_, size_t segment_index, bool skip_first_)
        : points(points_)
        , point_count(point_count_)
        , index_j(segment_index + 1)
        , skip_first(skip_first_)
    {
    }

    const Point & i() const { return points[index_j - 1]; }
    const Point & j() const { return points[index_j]; }

    const Point & k() const
    {
        if (!point_k)
            point_k = &findNext();
        return *point_k;
    }

    const Point & at(size_t index) const { return index == 0 ? i() : (index == 1 ? j() : k()); }

private:
    const Point * points;
    size_t point_count;
    size_t index_j;
    bool skip_first;
    mutable const Point * point_k = nullptr;

    const Point & findNext() const
    {
        const Point & current = points[index_j];
        size_t position = index_j + 1 < point_count ? index_j + 1 : 1;

        /// The number of steps is limited, for a ring whose points are all the same.
        size_t check = 0;
        while (PointEquals<CS>::apply(current, points[position]) && check < point_count)
        {
            ++check;
            ++position;
            if (position == point_count)
                position = skip_first ? 1 : 0;
        }
        return points[position];
    }
};

template <typename CS>
class TurnInfo
{
public:
    using Range = TurnSubRange<CS>;
    using Info = SegmentIntersectionResult;

    /// Appends the turns (none, one or two) of the segments of `range_p` and `range_q`, whose intersection is `info`.
    /// `Output` is `Turns` or another container of turns with `size`, `capacity`, `empty`, `reserve` and `emplace_back`
    /// (one that keeps the first turns in itself, for a caller that expects a few).
    template <typename Output>
    static void apply(
        const Range & range_p, const Range & range_q, const Info & info, const SegmentId & seg_id_p, const SegmentId & seg_id_q,
        const TurnPolicy & policy, Output & turns)
    {
        const Sides sides{range_p, range_q};
        const Appender<Output> append{turns, seg_id_p, seg_id_q};

        switch (info.how)
        {
            case SegmentRelation::Disjoint:
                break;

            case SegmentRelation::Angle:
            case SegmentRelation::From:
                /// Usually no turn where one ring just passes the start of a segment of the other ring, or where
                /// both segments start: the turn, if any, is made for the segments that end there.
                if (policy.include_no_turn && info.count > 0)
                    onlyConvert(append(), info);
                break;

            case SegmentRelation::Degenerate:
                /// And usually no turns for segments of zero length.
                if (policy.include_degenerate && info.count > 0)
                    onlyConvert(append(), info);
                break;

            case SegmentRelation::Start:
                if (policy.include_start_turn)
                    start(append(), info, sides);
                else if (policy.include_no_turn && info.count > 0)
                    onlyConvert(append(), info);
                break;

            case SegmentRelation::Crosses:
                crosses(append(), info);
                break;

            case SegmentRelation::Touch:
                touch(range_p, range_q, append(), info, sides);
                break;

            case SegmentRelation::TouchInterior:
            {
                if (info.arrival[1] == 1)
                {
                    /// The second segment ends in the interior of the first one.
                    if (handleAsTouch(info, sides, range_p))
                        touch(range_p, range_q, append(), info, sides);
                    else
                        touchInterior(0, range_p, range_q, append(), info, sides);
                }
                else
                {
                    /// The first segment ends in the interior of the second one: the same with the segments swapped.
                    const Sides swapped_sides{range_q, range_p};
                    if (handleAsTouch(info, swapped_sides, range_q))
                        touch(range_p, range_q, append(), info, sides);
                    else
                        touchInterior(1, range_q, range_p, append(), info, swapped_sides);
                }
                break;
            }

            case SegmentRelation::Collinear:
            {
                if (info.opposite)
                    collinearOpposite(append, info, sides, policy.include_opposite);
                else if (info.arrival[0] == 0 || collinearHandleAsEqual(info, range_p, range_q))
                {
                    /// Both segments end at the second intersection point: the rules are those of equal segments.
                    Turn & tp = append();
                    equal(range_p, range_q, tp, info, sides);
                    tp.method = TurnMethod::Collinear;
                }
                else
                    collinear(append(), info, sides);
                break;
            }

            case SegmentRelation::Equal:
                if (!info.opposite)
                    equal(range_p, range_q, append(), info, sides);
                else if (policy.include_opposite)
                {
                    /// Usually equal segments of opposite directions make no turn.
                    for (size_t i = 0; i < info.count; ++i)
                    {
                        Turn & tp = append();
                        both(tp, Operation::Opposite);
                        assignPoint(tp, TurnMethod::None, info, i);
                    }
                }
                break;
        }
    }

private:
    using Operation = TurnOperationType;

    /// Appends a turn of the two segments, to be filled.
    template <typename Output>
    struct Appender
    {
        Output & turns;
        const SegmentId & seg_id_p;
        const SegmentId & seg_id_q;

        Turn & operator()() const
        {
            /// Most pairs of geometries have a few turns: the first ones are allocated at once.
            if (turns.size() == turns.capacity())
                turns.reserve(turns.empty() ? 8 : turns.size() * 2);

            Turn & tp = turns.emplace_back();
            tp.operations[0].seg_id = seg_id_p;
            tp.operations[1].seg_id = seg_id_q;
            return tp;
        }
    };

    /// The sides of the points of two consecutive pairs of segments: `p1` is the segment from `i` to `j` of `p`,
    /// `p2` is its next segment (from `j` to `k`), and the same for `q`.
    struct Sides
    {
        const Range & p;
        const Range & q;

        [[nodiscard]] int piWrtQ1() const { return Side<CS>::apply(q.i(), q.j(), p.i()); }

        [[nodiscard]] int pjWrtQ1() const { return Side<CS>::apply(q.i(), q.j(), p.j()); }
        [[nodiscard]] int pjWrtQ2() const { return Side<CS>::apply(q.j(), q.k(), p.j()); }
        [[nodiscard]] int qjWrtP1() const { return Side<CS>::apply(p.i(), p.j(), q.j()); }
        [[nodiscard]] int qjWrtP2() const { return Side<CS>::apply(p.j(), p.k(), q.j()); }

        [[nodiscard]] int pkWrtP1() const { return Side<CS>::apply(p.i(), p.j(), p.k()); }
        [[nodiscard]] int pkWrtQ1() const { return Side<CS>::apply(q.i(), q.j(), p.k()); }
        [[nodiscard]] int qkWrtP1() const { return Side<CS>::apply(p.i(), p.j(), q.k()); }
        [[nodiscard]] int qkWrtQ1() const { return Side<CS>::apply(q.i(), q.j(), q.k()); }

        [[nodiscard]] int pkWrtQ2() const { return Side<CS>::apply(q.j(), q.k(), p.k()); }
        [[nodiscard]] int qkWrtP2() const { return Side<CS>::apply(p.j(), p.k(), q.k()); }
    };

    /// The sides are opposite (and none of them is zero).
    static bool opposite(int side1, int side2) { return side1 * side2 == -1; }

    /// The sides are the same (and not zero).
    static bool same(int side1, int side2) { return side1 * side2 == 1; }

    static void both(Turn & ti, Operation operation)
    {
        ti.operations[0].operation = operation;
        ti.operations[1].operation = operation;
    }

    /// If the condition holds, the first ring is followed for the union and the second one for the intersection;
    /// otherwise the other way round.
    static void uiElseIu(bool condition, Turn & ti)
    {
        ti.operations[0].operation = condition ? Operation::Union : Operation::Intersection;
        ti.operations[1].operation = condition ? Operation::Intersection : Operation::Union;
    }

    static void uuElseIi(bool condition, Turn & ti) { both(ti, condition ? Operation::Union : Operation::Intersection); }

    static void assignPoint(Turn & ti, TurnMethod method, const Info & info, size_t index)
    {
        ti.method = method;
        ti.point = info.points[index];
        ti.operations[0].fraction = info.fractions_a[index];
        ti.operations[1].fraction = info.fractions_b[index];
    }

    /// For the turns where segments end or start at the intersection point: the fraction of such a segment
    /// must be exactly one or zero (the calculated one can be slightly off).
    static void assignPointAndCorrect(Turn & ti, TurnMethod method, const Info & info)
    {
        ti.method = method;
        ti.point = info.points[0];
        for (size_t i = 0; i < 2; ++i)
        {
            if (info.arrival[i] == 1)
                ti.operations[i].fraction = SegmentRatio(1, 1);
            else if (info.arrival[i] == -1)
                ti.operations[i].fraction = SegmentRatio(0, 1);
            else
                ti.operations[i].fraction = i == 0 ? info.fractions_a[0] : info.fractions_b[0];
        }
    }

    /// Of the two intersection points of collinear segments of the same direction, the one where they part.
    static size_t nonOppositeToIndex(const Info & info) { return info.fractions_b[0] < info.fractions_b[1] ? 1 : 0; }

    /// A comparable distance between the points. It is calculated from the coordinates as numbers in every coordinate system.
    static Float64 distanceMeasure(const Point & a, const Point & b)
    {
        const Float64 dx = a.x - b.x;
        const Float64 dy = a.y - b.y;
        return dx * dx + dy * dy;
    }

    static Float64 sideMeasure(const Point & p1, const Point & p2, const Point & p)
    {
        /// The comparison is exact on purpose: it is about differences that are less than the tolerance.
        if (p1 == p || p2 == p)
            return 0;
        return TurnDistanceMeasure<CS>::apply(p1, p2, p);
    }

    /// The rings continue collinearly after the turn, as far as `Side` can tell. But there can be a tiny difference
    /// that is measurable: then the turn is not handled as collinear, and the ring that goes to the left bounds the union.
    /// `operation_p` and `operation_q` are the indexes of the operations of `range_p` and `range_q` in the turn;
    /// `point_p` and `point_q` are the indexes of their points that are compared (1 for `j`, 2 for `k`).
    static void bothCollinear(
        size_t operation_p, size_t operation_q, const Range & range_p, const Range & range_q, size_t point_p, size_t point_q, Turn & ti)
    {
        const Float64 distance_p = distanceMeasure(ti.point, range_p.at(point_p));
        const Float64 distance_q = distanceMeasure(ti.point, range_q.at(point_q));

        /// The closer point is measured against the segment of the farther one.
        const bool p_closer = distance_p < distance_q;
        const Float64 measure = p_closer
            ? sideMeasure(range_q.at(point_q - 1), range_q.at(point_q), range_p.at(point_p))
            : sideMeasure(range_p.at(point_p - 1), range_p.at(point_p), range_q.at(point_q));

        const bool positive = measure > 0;
        const bool negative = measure < 0;
        if (positive || negative)
        {
            const bool p_left = p_closer ? positive : negative;
            ti.operations[operation_p].operation = p_left ? Operation::Union : Operation::Intersection;
            ti.operations[operation_q].operation = p_left ? Operation::Intersection : Operation::Union;
            return;
        }

        both(ti, Operation::Continue);
    }

    /// A side that `Side` gives as zero is refined: the point `point_q` of `range_q` relative to the segment
    /// that starts at the point `point_p` of `range_p`.
    static int verifiedSide(int side, const Range & range_p, const Range & range_q, size_t point_p, size_t point_q)
    {
        if (side == 0)
        {
            const Float64 measure = sideMeasure(range_p.at(point_p), range_p.at(point_p + 1), range_q.at(point_q));
            return measure == 0 ? 0 : (measure > 0 ? 1 : -1);
        }
        return side;
    }

    /// One segment starts in the interior of the other.
    static void start(Turn & ti, const Info & info, const Sides & side)
    {
        if (info.how_b == -1)
        {
            /// The second segment leaves the first one.
            const int side_qj_p1 = side.qjWrtP1();
            uiElseIu(side_qj_p1 == -1, ti);
        }
        else if (info.how_a == -1)
        {
            const int side_pj_q1 = side.pjWrtQ1();
            uiElseIu(side_pj_q1 == 1, ti);
        }

        assignPointAndCorrect(ti, TurnMethod::Start, info);
    }

    /// A segment (of the other range) ends in the interior of the segment of `non_touching_range`, but so close
    /// to its end that there is no room for the next intersection point on it: then it is a touch of the two ends.
    /// `side` is for `non_touching_range` as `p`.
    static bool handleAsTouch(const Info & info, const Sides & side, const Range & non_touching_range)
    {
        if (same(side.pjWrtQ1(), side.qjWrtP2()) || same(side.pjWrtQ2(), side.qjWrtP1()))
        {
            /// At a touch the two ends are collinear with both other segments. If they are on the same side instead,
            /// the segments can cross or touch in the middle, even if the intersection point is close to the end.
            return false;
        }

        const Float64 measure = distanceMeasure(info.points[0], non_touching_range.at(1));
        return Math::equals(measure, 0.0);
    }

    /// The segment of `range_q` ends in the interior of the segment of `range_p`.
    /// `operation_p` is the index of the operation of `range_p` in the turn: 0, or 1 if the ranges are swapped.
    static void touchInterior(size_t operation_p, const Range & range_p, const Range & range_q, Turn & ti, const Info & info, const Sides & side)
    {
        assignPointAndCorrect(ti, TurnMethod::TouchInterior, info);

        const size_t operation_q = 1 - operation_p;

        /// Where `q` comes from, and where it goes, relative to `p`.
        const int side_qi_p = info.sides[operation_q][0];
        const int side_qk_p = side.qkWrtP1();

        if (side_qi_p == -side_qk_p)
        {
            /// `q` crosses `p` from left to right or from right to left.
            const size_t index = side_qk_p == -1 ? operation_p : operation_q;
            ti.operations[index].operation = Operation::Union;
            ti.operations[1 - index].operation = Operation::Intersection;
            return;
        }

        const int side_qk_q = side.qkWrtQ1();
        const int side_pj_q2 = side.pjWrtQ2();

        if (side_qi_p == -1 && side_qk_p == -1 && side_qk_q == 1)
        {
            /// `q` turns left on the right side of `p`.
            both(ti, Operation::Intersection);
            ti.touch_only = true;
        }
        else if (side_qi_p == 1 && side_qk_p == 1 && side_qk_q == -1)
        {
            if (side_pj_q2 == -1)
            {
                /// `q` turns right on the left side of `p`.
                both(ti, Operation::Union);
            }
            else
            {
                /// The next segment of `q` is collinear with `p`, so `q` does not turn back (this happens due to rounding).
                /// One of the operations is blocked to avoid taking that path.
                ti.operations[operation_p].operation = Operation::Union;
                ti.operations[operation_q].operation = Operation::Blocked;
            }
            ti.touch_only = true;
        }
        else if (side_qi_p == side_qk_p && side_qi_p == side_qk_q)
        {
            /// `q` turns left on the left side of `p`, or right on its right side.
            /// For the union the left turn is taken.
            size_t index = side_qk_q == 1 ? operation_q : operation_p;
            if (side_pj_q2 == 0)
            {
                /// Though the sides differ, the end of `p` is collinear with the next segment of `q`: the paths are swapped.
                index = 1 - index;
            }

            if (opposite(side_pj_q2, side_qi_p))
            {
                const int side_qj_p1 = side.qjWrtP1();
                const int side_qj_p2 = side.qjWrtP2();

                if (same(side_qj_p1, side_qj_p2))
                {
                    const int side_pj_q1 = side.pjWrtQ1();
                    if (opposite(side_pj_q1, side_pj_q2))
                        index = 1 - index;
                }
            }

            ti.operations[index].operation = Operation::Union;
            ti.operations[1 - index].operation = Operation::Intersection;
            ti.touch_only = true;
        }
        else if (side_qk_p == 0)
        {
            /// `q` continues collinearly with `p`.
            if (side_qk_q == side_qi_p)
                bothCollinear(operation_p, operation_q, range_p, range_q, 1, 2, ti);
            else
            {
                /// In the opposite direction, which is never travelled.
                ti.operations[operation_p].operation = side_qk_q == 1 ? Operation::Intersection : Operation::Union;
                ti.operations[operation_q].operation = Operation::Blocked;
            }
        }
        else
        {
            /// Should not happen.
            ti.method = TurnMethod::Error;
        }
    }

    /// The rings touch where `q` continues along where `p` comes from, and `p` continues along where `q` comes from.
    /// Usually it blocks both; but if rounding leaves a gap between the ends, one of the rings can continue.
    static bool handleImperfectTouch(const Range & range_p, const Range & range_q, int side_pk_q2, Turn & ti)
    {
        auto has_distance = [](const Range & r1, const Range & r2)
        {
            const Float64 d1 = sideMeasure(r1.i(), r1.j(), r2.j());
            const Float64 d2 = sideMeasure(r2.j(), r2.k(), r1.i());
            return d1 > 0 && d2 > 0;
        };

        if (side_pk_q2 == -1 && has_distance(range_p, range_q))
        {
            /// The end of `q` is to the left of `p`, and the start of `p` is to the left of the next segment of `q`.
            ti.operations[0].operation = Operation::Blocked;
            ti.operations[1].operation = Operation::Union;
            ti.touch_only = true;
            return true;
        }

        if (side_pk_q2 == 1 && has_distance(range_q, range_p))
        {
            ti.operations[0].operation = Operation::Union;
            ti.operations[1].operation = Operation::Blocked;
            ti.touch_only = true;
            return true;
        }

        return false;
    }

    static bool between(int side1, int side2, int turn) { return side1 == side2 && !opposite(side1, turn); }

    /// Both segments end at the intersection point.
    static void touch(const Range & range_p, const Range & range_q, Turn & ti, const Info & info, const Sides & side)
    {
        assignPointAndCorrect(ti, TurnMethod::Touch, info);

        const int side_pk_q1 = side.pkWrtQ1();
        const int side_qi_p1 = verifiedSide(info.sides[1][0], range_p, range_q, 0, 0);
        const int side_qk_p1 = verifiedSide(side.qkWrtP1(), range_p, range_q, 0, 2);

        if (!opposite(side_qi_p1, side_qk_p1))
        {
            /// `q` comes from and goes to the same side of `p`, or along it.
            const int side_pk_q2 = side.pkWrtQ2();
            const int side_pk_p = side.pkWrtP1();
            const int side_qk_q = side.qkWrtQ1();

            const bool q_turns_left = side_qk_q == 1;
            const bool block_q = side_qk_p1 == 0 && !same(side_qi_p1, side_qk_q);

            /// `p` goes to the same side as where `q` is, or `q` is all collinear and `p` does not turn right.
            if (side_pk_p == side_qi_p1 || side_pk_p == side_qk_p1 || (side_qi_p1 == 0 && side_qk_p1 == 0 && side_pk_p != -1))
            {
                if (side_qk_p1 == 0 && side_pk_q1 == 0 && opposite(side.piWrtQ1(), side.qkWrtP2())
                    && handleImperfectTouch(range_p, range_q, side_pk_q2, ti))
                {
                    /// If `q` continues collinearly, opposite to `p`, it is blocked,
                    /// but not if there is a tiny space in between.
                    return;
                }

                /// The rings join and continue together.
                if (side_pk_q2 == 0 && !block_q)
                {
                    bothCollinear(0, 1, range_p, range_q, 2, 2, ti);
                    return;
                }

                /// Collinear and opposite: `p` is blocked.
                if (side_pk_q1 == 0)
                {
                    ti.operations[0].operation = Operation::Blocked;
                    ti.operations[1].operation = block_q ? Operation::Blocked : (q_turns_left ? Operation::Intersection : Operation::Union);
                    return;
                }

                /// `p` continues between the two segments of `q`.
                if (between(side_pk_q1, side_pk_q2, side_qk_q))
                {
                    uiElseIu(q_turns_left, ti);
                    if (block_q)
                        ti.operations[1].operation = Operation::Blocked;
                    return;
                }

                /// `p` continues between the next segment of `q` and itself.
                if (side_pk_q2 == -side_qk_q)
                {
                    uiElseIu(!q_turns_left, ti);
                    ti.touch_only = true;
                    return;
                }

                if (side_pk_q1 == -side_qk_q)
                {
                    uuElseIi(!q_turns_left, ti);
                    if (block_q)
                        ti.operations[1].operation = Operation::Blocked;
                    else
                        ti.touch_only = true;
                    return;
                }
            }
            else
            {
                /// `p` goes to the other side.
                ti.operations[0].operation = q_turns_left ? Operation::Intersection : Operation::Union;
                ti.operations[1].operation = block_q
                    ? Operation::Blocked
                    : ((side_qi_p1 == 1 || side_qk_p1 == 1) ? Operation::Union : Operation::Intersection);
                if (!block_q)
                    ti.touch_only = true;
                return;
            }
        }
        else
        {
            /// `q` goes from one side of `p` to the other.
            const int side_pk_p = verifiedSide(side.pkWrtP1(), range_p, range_p, 0, 2);
            const bool right_to_left = side_qk_p1 == 1;

            /// `p` turns to where `q` comes from.
            if (side_pk_p == side_qi_p1)
            {
                /// Collinear and opposite: `p` is blocked.
                if (side_pk_q1 == 0)
                {
                    ti.operations[0].operation = Operation::Blocked;
                    ti.operations[1].operation = right_to_left ? Operation::Union : Operation::Intersection;
                    return;
                }

                if (side_pk_q1 == side_qk_p1)
                {
                    uuElseIi(right_to_left, ti);
                    ti.touch_only = true;
                    return;
                }
            }

            /// `p` turns to where `q` goes.
            if (side_pk_p == side_qk_p1)
            {
                const int side_pk_q2 = side.pkWrtQ2();

                /// The rings join and continue together.
                if (side_pk_q2 == 0)
                {
                    both(ti, Operation::Continue);
                    return;
                }
                if (side_pk_q2 == side_qk_p1)
                {
                    uiElseIu(right_to_left, ti);
                    ti.touch_only = true;
                    return;
                }
            }

            uiElseIu(!right_to_left, ti);
        }
    }

    /// The segments coincide (or overlap up to their common end) and have the same direction.
    static void equal(const Range & range_p, const Range & range_q, Turn & ti, const Info & info, const Sides & side)
    {
        /// The turn is at the point where the segments end.
        assignPoint(ti, TurnMethod::Equal, info, nonOppositeToIndex(info));

        const int side_pk_q2 = side.pkWrtQ2();
        const int side_pk_p = side.pkWrtP1();
        const int side_qk_p = side.qkWrtP1();

        if (side_pk_p == side_qk_p)
        {
            /// They turn to the same side, or both continue collinearly: the sides relative to the next segments decide.
            const int side_qk_p2 = side.qkWrtP2();
            if (opposite(side_qk_p2, side_pk_q2))
            {
                uiElseIu(side_pk_q2 == 1, ti);
                return;
            }
        }

        /// They continue collinearly with each other (and not in opposite directions).
        if (side_pk_q2 == 0 && side_pk_p == side_qk_p)
        {
            bothCollinear(0, 1, range_p, range_q, 2, 2, ti);
            return;
        }

        if (!opposite(side_pk_p, side_qk_p))
        {
            /// They turn to the same side: `p` is for the union if it goes to the left of `q` (or collinearly).
            uiElseIu(side_pk_q2 != -1, ti);
        }
        else
        {
            /// They turn to opposite sides: `p` is for the union if it turns left (or goes straight).
            uiElseIu(side_pk_p != -1, ti);
        }
    }

    /// Collinear segments of the same direction where one ends inside the other, but so close to its end
    /// that the two ends are the same point: it is handled as equal segments.
    static bool collinearHandleAsEqual(const Info & info, const Range & range_p, const Range & range_q)
    {
        const int arrival_p = info.arrival[0];
        const int arrival_q = info.arrival[1];
        if (arrival_p * arrival_q != -1 || info.count != 2)
            return false;

        const Float64 measure = arrival_p == 1 ? distanceMeasure(info.points[1], range_q.j()) : distanceMeasure(info.points[1], range_p.j());
        return Math::equals(measure, 0.0);
    }

    /// Collinear segments of the same direction, one ends inside the other: the turn is at this end,
    /// and it depends on where the ring of the ending segment turns.
    static void collinear(Turn & ti, const Info & info, const Sides & side)
    {
        assignPoint(ti, TurnMethod::Collinear, info, nonOppositeToIndex(info));

        const int arrival_p = info.arrival[0];
        const int side_p_or_q = arrival_p == 1 ? side.pkWrtP1() : side.qkWrtQ1();
        const int product = arrival_p * side_p_or_q;

        if (product == 0)
            both(ti, Operation::Continue);
        else
            uiElseIu(product == 1, ti);
    }

    /// For collinear segments of opposite directions: the turn at the end of a segment that ends inside the other one.
    /// `index` is the index of the operation of the ending segment; `side_rk_r` is where its ring turns after it:
    /// to the left (1), to the right (-1), or it goes straight (0): then both operations are `Opposite`
    /// (such a turn is made only if the policy asks for it).
    static void collinearOppositeTurn(size_t index, int side_rk_r, Turn & tp, const Info & info)
    {
        if (side_rk_r == 0)
            both(tp, Operation::Opposite);
        else
        {
            /// Turning left on the opposite collinear segment: intersection. Turning right: union.
            tp.operations[index].operation = side_rk_r == 1 ? Operation::Intersection : Operation::Union;
            /// The other direction is always blocked.
            tp.operations[1 - index].operation = Operation::Blocked;
        }

        /// The end of the first segment is the second intersection point, and the end of the second one is the first.
        const size_t point_index = 1 - index;
        assignPoint(tp, TurnMethod::Collinear, info, point_index);

        /// On the sphere the intersection can find one point where the positions of the ends say there are two
        /// (it happens with very short arcs, and with an arc between opposite points of the sphere). Boost.Geometry
        /// then reads the second point, which was never written (an assertion in its debug build), with its fractions,
        /// which are zeros. Here the fractions are the same zeros, and the point is the one that exists.
        if (unlikely(point_index >= info.count) && info.count > 0)
            tp.point = info.points[0];
    }

    /// Collinear segments of opposite directions: a turn at the end of each segment that ends inside the other one.
    /// If its ring goes straight on after it, both operations would be blocked: such a turn is useless and is not made,
    /// unless `include_opposite` is set.
    template <typename Output>
    static void collinearOpposite(const Appender<Output> & append, const Info & info, const Sides & side, bool include_opposite)
    {
        const int arrival_p = info.arrival[0];
        const int arrival_q = info.arrival[1];

        if (arrival_p == 1)
        {
            const int side_pk_p = side.pkWrtP1();
            if (side_pk_p != 0 || include_opposite)
                collinearOppositeTurn(0, side_pk_p, append(), info);
        }

        if (arrival_q == 1)
        {
            const int side_qk_q = side.qkWrtQ1();
            if (side_qk_q != 0 || include_opposite)
                collinearOppositeTurn(1, side_qk_q, append(), info);
        }

        /// One segment ends at an end of the other one and starts outside of it: no segment ends inside the other.
        if (include_opposite && ((arrival_q == -1 && arrival_p == 0) || (arrival_p == -1 && arrival_q == 0)))
        {
            for (size_t i = 0; i < info.count; ++i)
            {
                Turn & tp = append();
                both(tp, Operation::Opposite);
                assignPoint(tp, TurnMethod::Collinear, info, i);
            }
        }
    }

    /// A turn that only tells that the segments have a common point.
    static void onlyConvert(Turn & ti, const Info & info)
    {
        assignPoint(ti, TurnMethod::None, info, 0);
        both(ti, Operation::Continue);
    }

    static void crosses(Turn & ti, const Info & info)
    {
        assignPoint(ti, TurnMethod::Crosses, info, 0);

        /// If `q` crosses `p` from left to right, `p` is followed for the union, and `q` for the intersection.
        const int side_qi_p1 = info.sides[1][0];
        const size_t index = side_qi_p1 == 1 ? 0 : 1;
        ti.operations[index].operation = Operation::Union;
        ti.operations[1 - index].operation = Operation::Intersection;
    }
};

}

}
