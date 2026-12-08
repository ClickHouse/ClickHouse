#pragma once

#include <Common/Geometry/OverlayTypes.h>
#include <Common/Geometry/SegmentIntersection.h>
#include <Common/Geometry/Side.h>
#include <Common/Geometry/SphericalTraverseStrategies.h> // IWYU pragma: keep
#include <Common/Geometry/TraverseStrategies.h>
#include <Common/Geometry/TurnInfo.h>

/** The turns of two linear geometries (lines), for the predicates: the points where the lines meet, each with
  * two operations, one per line, that tell where the line goes relative to the other one after the point.
  *
  * The rules are those of Boost.Geometry (`get_turn_info_linear_linear`), which differ from the rules for rings:
  * - a line has ends: the first and the last point of a line make turns of their own;
  * - a line can go back along itself (a spike), which makes two turns at one point;
  * - the operations are named after the overlay of areas but mean other things: `Intersection` - the line goes on
  *   along the other line, `Union` - it goes away from it, `Blocked` - it ends, `Continue` - both go on together.
  */

namespace DB::Geo::Detail
{

/// Where a turn is on a line.
enum class TurnPosition : UInt8
{
    Middle,
    /// At the first point of the line.
    Front,
    /// At the last point of the line.
    Back,
};

struct LinearTurnOperation
{
    TurnOperationType operation = TurnOperationType::None;
    TurnPosition position = TurnPosition::Middle;
    /// The line goes along the other line before or after the turn.
    bool is_collinear = false;
    SegmentId seg_id;
    SegmentRatio fraction;
};

struct LinearTurn
{
    Point point;
    TurnMethod method = TurnMethod::None;
    LinearTurnOperation operations[2];
};

/// A segment of a line or of a ring (from the point `i` to the point `j`), the next distinct point `k`,
/// and whether the segment is the first or the last one of a line: then it has no previous or no next segment.
/// A segment of a ring is neither.
template <typename CS>
class LinearSubRange
{
public:
    /// `skip_first`: see `TurnSubRange`.
    LinearSubRange(const Point * points, size_t point_count, size_t segment_index, bool skip_first, bool is_first_, bool is_last_)
        : range(points, point_count, segment_index, skip_first)
        , is_first(is_first_)
        , is_last(is_last_)
    {
    }

    [[nodiscard]] const Point & i() const { return range.i(); }
    [[nodiscard]] const Point & j() const { return range.j(); }
    /// Only for a segment that is not the last one.
    [[nodiscard]] const Point & k() const { return range.k(); }

    [[nodiscard]] bool isFirstSegment() const { return is_first; }
    [[nodiscard]] bool isLastSegment() const { return is_last; }

private:
    TurnSubRange<CS> range;
    bool is_first;
    bool is_last;
};

/// What `LinearEndpoints` tells about one intersection point of two segments.
struct LinearIntersectionPoint
{
    TurnOperationType p_operation = TurnOperationType::None;
    TurnOperationType q_operation = TurnOperationType::None;
    /// The point is the start or the end of the first segment, of the second segment.
    bool is_pi = false;
    bool is_pj = false;
    bool is_qi = false;
    bool is_qj = false;
};

/// The intersection points of two segments as seen from their ends.
template <typename CS>
struct LinearEndpoints
{
    LinearIntersectionPoint points[2];

    LinearEndpoints(const Point & pi, const Point & qi, const SegmentIntersectionResult & info, bool is_p_last, bool is_q_last)
    {
        using Operation = TurnOperationType;

        const int arrival_a = info.arrival[0];
        const int arrival_b = info.arrival[1];
        const bool same_dirs = info.dir_a == 0 && info.dir_b == 0;

        if (same_dirs)
        {
            if (info.count == 2)
            {
                if (!info.opposite)
                {
                    points[0].p_operation = Operation::Intersection;
                    points[0].q_operation = Operation::Intersection;
                    points[1].p_operation = unionOrBlockedSameDirs(arrival_a, is_p_last);
                    points[1].q_operation = unionOrBlockedSameDirs(arrival_b, is_q_last);

                    points[0].is_pi = PointEquals<CS>::apply(pi, info.points[0]);
                    points[0].is_qi = PointEquals<CS>::apply(qi, info.points[0]);
                    points[1].is_pj = arrival_a != -1;
                    points[1].is_qj = arrival_b != -1;
                }
                else
                {
                    points[0].p_operation = Operation::Intersection;
                    points[0].q_operation = unionOrBlockedSameDirs(arrival_b, is_q_last);
                    points[1].p_operation = unionOrBlockedSameDirs(arrival_a, is_p_last);
                    points[1].q_operation = Operation::Intersection;

                    points[0].is_pi = arrival_b != 1;
                    points[0].is_qj = arrival_b != -1;
                    points[1].is_pj = arrival_a != -1;
                    points[1].is_qi = arrival_a != 1;
                }
            }
            else
            {
                points[0].p_operation = unionOrBlockedSameDirs(arrival_a, is_p_last);
                points[0].q_operation = unionOrBlockedSameDirs(arrival_b, is_q_last);

                points[0].is_pi = arrival_a == -1;
                points[0].is_qi = arrival_b == -1;
                points[0].is_pj = arrival_a == 0;
                points[0].is_qj = arrival_b == 0;
            }
        }
        else
        {
            points[0].p_operation = unionOrBlockedDifferentDirs(arrival_a, is_p_last);
            points[0].q_operation = unionOrBlockedDifferentDirs(arrival_b, is_q_last);

            points[0].is_pi = arrival_a == -1;
            points[0].is_qi = arrival_b == -1;
            points[0].is_pj = arrival_a == 1;
            points[0].is_qj = arrival_b == 1;
        }
    }

private:
    /// For collinear segments.
    static TurnOperationType unionOrBlockedSameDirs(int arrival, bool is_last)
    {
        if (arrival == 1)
            return TurnOperationType::Blocked;
        if (arrival == -1)
            return TurnOperationType::Union;
        return is_last ? TurnOperationType::Blocked : TurnOperationType::Union;
    }

    static TurnOperationType unionOrBlockedDifferentDirs(int arrival, bool is_last)
    {
        if (arrival == 1)
            return is_last ? TurnOperationType::Blocked : TurnOperationType::Union;
        return TurnOperationType::Union;
    }
};

/// Which turns are made in addition to the usual ones (see `TurnPolicy`).
struct LinearTurnPolicy
{
    bool include_degenerate = false;
    bool include_opposite = false;
};

/// Makes the turns of a pair of intersecting segments of two lines.
/// `Output` gets them by `push_back(const LinearTurn &)`.
template <typename CS, typename Output>
class LinearTurnInfo
{
public:
    using Range = LinearSubRange<CS>;
    using Info = SegmentIntersectionResult;

    LinearTurnInfo(
        const Range & range_p_, const Range & range_q_, const Info & info_,
        const SegmentId & seg_id_p, const SegmentId & seg_id_q, const LinearTurnPolicy & policy_, Output & out_)
        : range_p(range_p_)
        , range_q(range_q_)
        , info(info_)
        , policy(policy_)
        , out(out_)
    {
        model.operations[0].seg_id = seg_id_p;
        model.operations[1].seg_id = seg_id_q;
    }

    void apply()
    {
        LinearTurn tp = model;

        switch (info.how)
        {
            case SegmentRelation::Disjoint:
                break;

            case SegmentRelation::Angle:
            case SegmentRelation::From:
            case SegmentRelation::Start:
                /// A turn only if the point is an end of one of the lines.
                endpoints(true, true);
                break;

            case SegmentRelation::TouchInterior:
            {
                if (endpoints(false, true))
                    break;

                if (info.arrival[1] == 1)
                    touchInterior(0, range_p, range_q, tp);
                else
                    touchInterior(1, range_q, range_p, tp);

                if (tp.operations[0].operation == Operation::Blocked)
                    tp.operations[1].is_collinear = true;
                if (tp.operations[1].operation == Operation::Blocked)
                    tp.operations[0].is_collinear = true;

                replaceMethodAndOperationsOfTouch(tp);
                out.push_back(tp);
                break;
            }

            case SegmentRelation::Crosses:
            {
                assignPoint(tp, TurnMethod::Crosses, 0);
                const size_t index = info.sides[1][0] == 1 ? 0 : 1;
                tp.operations[index].operation = Operation::Union;
                tp.operations[1 - index].operation = Operation::Intersection;

                /// Both lines go away from each other.
                for (auto & operation : tp.operations)
                    if (operation.operation == Operation::Intersection)
                        operation.operation = Operation::Union;

                out.push_back(tp);
                break;
            }

            case SegmentRelation::Touch:
            {
                if (endpoints(false, true))
                    break;

                touch(tp);
                touchWithSpikes(tp);
                replaceMethodAndOperationsOfTouch(tp);

                if (!appendOppositeSpikes(true, tp))
                    out.push_back(tp);
                break;
            }

            case SegmentRelation::Equal:
            {
                if (endpoints(true, true))
                    break;

                tp.operations[0].is_collinear = true;
                tp.operations[1].is_collinear = true;

                if (!info.opposite)
                {
                    equal(tp);

                    const Operation spike_operation = !both(tp, Operation::Continue) ? Operation::Union : Operation::Continue;
                    transformEqualOrCollinear(tp, TurnMethod::Touch);

                    if (!appendCollinearSpikes(tp, TurnMethod::Touch, spike_operation))
                        out.push_back(tp);
                }
                else
                    equalOpposite(tp);
                break;
            }

            case SegmentRelation::Collinear:
            {
                if (endpoints(true, true))
                    break;

                tp.operations[0].is_collinear = true;
                tp.operations[1].is_collinear = true;

                if (!info.opposite)
                {
                    TurnMethod method_replace = TurnMethod::TouchInterior;
                    Operation spike_operation = Operation::Continue;

                    if (info.arrival[0] == 0)
                    {
                        /// The segments end together: the rules are those of equal segments.
                        equal(tp);
                        method_replace = TurnMethod::Touch;
                        if (!both(tp, Operation::Continue))
                            spike_operation = Operation::Union;
                    }
                    else
                        collinear(tp);

                    transformEqualOrCollinear(tp, method_replace);

                    if (!appendCollinearSpikes(tp, method_replace, spike_operation))
                        out.push_back(tp);
                }
                else
                {
                    appendOppositeSpikes(false, tp);
                    collinearOpposite(tp);
                }
                break;
            }

            case SegmentRelation::Degenerate:
            {
                if (!policy.include_degenerate)
                    break;

                assignPoint(tp, TurnMethod::None, 0);
                setBoth(tp, Operation::Continue);

                /// At most one of these holds.
                if (range_p.isFirstSegment() && PointEquals<CS>::apply(range_p.i(), tp.point))
                    tp.operations[0].position = TurnPosition::Front;
                else if (range_p.isLastSegment() && PointEquals<CS>::apply(range_p.j(), tp.point))
                    tp.operations[0].position = TurnPosition::Back;
                else if (range_q.isFirstSegment() && PointEquals<CS>::apply(range_q.i(), tp.point))
                    tp.operations[1].position = TurnPosition::Front;
                else if (range_q.isLastSegment() && PointEquals<CS>::apply(range_q.j(), tp.point))
                    tp.operations[1].position = TurnPosition::Back;

                out.push_back(tp);
                break;
            }
        }
    }

    /// The line of `range_p` turns back at the intersection point, along its own segment.
    [[nodiscard]] bool isSpikeP() const { return isSpike(0, range_p, range_q); }
    [[nodiscard]] bool isSpikeQ() const { return isSpike(1, range_q, range_p); }

private:
    using Operation = TurnOperationType;

    const Range & range_p;
    const Range & range_q;
    const Info & info;
    const LinearTurnPolicy & policy;
    Output & out;
    /// A turn with the segment identifiers only.
    LinearTurn model;

    static int side(const Point & p1, const Point & p2, const Point & p) { return Side<CS>::apply(p1, p2, p); }

    /// The sides of the points of two consecutive pairs of segments: `p1` is the segment from `i` to `j` of `p`,
    /// `p2` is its next segment (from `j` to `k`), and the same for `q`.
    struct Sides
    {
        const Range & p;
        const Range & q;

        [[nodiscard]] int piWrtQ1() const { return side(q.i(), q.j(), p.i()); }
        [[nodiscard]] int pjWrtQ1() const { return side(q.i(), q.j(), p.j()); }
        [[nodiscard]] int pjWrtQ2() const { return side(q.j(), q.k(), p.j()); }
        [[nodiscard]] int qjWrtP1() const { return side(p.i(), p.j(), q.j()); }
        [[nodiscard]] int qjWrtP2() const { return side(p.j(), p.k(), q.j()); }
        [[nodiscard]] int pkWrtP1() const { return side(p.i(), p.j(), p.k()); }
        [[nodiscard]] int pkWrtQ1() const { return side(q.i(), q.j(), p.k()); }
        [[nodiscard]] int pkWrtQ2() const { return side(q.j(), q.k(), p.k()); }
        [[nodiscard]] int qkWrtP1() const { return side(p.i(), p.j(), q.k()); }
        [[nodiscard]] int qkWrtP2() const { return side(p.j(), p.k(), q.k()); }
        [[nodiscard]] int qkWrtQ1() const { return side(q.i(), q.j(), q.k()); }
    };

    [[nodiscard]] Sides sides() const { return Sides{range_p, range_q}; }

    static bool opposite(int side1, int side2) { return side1 * side2 == -1; }
    static bool same(int side1, int side2) { return side1 * side2 == 1; }

    static bool both(const LinearTurn & tp, Operation operation)
    {
        return tp.operations[0].operation == operation && tp.operations[1].operation == operation;
    }

    static void setBoth(LinearTurn & tp, Operation operation)
    {
        tp.operations[0].operation = operation;
        tp.operations[1].operation = operation;
    }

    static void uiElseIu(bool condition, LinearTurn & tp)
    {
        tp.operations[0].operation = condition ? Operation::Union : Operation::Intersection;
        tp.operations[1].operation = condition ? Operation::Intersection : Operation::Union;
    }

    static void uuElseIi(bool condition, LinearTurn & tp) { setBoth(tp, condition ? Operation::Union : Operation::Intersection); }

    void assignPoint(LinearTurn & tp, TurnMethod method, size_t index) const
    {
        tp.method = method;
        tp.point = info.points[index];
        tp.operations[0].fraction = info.fractions_a[index];
        tp.operations[1].fraction = info.fractions_b[index];
    }

    /// A segment that ends or starts at the intersection point gets the exact fraction.
    void assignPointAndCorrect(LinearTurn & tp, TurnMethod method) const
    {
        tp.method = method;
        tp.point = info.points[0];
        for (size_t i = 0; i < 2; ++i)
        {
            if (info.arrival[i] == 1)
                tp.operations[i].fraction = SegmentRatio(1, 1);
            else if (info.arrival[i] == -1)
                tp.operations[i].fraction = SegmentRatio(0, 1);
            else
                tp.operations[i].fraction = i == 0 ? info.fractions_a[0] : info.fractions_b[0];
        }
    }

    /// Of the two intersection points of collinear segments of the same direction, the one where they part.
    [[nodiscard]] size_t nonOppositeToIndex() const { return info.fractions_b[0] < info.fractions_b[1] ? 1 : 0; }

    /// The intersection point is the end of the segment of the line `op_id`.
    [[nodiscard]] bool isIntersectionAtJ(size_t op_id) const
    {
        const int arrival = info.arrival[op_id];
        const bool same_dirs = info.dir_a == 0 && info.dir_b == 0;
        if (same_dirs)
            return info.count == 2 ? arrival != -1 : arrival == 0;
        return arrival == 1;
    }

    /// `range` is the line that is asked about, `other` is the other line; `op_id` is the index of `range`.
    [[nodiscard]] bool isSpike(size_t op_id, const Range & range, const Range & other) const
    {
        if (range.isLastSegment())
            return false;

        if (side(range.i(), range.j(), range.k()) != 0)
            return false;

        /// The next segment is on the line of this one: it goes on, or turns back.
        if (!isIntersectionAtJ(op_id))
            return false;

        const bool other_has_k = !other.isLastSegment();
        const int other_k_1 = other_has_k ? side(range.i(), range.j(), other.k()) : 0;
        const int other_k_2 = other_has_k ? side(range.j(), range.k(), other.k()) : 0;

        if (other_k_1 == -other_k_2)
        {
            /// The other line is on the line of both segments too: the direction of the next segment tells.
            if (other_k_1 == 0)
                return DirectionCode<CS>::apply(range.i(), range.j(), range.k()) == -1;

            /// The other line is on the opposite sides of the two segments: they have opposite directions.
            return true;
        }

        return false;
    }

    /// ---- The ends of the lines ----

    /// Makes the turns that are at the first or the last point of one of the lines.
    /// Returns true if the usual turn of the pair of segments must not be made.
    bool endpoints(bool enable_first, bool enable_last)
    {
        if (info.count == 0)
            return false;

        if (!range_p.isFirstSegment() && !range_q.isFirstSegment() && !range_p.isLastSegment() && !range_q.isLastSegment())
            return false;

        const LinearEndpoints<CS> intersections(range_p.i(), range_q.i(), info, range_p.isLastSegment(), range_q.isLastSegment());

        const bool append0_last = analyseEndpoint(intersections.points[0], 0, enable_first, enable_last);

        /// The second point of collinear segments of opposite directions is still to be looked at.
        const bool result_ignore_ip0 = append0_last && (info.count == 1 || !info.opposite);

        if (intersections.points[1].p_operation == Operation::None)
            return result_ignore_ip0;

        const bool append1_last = analyseEndpoint(intersections.points[1], 1, enable_first, enable_last);
        const bool result_ignore_ip1 = append1_last && !info.opposite;

        return result_ignore_ip0 || result_ignore_ip1;
    }

    bool analyseEndpoint(const LinearIntersectionPoint & ip, size_t ip_index, bool enable_first, bool enable_last)
    {
        const bool is_p_first_ip = range_p.isFirstSegment() && ip.is_pi;
        const bool is_p_last_ip = range_p.isLastSegment() && ip.is_pj;
        const bool is_q_first_ip = range_q.isFirstSegment() && ip.is_qi;
        const bool is_q_last_ip = range_q.isLastSegment() && ip.is_qj;
        const bool append_first = enable_first && (is_p_first_ip || is_q_first_ip);
        const bool append_last = enable_last && (is_p_last_ip || is_q_last_ip);

        Operation p_operation = ip.p_operation;
        Operation q_operation = ip.q_operation;

        if (append_first || append_last)
        {
            const bool handled = handleEndpointInside(
                0, range_p, range_q, is_p_first_ip, is_p_last_ip, is_q_first_ip, is_q_last_ip, ip.is_qi, ip.is_qj, p_operation, q_operation);

            if (!handled)
                handleEndpointInside(
                    1, range_q, range_p, is_q_first_ip, is_q_last_ip, is_p_first_ip, is_p_last_ip, ip.is_pi, ip.is_pj, q_operation, p_operation);

            if (p_operation != Operation::None)
            {
                const TurnMethod method = (ip.is_pi || ip.is_pj) && (ip.is_qi || ip.is_qj) ? TurnMethod::Touch : TurnMethod::TouchInterior;
                const TurnPosition p_position = endpointPosition(is_p_first_ip, is_p_last_ip);
                const TurnPosition q_position = endpointPosition(is_q_first_ip, is_q_last_ip);

                if (ip.is_pj && info.count == 2 && isSpikeP())
                {
                    /// The line turns back at its end point: it ends there, and it goes on along the other line.
                    assignEndpoint(ip_index, method, Operation::Blocked, q_operation, p_position, q_position, is_p_first_ip, is_q_first_ip, true, false);
                    assignEndpoint(ip_index, method, Operation::Intersection, q_operation, p_position, q_position, is_p_first_ip, is_q_first_ip, true, false);
                }
                else if (ip.is_qj && info.count == 2 && isSpikeQ())
                {
                    assignEndpoint(ip_index, method, p_operation, Operation::Blocked, p_position, q_position, is_p_first_ip, is_q_first_ip, false, true);
                    assignEndpoint(ip_index, method, p_operation, Operation::Intersection, p_position, q_position, is_p_first_ip, is_q_first_ip, false, true);
                }
                else
                    assignEndpoint(ip_index, method, p_operation, q_operation, p_position, q_position, is_p_first_ip, is_q_first_ip, false, false);
            }
        }

        return append_last;
    }

    static TurnPosition endpointPosition(bool is_first, bool is_last)
    {
        return is_first ? TurnPosition::Front : (is_last ? TurnPosition::Back : TurnPosition::Middle);
    }

    /// An end of the line `range1` is on the segment of `range2`, not at an end of the line of `range2`.
    /// `index1` is the index of `range1` (0 if it is `range_p`). Returns true if the operations are decided.
    bool handleEndpointInside(
        size_t index1, const Range & range1, const Range & range2,
        bool first1, bool last1, bool first2, bool last2, bool ip_i2, bool ip_j2,
        Operation & operation1, Operation & operation2) const
    {
        if (first2 || last2)
            return false;

        if (!first1 && !last1)
            return false;

        if (ip_i2)
        {
            /// At the start of the segment of the other line: the turn is made with the segment that ends there.
            operation1 = Operation::None;
            operation2 = Operation::None;
            return true;
        }

        if (!ip_j2)
            return false;

        /// At the end of the segment of the other line: where the other line goes from there matters.
        /// The point of this line that is not at the intersection: the end of its first segment, the start of its last one.
        const Point & point1 = first1 ? range1.j() : range1.i();
        const int side_px_q2 = side(range2.j(), range2.k(), point1);
        const int side_px_q1 = side(range2.i(), range2.j(), point1);
        const int side_qk_q1 = side(range2.i(), range2.j(), range2.k());

        /// The line goes along the next segment of the other line, and not back along the current one.
        const bool continues_collinearly = side_px_q2 == 0 && side_px_q1 == side_qk_q1;
        if (continues_collinearly)
        {
            const bool other_is_spike = index1 == 0 ? isSpikeQ() : isSpikeP();
            if (first1)
            {
                if (operation1 != Operation::Union || operation2 != Operation::Union || !other_is_spike)
                {
                    operation1 = Operation::Intersection;
                    operation2 = info.opposite ? Operation::Union : Operation::Intersection;
                }
            }
            else
            {
                if (operation1 != Operation::Blocked || operation2 != Operation::Union || !other_is_spike)
                {
                    const bool second_going_out = info.count > 1;
                    operation1 = Operation::Blocked;
                    operation2 = second_going_out ? Operation::Union : Operation::Intersection;
                }
            }
        }

        return true;
    }

    void assignEndpoint(
        size_t ip_index, TurnMethod method, Operation operation0, Operation operation1, TurnPosition position0, TurnPosition position1,
        bool is_p_first_ip, bool is_q_first_ip, bool is_p_spike, bool is_q_spike)
    {
        LinearTurn tp = model;
        assignPoint(tp, method, ip_index);

        tp.operations[0].operation = operation0;
        tp.operations[1].operation = operation1;
        tp.operations[0].position = position0;
        tp.operations[1].position = position1;

        if (info.count > 1)
        {
            /// The first point of a line has no segment before it to be collinear with.
            if (!is_p_first_ip)
                tp.operations[0].is_collinear = operation0 != Operation::Intersection || is_p_spike;
            if (!is_q_first_ip)
                tp.operations[1].is_collinear = operation1 != Operation::Intersection || is_q_spike;
        }
        else
        {
            if (operation0 == Operation::Blocked && operation1 == Operation::Intersection)
                tp.operations[0].is_collinear = true;
            else if (operation0 == Operation::Intersection && operation1 == Operation::Blocked)
                tp.operations[1].is_collinear = true;
        }

        out.push_back(tp);
    }

    /// ---- The rules of the turns of areas, as they are without the corrections for areas ----

    /// The segment of `q` ends in the interior of the segment of `p` (they can be `range_q` and `range_p` in any order:
    /// `operation_p` is the index of `p`).
    void touchInterior(size_t operation_p, const Range & p, const Range & q, LinearTurn & tp) const
    {
        assignPointAndCorrect(tp, TurnMethod::TouchInterior);

        const size_t operation_q = 1 - operation_p;
        const Sides side_of{p, q};

        const bool has_pk = !p.isLastSegment();
        const bool has_qk = !q.isLastSegment();

        const int side_qi_p = info.sides[operation_q][0];
        const int side_qk_p = has_qk ? side_of.qkWrtP1() : 0;

        if (side_qi_p == -side_qk_p)
        {
            /// `q` crosses `p` from left to right or from right to left.
            const size_t index = side_qk_p == -1 ? operation_p : operation_q;
            tp.operations[index].operation = Operation::Union;
            tp.operations[1 - index].operation = Operation::Intersection;
            return;
        }

        const int side_qk_q = has_qk ? side_of.qkWrtQ1() : 0;
        const int side_pj_q2 = has_qk ? side_of.pjWrtQ2() : 0;

        if (side_qi_p == -1 && side_qk_p == -1 && side_qk_q == 1)
        {
            setBoth(tp, Operation::Intersection);
        }
        else if (side_qi_p == 1 && side_qk_p == 1 && side_qk_q == -1)
        {
            if (has_qk && side_pj_q2 == -1)
                setBoth(tp, Operation::Union);
            else
            {
                tp.operations[operation_p].operation = Operation::Union;
                tp.operations[operation_q].operation = Operation::Blocked;
            }
        }
        else if (side_qi_p == side_qk_p && side_qi_p == side_qk_q)
        {
            size_t index = side_qk_q == 1 ? operation_q : operation_p;
            if (has_qk && side_pj_q2 == 0)
                index = 1 - index;

            if (has_pk && has_qk && opposite(side_pj_q2, side_qi_p))
            {
                const int side_qj_p1 = side_of.qjWrtP1();
                const int side_qj_p2 = side_of.qjWrtP2();
                if (same(side_qj_p1, side_qj_p2))
                {
                    const int side_pj_q1 = side_of.pjWrtQ1();
                    if (opposite(side_pj_q1, side_pj_q2))
                        index = 1 - index;
                }
            }

            tp.operations[index].operation = Operation::Union;
            tp.operations[1 - index].operation = Operation::Intersection;
        }
        else if (side_qk_p == 0)
        {
            /// `q` goes on along `p`: in the same direction, or back.
            if (side_qk_q == side_qi_p)
                setBoth(tp, Operation::Continue);
            else
            {
                tp.operations[operation_p].operation = side_qk_q == 1 ? Operation::Intersection : Operation::Union;
                tp.operations[operation_q].operation = Operation::Blocked;
            }
        }
        else
            tp.method = TurnMethod::Error;
    }

    static bool between(int side1, int side2, int turn) { return side1 == side2 && !opposite(side1, turn); }

    /// Both segments end at the intersection point.
    void touch(LinearTurn & tp) const
    {
        assignPointAndCorrect(tp, TurnMethod::Touch);

        const Sides side_of = sides();
        const bool has_pk = !range_p.isLastSegment();
        const bool has_qk = !range_q.isLastSegment();

        const int side_pk_q1 = has_pk ? side_of.pkWrtQ1() : 0;
        const int side_qi_p1 = info.sides[1][0];
        const int side_qk_p1 = has_qk ? side_of.qkWrtP1() : 0;

        if (!opposite(side_qi_p1, side_qk_p1))
        {
            const int side_pk_q2 = has_pk && has_qk ? side_of.pkWrtQ2() : 0;
            const int side_pk_p = has_pk ? side_of.pkWrtP1() : 0;
            const int side_qk_q = has_qk ? side_of.qkWrtQ1() : 0;

            const bool q_turns_left = side_qk_q == 1;
            const bool block_q = side_qk_p1 == 0 && !same(side_qi_p1, side_qk_q);

            if (side_pk_p == side_qi_p1 || side_pk_p == side_qk_p1 || (side_qi_p1 == 0 && side_qk_p1 == 0 && side_pk_p != -1))
            {
                if (side_pk_q2 == 0 && !block_q)
                {
                    setBoth(tp, Operation::Continue);
                    return;
                }

                if (side_pk_q1 == 0)
                {
                    tp.operations[0].operation = Operation::Blocked;
                    tp.operations[1].operation = block_q ? Operation::Blocked : (q_turns_left ? Operation::Intersection : Operation::Union);
                    return;
                }

                if (between(side_pk_q1, side_pk_q2, side_qk_q))
                {
                    uiElseIu(q_turns_left, tp);
                    if (block_q)
                        tp.operations[1].operation = Operation::Blocked;
                    return;
                }

                if (side_pk_q2 == -side_qk_q)
                {
                    uiElseIu(!q_turns_left, tp);
                    return;
                }

                if (side_pk_q1 == -side_qk_q)
                {
                    uuElseIi(!q_turns_left, tp);
                    if (block_q)
                        tp.operations[1].operation = Operation::Blocked;
                    return;
                }
            }
            else
            {
                tp.operations[0].operation = q_turns_left ? Operation::Intersection : Operation::Union;
                tp.operations[1].operation = block_q
                    ? Operation::Blocked
                    : (side_qi_p1 == 1 || side_qk_p1 == 1 ? Operation::Union : Operation::Intersection);
                return;
            }
        }
        else
        {
            const int side_pk_p = has_pk ? side_of.pkWrtP1() : 0;
            const bool right_to_left = side_qk_p1 == 1;

            if (side_pk_p == side_qi_p1)
            {
                if (side_pk_q1 == 0)
                {
                    tp.operations[0].operation = Operation::Blocked;
                    tp.operations[1].operation = right_to_left ? Operation::Union : Operation::Intersection;
                    return;
                }

                if (side_pk_q1 == side_qk_p1)
                {
                    uuElseIi(right_to_left, tp);
                    return;
                }
            }

            if (side_pk_p == side_qk_p1)
            {
                const int side_pk_q2 = has_pk ? side_of.pkWrtQ2() : 0;

                if (side_pk_q2 == 0)
                {
                    setBoth(tp, Operation::Continue);
                    return;
                }

                if (side_pk_q2 == side_qk_p1)
                {
                    uiElseIu(right_to_left, tp);
                    return;
                }
            }

            uiElseIu(!right_to_left, tp);
        }
    }

    /// The segments are equal, or collinear and end together.
    void equal(LinearTurn & tp) const
    {
        assignPoint(tp, TurnMethod::Equal, nonOppositeToIndex());

        const Sides side_of = sides();
        const bool has_pk = !range_p.isLastSegment();
        const bool has_qk = !range_q.isLastSegment();

        const int side_pk_q2 = has_pk && has_qk ? side_of.pkWrtQ2() : 0;
        const int side_pk_p = has_pk ? side_of.pkWrtP1() : 0;
        const int side_qk_p = has_qk ? side_of.qkWrtP1() : 0;

        if (has_pk && has_qk && side_pk_p == side_qk_p)
        {
            const int side_qk_p2 = side_of.qkWrtP2();
            if (opposite(side_qk_p2, side_pk_q2))
            {
                uiElseIu(side_pk_q2 == 1, tp);
                return;
            }
        }

        if (side_pk_q2 == 0 && side_pk_p == side_qk_p)
        {
            setBoth(tp, Operation::Continue);
            return;
        }

        if (!opposite(side_pk_p, side_qk_p))
            uiElseIu(side_pk_q2 != -1, tp);
        else
            uiElseIu(side_pk_p != -1, tp);
    }

    /// The segments overlap, have the same direction, and one of them ends inside the other.
    void collinear(LinearTurn & tp) const
    {
        assignPoint(tp, TurnMethod::Collinear, nonOppositeToIndex());

        const Sides side_of = sides();
        const int arrival_p = info.arrival[0];
        const bool has_pk = !range_p.isLastSegment();
        const bool has_qk = !range_q.isLastSegment();
        const int side_p = has_pk ? side_of.pkWrtP1() : 0;
        const int side_q = has_qk ? side_of.qkWrtQ1() : 0;

        const int product = arrival_p * (arrival_p == 1 ? side_p : side_q);
        if (product == 0)
            setBoth(tp, Operation::Continue);
        else
            uiElseIu(product == 1, tp);
    }

    void equalOpposite(LinearTurn tp)
    {
        if (!policy.include_opposite)
            return;

        tp.method = TurnMethod::Equal;
        setBoth(tp, Operation::Opposite);
        for (size_t i = 0; i < info.count; ++i)
        {
            assignPoint(tp, TurnMethod::None, i);
            out.push_back(tp);
        }
    }

    /// One operation of a turn of collinear segments of opposite directions, by where the line `index` goes
    /// after its segment (`side_rk_r`). Returns false if no turn is to be made.
    bool setOppositeTurn(size_t index, int side_rk_r, LinearTurn & tp) const
    {
        Operation blocked = Operation::Blocked;
        switch (side_rk_r)
        {
            case 1:
                tp.operations[index].operation = Operation::Intersection;
                break;
            case -1:
                tp.operations[index].operation = Operation::Union;
                break;
            default:
                if (!policy.include_opposite)
                    return false;
                tp.operations[index].operation = Operation::Opposite;
                blocked = Operation::Opposite;
                break;
        }

        /// The other line would have to go back.
        tp.operations[1 - index].operation = blocked;

        assignPoint(tp, TurnMethod::Collinear, 1 - index);
        return true;
    }

    /// `tp_model` is the turn as the previous steps have left it.
    void collinearOpposite(const LinearTurn & tp_model)
    {
        LinearTurn tp = tp_model;

        const int arrival_p = info.arrival[0];
        const int arrival_q = info.arrival[1];

        /// A line that ends inside the segment of the other line makes a turn that depends on where it goes next.
        if (arrival_p == 1 && !range_p.isLastSegment() && setOppositeTurn(0, sides().pkWrtP1(), tp))
        {
            transformEqualOrCollinear(tp, TurnMethod::TouchInterior);
            out.push_back(tp);
        }

        if (arrival_q == 1 && !range_q.isLastSegment() && setOppositeTurn(1, sides().qkWrtQ1(), tp))
        {
            transformEqualOrCollinear(tp, TurnMethod::TouchInterior);
            out.push_back(tp);
        }

        if (policy.include_opposite && ((arrival_q == -1 && arrival_p == 0) || (arrival_p == -1 && arrival_q == 0)))
        {
            setBoth(tp, Operation::Opposite);
            for (size_t i = 0; i < info.count; ++i)
            {
                assignPoint(tp, TurnMethod::Collinear, i);
                out.push_back(tp);
            }
        }
    }

    /// ---- From the operations of areas to the operations of lines ----

    /// For a touch and a touch in the interior.
    static void replaceMethodAndOperationsOfTouch(LinearTurn & tp)
    {
        Operation & op0 = tp.operations[0].operation;
        Operation & op1 = tp.operations[1].operation;

        if (op0 == Operation::Blocked && op1 == Operation::Blocked)
        {
            tp.method = tp.method == TurnMethod::Touch ? TurnMethod::Equal : TurnMethod::Collinear;
            op0 = Operation::Continue;
            op1 = Operation::Continue;
            return;
        }

        for (Operation * op : {&op0, &op1})
        {
            if (*op == Operation::Continue || *op == Operation::Blocked)
                *op = Operation::Intersection;
            else if (*op == Operation::Intersection)
                *op = Operation::Union;
        }

        /// A spike in the interior of a segment.
        if (tp.method == TurnMethod::Error)
        {
            tp.method = TurnMethod::TouchInterior;
            op0 = Operation::Union;
            op1 = Operation::Union;
        }
    }

    /// For equal and collinear segments.
    static void transformEqualOrCollinear(LinearTurn & tp, TurnMethod method)
    {
        Operation & op0 = tp.operations[0].operation;
        Operation & op1 = tp.operations[1].operation;

        for (Operation * op : {&op0, &op1})
        {
            if (*op == Operation::Blocked)
                *op = Operation::Intersection;
            else if (*op == Operation::Intersection)
                *op = Operation::Union;
        }

        if (op0 == Operation::Intersection || op0 == Operation::Union || op1 == Operation::Intersection || op1 == Operation::Union)
            tp.method = method;

        tp.operations[0].is_collinear = op0 != Operation::Intersection;
        tp.operations[1].is_collinear = op1 != Operation::Intersection;
    }

    /// The rules of a touch do not know about spikes: the corrections for the lines that turn back at the touch.
    void touchWithSpikes(LinearTurn & tp) const
    {
        Operation & op0 = tp.operations[0].operation;
        Operation & op1 = tp.operations[1].operation;

        if (op0 == Operation::Blocked && op1 == Operation::Blocked)
        {
            /// Two touching spikes on one line.
            if (isSpikeP() && isSpikeQ())
            {
                op0 = Operation::Union;
                op1 = Operation::Union;
            }
            else
            {
                tp.operations[0].is_collinear = true;
                tp.operations[1].is_collinear = true;
            }
        }
        else if (op0 == Operation::Blocked)
        {
            /// A spike of `p` on the line of the segment of `q`.
            if (isSpikeP())
            {
                if (sides().qkWrtP1() == 0)
                    tp.operations[0].is_collinear = true;
                else
                    op0 = Operation::Union;
            }
            else
                tp.operations[1].is_collinear = true;
        }
        else if (op1 == Operation::Blocked)
        {
            if (isSpikeQ())
            {
                if (sides().pkWrtQ1() == 0)
                    tp.operations[1].is_collinear = true;
                else
                    op1 = Operation::Union;
            }
            else
                tp.operations[0].is_collinear = true;
        }
        else if (op0 == Operation::Continue && op1 == Operation::Continue)
        {
            /// A spike of `p` on the line of the next segment of `q`, in the opposite direction.
            if (sides().pkWrtQ1() == -sides().qkWrtQ1() && isSpikeP())
            {
                op0 = Operation::Union;
                op1 = Operation::Union;
            }
        }
        else if (op0 == Operation::None && op1 == Operation::None)
        {
            const bool is_p = isSpikeP();
            const bool is_q = isSpikeQ();

            if (is_p || is_q)
            {
                op0 = Operation::Union;
                op1 = Operation::Union;

                if (sides().pkWrtQ2() == 0)
                {
                    op0 = Operation::Continue;
                    if (is_p)
                        tp.operations[0].is_collinear = true;
                }

                if (sides().qkWrtP2() == 0)
                {
                    op1 = Operation::Continue;
                    if (is_q)
                        tp.operations[1].is_collinear = true;
                }
            }
        }
    }

    /// A line that turns back where equal or collinear segments end makes two turns: it ends, and it goes on.
    /// Returns false if there is no such spike (and no turn is made).
    bool appendCollinearSpikes(LinearTurn & tp, TurnMethod method, Operation spike_operation)
    {
        const bool is_p_spike = tp.operations[0].operation == spike_operation && isSpikeP();
        const bool is_q_spike = tp.operations[1].operation == spike_operation && isSpikeQ();

        if (is_p_spike && is_q_spike)
        {
            /// Both lines turn back together: as if there were no spikes.
            if (tp.method == TurnMethod::Equal && both(tp, Operation::Continue))
                return false;

            tp.method = method;
            setBoth(tp, Operation::Blocked);
            out.push_back(tp);
            setBoth(tp, Operation::Intersection);
            out.push_back(tp);
            return true;
        }

        if (is_p_spike)
        {
            tp.method = method;
            tp.operations[0].operation = Operation::Blocked;
            tp.operations[1].operation = Operation::Union;
            out.push_back(tp);
            tp.operations[0].operation = Operation::Intersection;
            out.push_back(tp);
            return true;
        }

        if (is_q_spike)
        {
            tp.method = method;
            tp.operations[0].operation = Operation::Union;
            tp.operations[1].operation = Operation::Blocked;
            out.push_back(tp);
            tp.operations[1].operation = Operation::Intersection;
            out.push_back(tp);
            return true;
        }

        return false;
    }

    /// The same for a line that turns back onto the other line that comes towards it.
    /// `touches`: at a touch; otherwise for collinear segments of opposite directions. It changes `tp`.
    bool appendOppositeSpikes(bool touches, LinearTurn & tp)
    {
        const auto goes_along = [](Operation operation) { return operation == Operation::Continue || operation == Operation::Intersection; };
        const bool is_p_spike = (!touches || goes_along(tp.operations[0].operation)) && isSpikeP();
        const bool is_q_spike = (!touches || goes_along(tp.operations[1].operation)) && isSpikeQ();

        bool res = false;

        if (is_p_spike)
        {
            bool output_spike = false;
            if (touches)
            {
                tp.operations[0].is_collinear = true;
                tp.operations[1].is_collinear = false;
                tp.method = TurnMethod::Touch;
                output_spike = true;
            }
            else if (info.arrival[0] == 1)
            {
                tp.operations[0].is_collinear = true;
                tp.operations[1].is_collinear = false;
                assignPoint(tp, TurnMethod::TouchInterior, 1);
                output_spike = true;
            }

            if (output_spike)
            {
                tp.operations[0].operation = Operation::Blocked;
                tp.operations[1].operation = Operation::Intersection;
                out.push_back(tp);
                tp.operations[0].operation = Operation::Intersection;
                out.push_back(tp);
                res = true;
            }
        }

        if (is_q_spike)
        {
            bool output_spike = false;
            if (touches)
            {
                tp.operations[0].is_collinear = false;
                tp.operations[1].is_collinear = true;
                tp.method = TurnMethod::Touch;
                output_spike = true;
            }
            else if (info.arrival[1] == 1)
            {
                tp.operations[0].is_collinear = false;
                tp.operations[1].is_collinear = true;
                assignPoint(tp, TurnMethod::TouchInterior, 0);
                output_spike = true;
            }

            if (output_spike)
            {
                tp.operations[0].operation = Operation::Intersection;
                tp.operations[1].operation = Operation::Blocked;
                out.push_back(tp);
                tp.operations[1].operation = Operation::Intersection;
                out.push_back(tp);
                res = true;
            }
        }

        return res;
    }
};

}
