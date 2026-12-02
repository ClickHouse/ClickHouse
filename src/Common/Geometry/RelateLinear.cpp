#include <Common/Geometry/RelateLinear.h>

#include <Common/Geometry/RelateLinearTurns.h>
#include <Common/Geometry/RelatePoints.h>
#include <Common/Geometry/RelateSegments.h>
#include <Common/Geometry/RelateTurnOrder.h>
#include <Common/Geometry/Side.h>
#include <Common/Geometry/SortLikeStd.h>
#include <Common/Geometry/SphericalTrig.h>

#include <algorithm>
#include <cmath>

/** The relation of two linear geometries, found the way Boost.Geometry does (`detail::relate::linear_linear`):
  * 1. The turns between the lines.
  * 2. The lines without turns: they are outside the other geometry as a whole.
  * 3. The turns in their order along the lines of each geometry: where a line goes onto the other geometry,
  *    where it leaves it, and whether it does so at an end of a line.
  */

namespace DB::Geo
{

namespace
{

using Detail::LinearTurn;
using Detail::LinearTurnOperation;
using Detail::RelateField;
using Detail::RelateResult;
using Detail::Section;
using Detail::TurnPosition;
using Operation = TurnOperationType;

constexpr RelateField interior = RelateField::Interior;
constexpr RelateField boundary = RelateField::Boundary;
constexpr RelateField exterior = RelateField::Exterior;

using LinearTurns = Vector<LinearTurn>;

/// Tells whether an end point of a line is on the boundary of the geometry.
template <typename CS>
class BoundaryChecker
{
public:
    explicit BoundaryChecker(const GeometryView & geometry_)
        : geometry(geometry_)
        , is_single(geometry_.type == GeometryType::LineString)
    {
        if (is_single && !geometry.parts.empty())
        {
            const Part & line = geometry.parts[0];
            has_boundary = line.size >= 2 && !PointEquals<CS>::apply(line.data[0], line.data[line.size - 1]);
        }
    }

    /// `point` is an end point of a line of the geometry.
    [[nodiscard]] bool isEndpointBoundary(const Point & point) const
    {
        /// The ends of a single line are its boundary, unless the line is closed.
        if (is_single)
            return has_boundary;

        if (geometry.parts.empty())
            return false;

        if (!is_filled)
            fill();

        /// A point where an even number of lines end is not on the boundary (the "mod 2" rule).
        const auto less = [](const Point & left, const Point & right) { return Detail::PointLess<CS>::apply(left, right); };
        const auto range = std::equal_range(end_points.begin(), end_points.end(), point, less);
        return (range.second - range.first) % 2 != 0;
    }

private:
    const GeometryView & geometry;
    bool is_single;
    bool has_boundary = false;
    mutable bool is_filled = false;
    /// The ends of the lines that are not closed, sorted.
    mutable Vector<Point> end_points;

    void fill() const
    {
        end_points.reserve(geometry.parts.size() * 2);
        for (const Part & line : geometry.parts)
        {
            if (line.size < 2)
                continue;
            const Point & front = line.data[0];
            const Point & back = line.data[line.size - 1];
            if (PointEquals<CS>::apply(front, back))
                continue;

            /// Points that are not numbers cannot be compared.
            if (!std::isnan(front.x) && !std::isnan(front.y))
                end_points.push_back(front);
            if (!std::isnan(back.x) && !std::isnan(back.y))
                end_points.push_back(back);
        }

        /// Only the number of points at one place matters, not their order.
        const auto less = [](const Point & left, const Point & right) { return Detail::PointLess<CS>::apply(left, right); };
        sortLikeStd(end_points.data(), end_points.data() + end_points.size(), less, 0);
        is_filled = true;
    }
};

/// What the turns of a pair of segments tell at once, while the turns are being found.
void updateByNewTurns(RelateResult & result, const LinearTurns & turns, size_t first_new_turn)
{
    for (size_t i = first_new_turn; i < turns.size(); ++i)
    {
        const LinearTurnOperation & op0 = turns[i].operations[0];
        const LinearTurnOperation & op1 = turns[i].operations[1];

        if (op0.operation == Operation::Intersection || op1.operation == Operation::Intersection)
        {
            /// The lines go together.
            result.update(interior, interior, '1');
        }
        else if ((op0.operation == Operation::Union || op0.operation == Operation::Blocked
                || op1.operation == Operation::Union || op1.operation == Operation::Blocked)
            && op0.position == TurnPosition::Middle && op1.position == TurnPosition::Middle)
        {
            result.update(interior, interior, '0');
        }
    }
}

/// Looks at a line that has no turns with the other geometry: it is outside of it.
template <typename CS>
class LineWithoutTurnsPredicate
{
public:
    LineWithoutTurnsPredicate(RelateResult & result_, const BoundaryChecker<CS> & boundary_checker_, bool transpose_)
        : result(result_)
        , boundary_checker(boundary_checker_)
        , transpose(transpose_)
    {
        if (!result.mayUpdate(interior, exterior, '1', transpose))
            flags |= 1;
        if (!result.mayUpdate(boundary, exterior, '0', transpose))
            flags |= 2;
    }

    /// Returns false if the other lines do not have to be looked at.
    bool operator()(const Part & line)
    {
        if (flags == 3)
            return false;

        if (line.size < 2)
            return true;

        const Point & front = line.data[0];
        const Point & back = line.data[line.size - 1];

        if (line.size == 2 && PointEquals<CS>::apply(front, back))
        {
            /// The line is a point.
            result.update(interior, exterior, '0', transpose);
        }
        else
        {
            result.update(interior, exterior, '1', transpose);
            flags |= 1;

            if (flags < 2 && (boundary_checker.isEndpointBoundary(front) || boundary_checker.isEndpointBoundary(back)))
            {
                result.update(boundary, exterior, '0', transpose);
                flags |= 2;
            }
        }

        return flags != 3 && !result.interrupt;
    }

private:
    RelateResult & result;
    const BoundaryChecker<CS> & boundary_checker;
    bool transpose;
    unsigned flags = 0;
};

/// Calls the predicate for the lines of `geometry` that have no turns, until it returns false.
template <typename CS>
void forEachLineWithoutTurns(const LinearTurns & turns, size_t op_id, const GeometryView & geometry, LineWithoutTurnsPredicate<CS> & predicate)
{
    const size_t line_count = geometry.parts.size();
    if (turns.empty())
    {
        for (size_t i = 0; i < line_count; ++i)
            if (!predicate(geometry.parts[i]))
                break;
        return;
    }

    if (line_count <= 1)
        return;

    Vector<UInt8> has_turns(line_count, 0);
    for (const LinearTurn & turn : turns)
        has_turns[turn.operations[op_id].seg_id.multi_index] = 1;

    for (size_t i = 0; i < line_count; ++i)
        if (!has_turns[i] && !predicate(geometry.parts[i]))
            break;
}

/// The order of the turns at one point of a line: where the line ends, where it leaves the other line,
/// where it goes onto it, where both go on together.
struct LessOperationLinear
{
    static int rank(Operation operation)
    {
        switch (operation)
        {
            case Operation::None: return 0;
            case Operation::Union: return 2;
            case Operation::Intersection: return 3;
            case Operation::Blocked: return 1;
            case Operation::Continue: return 4;
            case Operation::Opposite: return 0;
        }
        return -1;
    }

    bool operator()(const LinearTurn & left, const LinearTurn & right, size_t op_id) const
    {
        return rank(left.operations[op_id].operation) < rank(right.operations[op_id].operation);
    }
};

/// Which lines of the other geometry the line is on now, and where it left one of them last.
class ExitWatcher
{
public:
    explicit ExitWatcher(size_t op_id_) : op_id(op_id_) {}

    void enter(const LinearTurn & turn) { entered_lines.push_back(turn.operations[1 - op_id].seg_id.multi_index); }

    /// With `exit_per_geometry` the exit is noted even if the line is still on other lines.
    void exit(const LinearTurn & turn, bool exit_per_geometry)
    {
        const Int32 other_line = turn.operations[1 - op_id].seg_id.multi_index;
        auto entry = std::find(entered_lines.begin(), entered_lines.end(), other_line);
        if (entry == entered_lines.end())
            return;

        entered_lines.erase(entry);
        if (exit_per_geometry || entered_lines.empty())
        {
            exit_operation = turn.operations[op_id].operation;
            exit_turn = &turn;
        }
    }

    [[nodiscard]] bool isOutside() const { return entered_lines.empty(); }

    /// Outside of the line of the other geometry that the turn is with.
    [[nodiscard]] bool isOutside(const LinearTurn & turn) const
    {
        const Int32 other_line = turn.operations[1 - op_id].seg_id.multi_index;
        return std::find(entered_lines.begin(), entered_lines.end(), other_line) == entered_lines.end();
    }

    [[nodiscard]] Operation exitOperation() const { return exit_operation; }
    [[nodiscard]] const LinearTurn & exitTurn() const { return *exit_turn; }

    void resetDetectedExit() { exit_operation = Operation::None; }

    void reset()
    {
        exit_operation = Operation::None;
        entered_lines.clear();
    }

private:
    size_t op_id;
    Operation exit_operation = Operation::None;
    const LinearTurn * exit_turn = nullptr;
    Vector<Int32> entered_lines;
};

/// Walks the turns in their order along the lines of one geometry.
template <typename CS>
class LinearTurnsAnalyser
{
public:
    LinearTurnsAnalyser(
        size_t op_id_, RelateResult & result_, const GeometryView & geometry_, const GeometryView & other_geometry_,
        const BoundaryChecker<CS> & boundary_checker_, const BoundaryChecker<CS> & other_boundary_checker_)
        : op_id(op_id_)
        , transpose(op_id_ != 0)
        , result(result_)
        , geometry(geometry_)
        , other_geometry(other_geometry_)
        , boundary_checker(boundary_checker_)
        , other_boundary_checker(other_boundary_checker_)
        , exit_watcher(op_id_)
    {
    }

    void apply(const LinearTurn & turn)
    {
        const LinearTurnOperation & operation = turn.operations[op_id];
        const LinearTurnOperation & other_operation = turn.operations[1 - op_id];
        const Operation op = operation.operation;
        const SegmentId & seg_id = operation.seg_id;

        const bool first_in_line = !previous_seg_id || previous_seg_id->multi_index != seg_id.multi_index;
        previous_seg_id = &seg_id;

        if (op != Operation::Union && op != Operation::Intersection && op != Operation::Blocked)
        {
            /// A turn with a line that is a point.
            if (op == Operation::Continue && turn.method == TurnMethod::None && exit_watcher.isOutside(turn))
            {
                handleDegenerated(turn, first_in_line);

                if (operation.position == TurnPosition::Back)
                {
                    previous_operation = Operation::Blocked;
                    exit_watcher.resetDetectedExit();
                }
            }
            return;
        }

        degenerated_turn = nullptr;

        /// The line left the other geometry at the previous turns; unless it is back on it at the same point.
        bool fake_enter_detected = false;
        if (exit_watcher.exitOperation() == Operation::Union)
        {
            if (!Detail::turnsOnTheSamePoint<CS>(op_id, exit_watcher.exitTurn(), turn))
            {
                exit_watcher.resetDetectedExit();
                update(interior, exterior, '1');
            }
            else if (op == Operation::Intersection)
            {
                exit_watcher.resetDetectedExit();
                fake_enter_detected = true;
            }
        }
        else if (exit_watcher.exitOperation() == Operation::Blocked)
        {
            if (op == Operation::Blocked)
                return;

            if (op == Operation::Intersection && Detail::turnsOnTheSamePoint<CS>(op_id, exit_watcher.exitTurn(), turn))
                fake_enter_detected = true;

            exit_watcher.resetDetectedExit();
        }

        if (op == Operation::Intersection)
        {
            /// The line goes onto the other geometry.
            const bool was_outside = exit_watcher.isOutside();
            exit_watcher.enter(turn);

            update(interior, interior, '1');

            const bool this_b = operation.position == TurnPosition::Front && isOnBoundary(turn.point, operation, boundary_checker);
            if (this_b)
            {
                if (isOnBoundary(turn.point, other_operation, other_boundary_checker))
                    update(boundary, boundary, '0');
                else
                    update(boundary, interior, '0');
            }
            else if (was_outside && !fake_enter_detected && operation.position != TurnPosition::Front && !collinear_spike_exit)
            {
                /// The line comes from the outside.
                update(interior, exterior, '1');

                /// And if it is the first turn of the line, its first point is outside.
                if (first_in_line && boundary_checker.isEndpointBoundary(frontOf(geometry, seg_id)))
                    update(boundary, exterior, '0');
            }

            collinear_spike_exit = false;
        }
        else
        {
            const bool is_collinear = operation.is_collinear;
            const bool was_outside = exit_watcher.isOutside() && exit_watcher.exitOperation() == Operation::None;

            /// To leave, the line must be on the other geometry and go along it.
            if (!was_outside && is_collinear)
            {
                exit_watcher.exit(turn, false);

                /// Not at the end of the line: it is a spike.
                if (operation.position != TurnPosition::Back)
                    collinear_spike_exit = true;
            }

            const bool op_blocked = op == Operation::Blocked;

            if (!was_outside && is_collinear)
            {
                /// The line ends on the other geometry.
                if (op_blocked && operation.position == TurnPosition::Back && boundary_checker.isEndpointBoundary(turn.point))
                {
                    if (isOnBoundary(turn.point, other_operation, other_boundary_checker))
                        update(boundary, boundary, '0');
                    else
                        update(boundary, interior, '0');
                }
            }
            else
            {
                /// The line meets the other geometry from the outside.
                if (was_outside && operation.position != TurnPosition::Front && !collinear_spike_exit)
                    update(interior, exterior, '1');

                if (turn.method == TurnMethod::Crosses)
                {
                    /// The line goes through the other one from one side to the other.
                    update(interior, interior, '0');

                    if (first_in_line && boundary_checker.isEndpointBoundary(frontOf(geometry, seg_id)))
                        update(boundary, exterior, '0');
                }
                else
                {
                    const bool this_b = isOnBoundary(turn.point, operation, boundary_checker);
                    const bool other_b = isOnBoundary(turn.point, other_operation, other_boundary_checker);

                    if (this_b)
                    {
                        if (other_b)
                            update(boundary, boundary, '0');
                        else
                            update(boundary, interior, '0');
                    }
                    else
                    {
                        if (other_b)
                            update(interior, boundary, '0');
                        else
                            update(interior, interior, '0');
                    }

                    /// The first turn of the line is not at its first point: the first point is outside.
                    if (first_in_line && (!this_b || op_blocked) && was_outside
                        && operation.position != TurnPosition::Front && !collinear_spike_exit
                        && boundary_checker.isEndpointBoundary(frontOf(geometry, seg_id)))
                        update(boundary, exterior, '0');
                }
            }
        }

        previous_turn = &turn;
        previous_operation = op;
    }

    /// After the last turn.
    void finish()
    {
        /// The line has left the other geometry and goes on to its end.
        if (previous_operation == Operation::Union || degenerated_turn)
        {
            update(interior, exterior, '1');

            const LinearTurn * turn = degenerated_turn ? degenerated_turn : previous_turn;
            if (turn && boundary_checker.isEndpointBoundary(backOf(geometry, turn->operations[op_id].seg_id)))
                update(boundary, exterior, '0');
        }

        exit_watcher.reset();
        previous_turn = nullptr;
        previous_operation = Operation::None;
        degenerated_turn = nullptr;
        collinear_spike_exit = false;
    }

private:
    size_t op_id;
    bool transpose;
    RelateResult & result;
    const GeometryView & geometry;
    const GeometryView & other_geometry;
    const BoundaryChecker<CS> & boundary_checker;
    const BoundaryChecker<CS> & other_boundary_checker;

    ExitWatcher exit_watcher;
    const SegmentId * previous_seg_id = nullptr;
    const LinearTurn * previous_turn = nullptr;
    Operation previous_operation = Operation::None;
    const LinearTurn * degenerated_turn = nullptr;
    bool collinear_spike_exit = false;

    void update(RelateField field1, RelateField field2, char value) { result.update(field1, field2, value, transpose); }

    static const Part & lineOf(const GeometryView & view, const SegmentId & seg_id) { return view.parts[seg_id.multi_index]; }
    static const Point & frontOf(const GeometryView & view, const SegmentId & seg_id) { return lineOf(view, seg_id).data[0]; }

    static const Point & backOf(const GeometryView & view, const SegmentId & seg_id)
    {
        const Part & line = lineOf(view, seg_id);
        return line.data[line.size - 1];
    }

    /// A turn at an end of a line is on the boundary if the end is.
    static bool isOnBoundary(const Point & point, const LinearTurnOperation & operation, const BoundaryChecker<CS> & checker)
    {
        return (operation.position == TurnPosition::Back || operation.position == TurnPosition::Front) && checker.isEndpointBoundary(point);
    }

    static bool isPoint(const Part & line)
    {
        return line.size == 2 && PointEquals<CS>::apply(line.data[0], line.data[line.size - 1]);
    }

    void handleDegenerated(const LinearTurn & turn, bool first_in_line)
    {
        const LinearTurnOperation & operation = turn.operations[op_id];
        const LinearTurnOperation & other_operation = turn.operations[1 - op_id];
        const Part & line = lineOf(geometry, operation.seg_id);
        const Part & other_line = lineOf(other_geometry, other_operation.seg_id);

        if (operation.position == TurnPosition::Front)
        {
            if (other_line.size == 2)
            {
                if (boundary_checker.isEndpointBoundary(turn.point))
                    update(boundary, interior, '0');
                else
                    update(interior, interior, '0');

                /// The next turn is not at this point, so the line goes away.
                update(interior, exterior, '1');
                degenerated_turn = &turn;
            }
        }
        else if (operation.position == TurnPosition::Back)
        {
            if (other_line.size == 2)
            {
                update(interior, exterior, '1');

                if (boundary_checker.isEndpointBoundary(turn.point))
                    update(boundary, interior, '0');
                else
                    update(interior, interior, '0');

                if (first_in_line && boundary_checker.isEndpointBoundary(line.data[0]))
                    update(boundary, exterior, '0');
            }
        }
        else if (operation.position == TurnPosition::Middle && other_operation.position == TurnPosition::Middle)
        {
            update(interior, interior, '0');

            /// Which of the two lines is a point is not known from the turn.
            if (!isPoint(line) && isPoint(other_line))
            {
                update(interior, exterior, '1');

                if (first_in_line && boundary_checker.isEndpointBoundary(line.data[0]))
                    update(boundary, exterior, '0');

                degenerated_turn = &turn;
            }
        }
    }
};

bool mayLearnFromTurns(const RelateResult & result, bool transpose)
{
    return result.mayUpdate(interior, interior, '1', transpose)
        || result.mayUpdate(interior, boundary, '0', transpose)
        || result.mayUpdate(interior, exterior, '1', transpose)
        || result.mayUpdate(boundary, interior, '0', transpose)
        || result.mayUpdate(boundary, boundary, '0', transpose)
        || result.mayUpdate(boundary, exterior, '0', transpose);
}

template <typename CS>
void analyseTurns(
    size_t op_id, const LinearTurns & turns, Detail::RelateTurnOrder & order, const GeometryView & geometry, const GeometryView & other_geometry,
    const BoundaryChecker<CS> & boundary_checker, const BoundaryChecker<CS> & other_boundary_checker, RelateResult & result)
{
    order.template sort<CS>(turns.data(), op_id, LessOperationLinear{});

    LinearTurnsAnalyser<CS> analyser(op_id, result, geometry, other_geometry, boundary_checker, other_boundary_checker);
    for (size_t i = 0; i < order.size(); ++i)
    {
        analyser.apply(turns[order.data()[i]]);
        if (result.interrupt)
            return;
    }
    analyser.finish();
}

struct TurnsOutput
{
    LinearTurns & turns;

    void push_back(const LinearTurn & turn) /// NOLINT(readability-identifier-naming)
    {
        if (turns.size() == turns.capacity())
            turns.reserve(turns.empty() ? 8 : turns.size() * 2);
        turns.push_back(turn);
    }
};

template <typename CS>
void relate(const GeometryView & geometry1, const GeometryView & geometry2, RelateResult & result, Detail::RelateDiagnostics * diagnostics)
{
    const BoundaryChecker<CS> boundary_checker1(geometry1);
    const BoundaryChecker<CS> boundary_checker2(geometry2);

    result.update(exterior, exterior, '2');
    if (result.interrupt)
        return;

    const Detail::SectionedGeometry<CS> sections1(geometry1);
    const Detail::SectionedGeometry<CS> sections2(geometry2);
    const Detail::LineEnds ends1(geometry1.parts.size(), sections1.sectionList());
    const Detail::LineEnds ends2(geometry2.parts.size(), sections2.sectionList());

    LinearTurns turns;
    TurnsOutput output{turns};
    const Detail::LinearTurnPolicy policy{.include_degenerate = true, .include_opposite = false};

    auto visitor = [&](const Section & section1, size_t index1, const Section & section2, size_t index2, const SegmentIntersectionResult & info)
    {
        const size_t size_before = turns.size();

        const Detail::LinearSubRange<CS> range_p(
            section1.points, section1.range_count, index1, true, ends1.isFirstSegment(section1, index1), ends1.isLastSegment(section1, index1));
        const Detail::LinearSubRange<CS> range_q(
            section2.points, section2.range_count, index2, false, ends2.isFirstSegment(section2, index2), ends2.isLastSegment(section2, index2));

        Detail::LinearTurnInfo<CS, TurnsOutput> turn_info(
            range_p, range_q, info,
            SegmentId{0, section1.multi_index, -1, static_cast<Int32>(index1)},
            SegmentId{1, section2.multi_index, -1, static_cast<Int32>(index2)},
            policy, output);
        turn_info.apply();

        updateByNewTurns(result, turns, size_before);
        return result.interrupt;
    };
    Detail::forEachIntersectingSegmentPair<CS>(sections1.sectionList(), sections2.sectionList(), visitor);
    if (result.interrupt)
        return;

    LineWithoutTurnsPredicate<CS> predicate1(result, boundary_checker1, false);
    forEachLineWithoutTurns(turns, 0, geometry1, predicate1);
    if (result.interrupt)
        return;

    LineWithoutTurnsPredicate<CS> predicate2(result, boundary_checker2, true);
    forEachLineWithoutTurns(turns, 1, geometry2, predicate2);
    if (result.interrupt)
        return;

    if (turns.empty())
        return;

    Detail::RelateTurnOrder order(turns.size());

    if (mayLearnFromTurns(result, false))
        analyseTurns<CS>(0, turns, order, geometry1, geometry2, boundary_checker1, boundary_checker2, result);

    if (!result.interrupt && mayLearnFromTurns(result, true))
        analyseTurns<CS>(1, turns, order, geometry2, geometry1, boundary_checker2, boundary_checker1, result);

    if (diagnostics)
        diagnostics->undefined_turn_order = order.isUndefined();
}

}

namespace Detail
{

template <typename CS>
bool relateLinear(const GeometryView & a, const GeometryView & b, const RelateMask & mask, RelateDiagnostics * diagnostics)
{
    const TrigCacheFor<CS> trig_cache(pointCount(a) + pointCount(b));

    RelateResult result(mask);
    relate<CS>(a, b, result, diagnostics);
    return result.result();
}

template bool relateLinear<Cartesian>(const GeometryView &, const GeometryView &, const RelateMask &, RelateDiagnostics *);

}

template <typename CS>
bool relateLinear(const GeometryView & a, const GeometryView & b, const RelateMask & mask)
{
    return Detail::relateLinear<CS>(a, b, mask, nullptr);
}

template bool relateLinear<Cartesian>(const GeometryView &, const GeometryView &, const RelateMask &);

}
