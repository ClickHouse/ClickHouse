#include <Common/Geometry/Validity.h>

#include <Common/Exception.h>
#include <Common/Geometry/Envelope.h>
#include <Common/Geometry/Math.h>
#include <Common/Geometry/Measures.h>
#include <Common/Geometry/OverlayTypes.h>
#include <Common/Geometry/PointInGeometry.h>
#include <Common/Geometry/RelateAreal.h>
#include <Common/Geometry/SVG.h>
#include <Common/Geometry/Side.h>
#include <Common/Geometry/TraverseStrategies.h>
#include <Common/Geometry/Turns.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>
#include <set>

/** The check of validity of areal geometries, with the verdicts and the messages of Boost.Geometry (`is_valid`).
  *
  * The checks are done in its order, and the first failure is the verdict:
  * 1. Every ring by itself, the exterior ring of a polygon before its interior rings, polygon by polygon:
  *    the coordinates are finite; there are at least four points; at least four of them are distinct from the previous
  *    one; the ring is closed; there are no spikes; the direction is right.
  *    (For a geometry that is a ring, the direction is checked after the next step.)
  * 2. The turns of the geometry with itself: the points where its rings meet themselves or each other.
  *    A ring must not meet itself. Two rings can only touch, without crossing and without sharing a part of the boundary.
  *    The search stops at the first turn that is not acceptable.
  * 3. Every interior ring is inside the exterior ring of its polygon, and no two interior rings have common inner points.
  * 4. The interior of every polygon is connected: the rings that touch each other do not make a closed chain.
  * 5. No two polygons of a multi-polygon have common inner points.
  *
  * Points that repeat the previous one are allowed.
  */

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace Geo
{

namespace
{

using CS = Cartesian;
using Operation = TurnOperationType;

enum class Failure : UInt8
{
    None,
    FewPoints,
    WrongTopologicalDimension,
    Spikes,
    NotClosed,
    SelfIntersections,
    WrongOrientation,
    InteriorRingsOutside,
    NestedInteriorRings,
    DisconnectedInterior,
    IntersectingInteriors,
    InvalidCoordinate,
};

const char * failureText(Failure failure)
{
    switch (failure)
    {
        case Failure::None: return "Geometry is valid";
        case Failure::FewPoints: return "Geometry has too few points";
        case Failure::WrongTopologicalDimension: return "Geometry has wrong topological dimension";
        case Failure::Spikes: return "Geometry has spikes";
        case Failure::NotClosed: return "Geometry is defined as closed but is open";
        case Failure::SelfIntersections: return "Geometry has invalid self-intersections";
        case Failure::WrongOrientation: return "Geometry has wrong orientation";
        case Failure::InteriorRingsOutside: return "Geometry has interior rings defined outside the outer boundary";
        case Failure::NestedInteriorRings: return "Geometry has nested interior rings";
        case Failure::DisconnectedInterior: return "Geometry has disconnected interior";
        case Failure::IntersectingInteriors: return "Multi-polygon has intersecting interiors";
        case Failure::InvalidCoordinate: return "Geometry has point(s) with invalid coordinate(s)";
    }
    return "";
}

char methodChar(TurnMethod method)
{
    switch (method)
    {
        case TurnMethod::None: return '-';
        case TurnMethod::Disjoint: return 'd';
        case TurnMethod::Crosses: return 'i';
        case TurnMethod::Touch: return 't';
        case TurnMethod::TouchInterior: return 'm';
        case TurnMethod::Collinear: return 'c';
        case TurnMethod::Equal: return 'e';
        case TurnMethod::Start: return 's';
        case TurnMethod::Error: return '!';
    }
    return '?';
}

char operationChar(Operation operation)
{
    switch (operation)
    {
        case Operation::None: return '-';
        case Operation::Union: return 'u';
        case Operation::Intersection: return 'i';
        case Operation::Blocked: return 'x';
        case Operation::Continue: return 'c';
        case Operation::Opposite: return 'o';
    }
    return '?';
}

/// What is told about a failure in addition to its kind.
struct FailureDetails
{
    /// The apex of the spike.
    Point spike;
    /// The turns found before the search stopped at a turn that is not acceptable. The first of them is reported,
    /// though it is not always the one that is not acceptable: this is what Boost.Geometry does.
    Turns turns;
};

void writePoint(const Point & point, String & out)
{
    out += '(';
    writeNumberAsStream(point.x, out);
    out += ", ";
    writeNumberAsStream(point.y, out);
    out += ')';
}

void writeSegmentId(const SegmentId & seg_id, bool is_multi, String & out)
{
    /// Only the polygons of a multi-polygon are numbered.
    out += '{';
    out += std::to_string(seg_id.source_index);
    out += ", ";
    out += std::to_string(is_multi ? seg_id.multi_index : -1);
    out += ", ";
    out += std::to_string(seg_id.ring_index);
    out += ", ";
    out += std::to_string(seg_id.segment_index);
    out += '}';
}

void writeMessage(Failure failure, const FailureDetails & details, bool is_multi, String & message)
{
    message = failureText(failure);
    if (failure == Failure::Spikes)
    {
        message += ". A spike point was found with apex at ";
        writePoint(details.spike, message);
    }
    else if (failure == Failure::SelfIntersections)
    {
        const Turn & turn = details.turns.front();
        message += ". A self-intersection point was found at ";
        writePoint(turn.point, message);
        message += "; method: ";
        message += methodChar(turn.method);
        message += "; operations: ";
        message += operationChar(turn.operations[0].operation);
        message += '/';
        message += operationChar(turn.operations[1].operation);
        message += "; segment IDs {source, multi, ring, segment}: ";
        writeSegmentId(turn.operations[0].seg_id, is_multi, message);
        message += '/';
        writeSegmentId(turn.operations[1].seg_id, is_multi, message);
    }
}


/// The index of the first point after `start` that differs from the point `start`; `size` if there is none.
size_t nextDifferent(const Point * points, size_t size, size_t start)
{
    size_t index = start + 1;
    while (index < size && PointEquals<CS>::apply(points[index], points[start]))
        ++index;
    return index;
}

/// The ring turns back at `current`: the three points are on one line, and `next` is not on the other side
/// of `current` than `previous`.
bool isSpike(const Point & next, const Point & current, const Point & previous)
{
    return Side<CS>::apply(next, current, previous) == 0 && DirectionCode<CS>::apply(next, current, previous) < 1;
}

/// The bits of the absolute value of a number. They are ordered as the absolute values are, the infinity is above
/// all finite numbers, and all NaN are above the infinity: a minimum or a maximum of them is found by a loop
/// that is vectorized, unlike a loop over the numbers themselves.
inline UInt64 magnitudeBits(Float64 value)
{
    return std::bit_cast<UInt64>(std::fabs(value));
}

/** Tells in a cheap pass that no three consecutive points of a ring can make a spike:
  * `Side` is certainly not zero for each of them, which also means that no two of the three points are equal.
  * `magnitude` is the largest absolute value of a coordinate, or 1; the ring has at least four points.
  *
  * `Side` answers zero if two of the points are equal within the tolerance, or if the determinant, as it calculates it
  * (in the floating point, from the differences with one of the three points), is not above the machine epsilon
  * multiplied by the largest of these differences and of 1. Let `e` be the largest difference of a coordinate
  * of two consecutive points of the ring. Then:
  * - a determinant of three consecutive points calculated in the floating point, from the differences with any of them,
  *   differs from the exact one by less than `17 * epsilon * e^2`: the differences are at most `2 * e`;
  * - if two of the points are equal within the tolerance, the exact determinant is at most `4 * epsilon * magnitude * e`.
  * So if `Side` is zero, the determinant calculated here is below `epsilon * (34 * e^2 + 4 * magnitude * e + 2 * e + 1)`.
  * The bound taken is several times larger (it is the one of `SideFilter<Cartesian>` for the largest possible
  * differences). If the smallest of the determinants is above it, there are no spikes at all points but the first one.
  *
  * This does not hold if the products of the differences overflow: the answer is "no" for such coordinates.
  */
bool cornersAreCertain(PointsView ring, Float64 magnitude)
{
    /// The products of two differences of coordinates up to this do not overflow.
    constexpr Float64 max_magnitude = 0x1p500;
    if (magnitude > max_magnitude)
        return false;

    const size_t size = ring.size();
    const Point * points = ring.data();

    UInt64 min_determinant_bits = std::numeric_limits<UInt64>::max();
    for (size_t i = 1; i + 1 < size; ++i)
    {
        const Float64 determinant
            = (points[i].x - points[i - 1].x) * (points[i + 1].y - points[i].y) - (points[i].y - points[i - 1].y) * (points[i + 1].x - points[i].x);
        min_determinant_bits = std::min(min_determinant_bits, magnitudeBits(determinant));
    }
    const Float64 min_determinant = std::bit_cast<Float64>(min_determinant_bits);

    auto bound = [&](Float64 max_edge)
    {
        const Float64 difference = 4 * max_edge;
        return std::numeric_limits<Float64>::epsilon() * (difference * (16 * difference + 4 * magnitude + 2) + 2);
    };

    /// No edge is longer than two magnitudes: usually this is enough, and the edges do not have to be looked at.
    if (min_determinant > bound(2 * magnitude))
        return true;

    UInt64 max_edge_bits = 0;
    for (size_t i = 1; i < size; ++i)
    {
        max_edge_bits = std::max(max_edge_bits, magnitudeBits(points[i].x - points[i - 1].x));
        max_edge_bits = std::max(max_edge_bits, magnitudeBits(points[i].y - points[i - 1].y));
    }
    return min_determinant > bound(std::bit_cast<Float64>(max_edge_bits));
}

/// The checks of one ring that need nothing but its points, except its direction.
Failure checkRingPoints(PointsView ring, FailureDetails & details)
{
    const size_t size = ring.size();
    const Point * points = ring.data();

    UInt64 max_coordinate_bits = 0;
    for (size_t i = 0; i < size; ++i)
    {
        max_coordinate_bits = std::max(max_coordinate_bits, magnitudeBits(points[i].x));
        max_coordinate_bits = std::max(max_coordinate_bits, magnitudeBits(points[i].y));
    }
    if (max_coordinate_bits >= magnitudeBits(std::numeric_limits<Float64>::infinity()))
        return Failure::InvalidCoordinate;

    if (size < 4)
        return Failure::FewPoints;

    const Float64 magnitude = std::max(std::bit_cast<Float64>(max_coordinate_bits), 1.0);

    /// Most rings have a proper angle at every point: then every point differs from the previous one,
    /// and the angles at all points but the first one do not have to be looked at one by one.
    const bool certain = cornersAreCertain(ring, magnitude);

    if (!certain)
    {
        /// The points are counted in runs: a run is a point and the points after it that are equal to it
        /// (to the first point of the run, not to each other: the equality has a tolerance and is not transitive).
        /// The spikes are looked for between the first points of the runs as well.
        size_t run_count = 0;
        for (size_t start = 0; start != size && run_count <= 4; start = nextDifferent(points, size, start))
            ++run_count;
        if (run_count < 4)
            return Failure::WrongTopologicalDimension;
    }

    if (!PointEquals<CS>::apply(points[0], points[size - 1]))
        return Failure::NotClosed;

    /// The angles at all points but the first one, in the order of the points.
    if (!certain)
    {
        size_t previous = 0;
        size_t current = nextDifferent(points, size, 0);
        while (current != size)
        {
            /// If the next point makes a proper angle with the two before it, the three points are different,
            /// so it is the first point of the next run.
            size_t next = current + 1;
            if (next == size || SideFilter<CS>::certainSide(points[next], points[current], points[previous], magnitude) == 0)
            {
                next = nextDifferent(points, size, current);
                if (next == size)
                    break;

                if (isSpike(points[next], points[current], points[previous]))
                {
                    details.spike = points[current];
                    return Failure::Spikes;
                }
            }
            previous = current;
            current = next;
        }
    }

    /// The angle at the first point: between the last point that differs from the last one, and the first point
    /// that differs from the first one.
    size_t last_different = size - 1;
    size_t first_different = 1;
    if (!certain)
    {
        while (last_different > 0 && PointEquals<CS>::apply(points[last_different - 1], points[size - 1]))
            --last_different;

        /// All points are equal to the last one, though not to each other. It can be only for a ring that is
        /// a few machine epsilons wide. Boost.Geometry reads a point before the beginning of the ring then;
        /// such a ring is taken as a spike.
        if (last_different == 0)
        {
            details.spike = points[0];
            return Failure::Spikes;
        }

        first_different = nextDifferent(points, size, 0);
    }

    const Point & before_first = points[last_different - 1];
    const Point & after_first = points[first_different];
    if (SideFilter<CS>::certainSide(after_first, points[0], before_first, magnitude) == 0 && isSpike(after_first, points[0], before_first))
    {
        details.spike = points[0];
        return Failure::Spikes;
    }

    return Failure::None;
}

/// The area of the ring read backwards, calculated as `ringArea` does it for the reversed sequence of points.
Float64 reversedRingArea(PointsView ring)
{
    const size_t size = ring.size();
    if (size < 4)
        return 0;

    const Point * points = ring.data();
    Float64 sum = 0;
    for (size_t i = size - 1; i > 0; --i)
        sum += (points[i].x + points[i - 1].x) * (points[i].y - points[i - 1].y);
    return sum / 2;
}

/// The direction of a ring is told by the sign of its area. If the exterior rings must be counterclockwise,
/// the area is calculated over the points in reverse order, and must have the sign of a clockwise ring:
/// its rounding, and so the sign of a tiny area, can differ from the ones of the area in direct order.
bool isProperlyOriented(PointsView ring, bool is_interior, RingOrder order)
{
    const Float64 ring_area = order == RingOrder::Clockwise ? ringArea<CS>(ring) : reversedRingArea(ring);
    return is_interior ? ring_area < 0 : ring_area > 0;
}


/// Tells which turns of a geometry with itself a valid geometry can have.
struct AcceptableTurns
{
    GeometryType type;
    /// What both operations of a turn are where two rings of a polygon touch, and where two polygons touch:
    /// they depend on the direction of the rings.
    Operation polygon_operation;
    Operation multi_polygon_operation;

    AcceptableTurns(GeometryType type_, RingOrder order)
        : type(type_)
        , polygon_operation(order == RingOrder::Clockwise ? Operation::Intersection : Operation::Union)
        , multi_polygon_operation(order == RingOrder::Clockwise ? Operation::Union : Operation::Intersection)
    {
    }

    [[nodiscard]] static bool isTouch(const Turn & turn, Operation operation)
    {
        return (turn.method == TurnMethod::Touch || turn.method == TurnMethod::TouchInterior) && turn.both(operation);
    }

    [[nodiscard]] bool isAcceptable(const Turn & turn) const
    {
        /// A ring must not meet itself at all.
        if (type == GeometryType::Ring)
            return false;

        const SegmentId & id0 = turn.operations[0].seg_id;
        const SegmentId & id1 = turn.operations[1].seg_id;

        if (type == GeometryType::Polygon || id0.multi_index == id1.multi_index)
            return id0.ring_index != id1.ring_index && isTouch(turn, polygon_operation);

        if (isTouch(turn, multi_polygon_operation))
            return true;

        /// Two polygons can also touch in other ways, as long as their boundaries do not cross.
        return (turn.method == TurnMethod::Touch || turn.method == TurnMethod::TouchInterior) && turn.touch_only;
    }

    /// The callback of the search of turns: stops it at the first turn that is not acceptable.
    [[nodiscard]] bool operator()(const Turns & turns, size_t first_new_turn) const
    {
        for (size_t i = first_new_turn; i < turns.size(); ++i)
            if (!isAcceptable(turns[i]))
                return true;
        return false;
    }
};


/** Calls `visitor(i, j)` for pairs of boxes: at least for every pair of boxes that have common points.
  * It returns false to stop.
  *
  * The pairs are the ones that the `partition` of Boost.Geometry visits: the space is divided in halves recursively,
  * and when few boxes are left in a part, all their pairs are visited, also the pairs of boxes that are apart.
  * Boost.Geometry relates the geometries of every visited pair, and for geometries that are apart only
  * by a few machine epsilons the relation is decided by the tolerances of the comparisons,
  * so the set of visited pairs has to be the same.
  */
template <typename Visitor>
class BoxPartition
{
public:
    BoxPartition(const Vector<Box> & boxes_, Visitor & visitor_)
        : boxes(boxes_)
        , visitor(visitor_)
    {
    }

    bool apply()
    {
        const size_t count = boxes.size();
        if (count <= min_elements)
        {
            for (size_t i = 0; i < count; ++i)
                for (size_t j = i + 1; j < count; ++j)
                    if (!visitor(i, j))
                        return false;
            return true;
        }

        Indexes all(count);
        Box total = inverseBox();
        for (size_t i = 0; i < count; ++i)
        {
            all[i] = static_cast<UInt32>(i);
            expand(total, boxes[i]);
        }
        return oneRange(0, total, all, 0);
    }

private:
    using Indexes = Vector<UInt32>;

    /// Parts with less boxes than this are not divided further.
    static constexpr size_t min_elements = 16;
    static constexpr size_t max_level = 100;

    const Vector<Box> & boxes;
    Visitor & visitor;

    static bool disjoint(const Box & a, const Box & b)
    {
        return a.max_corner.x < b.min_corner.x || a.min_corner.x > b.max_corner.x
            || a.max_corner.y < b.min_corner.y || a.min_corner.y > b.max_corner.y;
    }

    static void divideBox(size_t dimension, const Box & box, Box & lower_box, Box & upper_box)
    {
        lower_box = box;
        upper_box = box;
        if (dimension == 0)
        {
            const Float64 mid = (box.min_corner.x + box.max_corner.x) / 2;
            lower_box.max_corner.x = mid;
            upper_box.min_corner.x = mid;
        }
        else
        {
            const Float64 mid = (box.min_corner.y + box.max_corner.y) / 2;
            lower_box.max_corner.y = mid;
            upper_box.min_corner.y = mid;
        }
    }

    /// The boxes that reach into both halves are `exceeding`.
    void divide(const Box & lower_box, const Box & upper_box, const Indexes & input, Indexes & lower, Indexes & upper, Indexes & exceeding) const
    {
        for (const UInt32 index : input)
        {
            const bool lower_overlapping = !disjoint(boxes[index], lower_box);
            const bool upper_overlapping = !disjoint(boxes[index], upper_box);
            if (lower_overlapping && upper_overlapping)
                exceeding.push_back(index);
            else if (lower_overlapping)
                lower.push_back(index);
            else if (upper_overlapping)
                upper.push_back(index);
        }
    }

    [[nodiscard]] Box boxOf(const Indexes & input, Box box = inverseBox()) const
    {
        for (const UInt32 index : input)
            expand(box, boxes[index]);
        return box;
    }

    static bool recurseOk(size_t level, const Indexes & input) { return input.size() >= min_elements && level < max_level; }
    static bool recurseOk(size_t level, const Indexes & input1, const Indexes & input2)
    {
        return input1.size() >= min_elements && recurseOk(level, input2);
    }
    static bool recurseOk(size_t level, const Indexes & input1, const Indexes & input2, const Indexes & input3)
    {
        return input1.size() >= min_elements && recurseOk(level, input2, input3);
    }

    bool handleOne(const Indexes & input)
    {
        for (size_t i = 0; i < input.size(); ++i)
            for (size_t j = i + 1; j < input.size(); ++j)
                if (!visitor(input[i], input[j]))
                    return false;
        return true;
    }

    bool handleTwo(const Indexes & input1, const Indexes & input2)
    {
        for (const UInt32 index1 : input1)
            for (const UInt32 index2 : input2)
                if (!visitor(index1, index2))
                    return false;
        return true;
    }

    bool nextLevelOne(size_t dimension, const Box & box, const Indexes & input, size_t level)
    {
        if (recurseOk(level, input))
            return oneRange(1 - dimension, box, input, level + 1);
        return handleOne(input);
    }

    bool nextLevelTwo(size_t dimension, const Box & box, const Indexes & input1, const Indexes & input2, size_t level)
    {
        if (recurseOk(level, input1, input2))
            return twoRanges(1 - dimension, box, input1, input2, level + 1);
        return handleTwo(input1, input2);
    }

    /// The pairs inside one set of boxes.
    bool oneRange(size_t dimension, const Box & box, const Indexes & input, size_t level)
    {
        Box lower_box;
        Box upper_box;
        divideBox(dimension, box, lower_box, upper_box);

        Indexes lower;
        Indexes upper;
        Indexes exceeding;
        divide(lower_box, upper_box, input, lower, upper, exceeding);

        if (!exceeding.empty())
        {
            /// The boxes in both halves are paired with each other and with each half; the halves are not paired.
            const Box exceeding_box = boxOf(exceeding);
            if (!nextLevelOne(dimension, exceeding_box, exceeding, level)
                || !nextLevelTwo(dimension, exceeding_box, exceeding, lower, level)
                || !nextLevelTwo(dimension, exceeding_box, exceeding, upper, level))
                return false;
        }

        return nextLevelOne(dimension, lower_box, lower, level) && nextLevelOne(dimension, upper_box, upper, level);
    }

    /// The pairs of a box of the first set and a box of the second one.
    bool twoRanges(size_t dimension, const Box & box, const Indexes & input1, const Indexes & input2, size_t level)
    {
        Box lower_box;
        Box upper_box;
        divideBox(dimension, box, lower_box, upper_box);

        Indexes lower1;
        Indexes upper1;
        Indexes exceeding1;
        Indexes lower2;
        Indexes upper2;
        Indexes exceeding2;
        divide(lower_box, upper_box, input1, lower1, upper1, exceeding1);
        divide(lower_box, upper_box, input2, lower2, upper2, exceeding2);

        const size_t next_dimension = 1 - dimension;

        if (!exceeding1.empty())
        {
            if (recurseOk(level, exceeding1, exceeding2))
            {
                const Box exceeding_box = boxOf(exceeding2, boxOf(exceeding1));
                if (!twoRanges(next_dimension, exceeding_box, exceeding1, exceeding2, level + 1))
                    return false;
            }
            else if (!handleTwo(exceeding1, exceeding2))
                return false;

            if (recurseOk(level, lower2, upper2, exceeding1))
            {
                const Box exceeding_box = boxOf(exceeding1);
                if (!twoRanges(next_dimension, exceeding_box, exceeding1, lower2, level + 1)
                    || !twoRanges(next_dimension, exceeding_box, exceeding1, upper2, level + 1))
                    return false;
            }
            else if (!handleTwo(exceeding1, lower2) || !handleTwo(exceeding1, upper2))
                return false;
        }

        if (!exceeding2.empty())
        {
            if (recurseOk(level, lower1, upper1, exceeding2))
            {
                const Box exceeding_box = boxOf(exceeding2);
                if (!twoRanges(next_dimension, exceeding_box, lower1, exceeding2, level + 1)
                    || !twoRanges(next_dimension, exceeding_box, upper1, exceeding2, level + 1))
                    return false;
            }
            else if (!handleTwo(lower1, exceeding2) || !handleTwo(upper1, exceeding2))
                return false;
        }

        if (recurseOk(level, lower1, lower2))
        {
            if (!twoRanges(next_dimension, lower_box, lower1, lower2, level + 1))
                return false;
        }
        else if (!handleTwo(lower1, lower2))
            return false;

        if (recurseOk(level, upper1, upper2))
        {
            if (!twoRanges(next_dimension, upper_box, upper1, upper2, level + 1))
                return false;
        }
        else if (!handleTwo(upper1, upper2))
            return false;

        return true;
    }
};


/// A ring or a polygon that is related with the other ones.
struct RelatedItem
{
    /// The rings, as parts of the geometry: one ring, or the rings of a polygon.
    size_t first_part = 0;
    size_t part_count = 0;
    /// The box of all its points.
    Box bounds;
    /// The largest absolute value of a coordinate, or 1.
    Float64 magnitude = 1;
    /// The relation with an item that is far enough does not have to be calculated, see `certainlyApart`.
    bool can_be_skipped = false;

    /// `exterior` is its ring, or the exterior ring if it is a polygon.
    void setBounds(const Box & bounds_, PointsView exterior)
    {
        bounds = bounds_;
        magnitude = std::max(
            {std::fabs(bounds.min_corner.x), std::fabs(bounds.max_corner.x), std::fabs(bounds.min_corner.y), std::fabs(bounds.max_corner.y), 1.0});
        can_be_skipped = magnitude < max_magnitude && exterior.front().x == exterior.back().x && exterior.front().y == exterior.back().y;
    }

    /// The products of two differences of coordinates below this do not overflow.
    static constexpr Float64 max_magnitude = 0x1p500;
};

/** The two items are so far apart that their relation is known without calculating it:
  * no common inner points, as Boost.Geometry finds for them as well.
  *
  * The boxes of the items must be apart in one of the dimensions by a margin that is far above every tolerance
  * of the comparisons (by `2^-36` of the largest coordinate, while the tolerances are up to 2000 machine epsilons). Then:
  * - no segments of the two items are compared: the search for turns looks only at the parts of the boundaries
  *   whose boxes, enlarged by the tolerance, have common points;
  * - without turns, the relation is decided by the positions of the first points of the rings of one item relative
  *   to the other item. Such a point is beyond the box of the other item, and the winding number of the exterior ring
  *   of the other item around it is found to be zero: every segment that passes the vertical line of the point
  *   is at least by the margin above or below it, so the side of the point is calculated with the right sign
  *   (or as "on the segment", which is not inside either), and the contributions of the segments cancel out.
  *   The cancellation needs the ring to end exactly at its first point; `can_be_skipped` tells that.
  * The margin is not enough for coordinates that are so large that the products of their differences overflow:
  * items with such coordinates are not skipped either.
  */
bool certainlyApart(const RelatedItem & a, const RelatedItem & b)
{
    if (!a.can_be_skipped || !b.can_be_skipped)
        return false;

    const Float64 margin = 0x1p-36 * std::max(a.magnitude, b.magnitude);

    return b.bounds.min_corner.x - a.bounds.max_corner.x > margin || a.bounds.min_corner.x - b.bounds.max_corner.x > margin
        || b.bounds.min_corner.y - a.bounds.max_corner.y > margin || a.bounds.min_corner.y - b.bounds.max_corner.y > margin;
}


/** Tells whether one of the points is outside the ring (not inside and not on its boundary), with the answers
  * of `PointInRing` for every point, but without reading the whole ring for every point.
  *
  * The position of a point is the winding number of the ring around it: a sum over the segments of the ring,
  * where a segment counts only if it reaches the vertical line of the point: if the `x` of the point is in the range
  * of the `x` of the segment, within the tolerance. So the sequence of only these segments, in their order,
  * gives the same answer. (Where the sequence skips a part of the ring, it gets a segment between two points
  * that are on the same side of the vertical line and beyond the tolerance, which does not count either;
  * a point that is repeated does not change the answer.)
  *
  * The ring is cut into chains of segments along which `x` does not decrease, or does not increase:
  * the segments of a chain that reach a vertical line are consecutive and are found by a binary search.
  * The points are taken in the order of `x`, and the chains that reach the vertical line of the current point
  * are kept in a list as the line moves.
  */
class PointsOutsideRing
{
public:
    static bool any(PointsView ring, const Vector<Point> & points)
    {
        /// For a few points the preparation costs more than it saves.
        if (points.size() < min_points_to_prepare)
        {
            for (const Point & point : points)
                if (PointInRing<CS>::apply(point, ring) < 0)
                    return true;
            return false;
        }

        return PointsOutsideRing(ring).anyOf(points);
    }

private:
    static constexpr size_t min_points_to_prepare = 8;

    struct Chain
    {
        /// The points from `begin` to `end`, both included.
        UInt32 begin;
        UInt32 end;
        bool increasing;
        Float64 min_x;
        Float64 max_x;
    };

    PointsView ring;
    Vector<Chain> chains;

    explicit PointsOutsideRing(PointsView ring_)
        : ring(ring_)
    {
        const Point * data = ring.data();
        const size_t size = ring.size();
        size_t begin = 0;
        while (begin + 1 < size)
        {
            /// Segments along which `x` does not change go with either direction.
            int direction = 0;
            size_t end = begin + 1;
            for (; end < size; ++end)
            {
                const int step = (data[end].x > data[end - 1].x) - (data[end].x < data[end - 1].x);
                if (step != 0)
                {
                    if (direction == 0)
                        direction = step;
                    else if (step != direction)
                        break;
                }
            }

            Chain & chain = chains.emplace_back();
            chain.begin = static_cast<UInt32>(begin);
            chain.end = static_cast<UInt32>(end - 1);
            chain.increasing = direction >= 0;
            chain.min_x = chain.increasing ? data[begin].x : data[end - 1].x;
            chain.max_x = chain.increasing ? data[end - 1].x : data[begin].x;
            begin = end - 1;
        }
    }

    /// Appends the points of the chain from the last one before the range of `x` to the first one after it:
    /// the segments between them are the segments of the chain that reach the range.
    /// The range and the range of the chain have common points.
    void appendSegmentsInRange(const Chain & chain, Float64 lower, Float64 upper, Vector<Point> & out) const
    {
        const Point * first = ring.data() + chain.begin;
        const Point * last = ring.data() + chain.end;
        const Point * from = nullptr;
        const Point * to = nullptr;
        if (chain.increasing)
        {
            from = std::partition_point(first + 1, last + 1, [&](const Point & point) { return point.x < lower; });
            to = std::partition_point(from, last + 1, [&](const Point & point) { return point.x <= upper; });
        }
        else
        {
            from = std::partition_point(first + 1, last + 1, [&](const Point & point) { return point.x > upper; });
            to = std::partition_point(from, last + 1, [&](const Point & point) { return point.x >= lower; });
        }
        out.insert(out.end(), from - 1, std::min(to, last) + 1);
    }

    [[nodiscard]] bool anyOf(const Vector<Point> & points) const
    {
        /// The coordinates are finite, so the orders are total.
        Vector<UInt32> points_order(points.size());
        for (size_t i = 0; i < points.size(); ++i)
            points_order[i] = static_cast<UInt32>(i);
        std::sort(points_order.begin(), points_order.end(), [&](UInt32 left, UInt32 right) { return points[left].x < points[right].x; });

        Vector<UInt32> chains_order(chains.size());
        for (size_t i = 0; i < chains.size(); ++i)
            chains_order[i] = static_cast<UInt32>(i);
        std::sort(chains_order.begin(), chains_order.end(), [&](UInt32 left, UInt32 right) { return chains[left].min_x < chains[right].min_x; });

        /// The chains that can reach the vertical line of the current point, and the ones that do.
        Vector<UInt32> active;
        Vector<UInt32> reaching;
        Vector<Point> segments;
        size_t next_chain = 0;

        for (const UInt32 point_index : points_order)
        {
            const Point & point = points[point_index];

            /// The segments that count are the ones that reach `band`. A chain is taken into the list and dropped
            /// from it by a range twice as wide: the bounds are rounded, so the bounds of the next point can be
            /// a little before the bounds of this one, and a chain that is dropped must not be needed again.
            const auto band = PointInRing<CS>::probe(point);
            const Float64 reach = 16 * std::numeric_limits<Float64>::epsilon() * std::max(std::fabs(point.x), 1.0);
            const Float64 low = point.x - reach;
            const Float64 high = point.x + reach;

            while (next_chain < chains_order.size() && chains[chains_order[next_chain]].min_x <= high)
            {
                active.push_back(chains_order[next_chain]);
                ++next_chain;
            }

            reaching.clear();
            for (size_t i = 0; i < active.size();)
            {
                const Chain & chain = chains[active[i]];
                if (chain.max_x < low)
                {
                    active[i] = active.back();
                    active.pop_back();
                    continue;
                }
                if (chain.max_x >= band.lower && chain.min_x <= band.upper)
                    reaching.push_back(active[i]);
                ++i;
            }

            /// In the order of the ring.
            std::sort(reaching.begin(), reaching.end());

            segments.clear();
            for (const UInt32 chain_index : reaching)
                appendSegmentsInRange(chains[chain_index], band.lower, band.upper, segments);

            /// No segments count: the point is outside. (A ring of less than four points has no inside as well.)
            if (segments.empty() || ring.size() < 4)
                return true;

            if (PointInRing<CS>::applyToLine(point, PointsView(segments.data(), segments.size())) < 0)
                return true;
        }

        return false;
    }
};


/** The graph that tells whether the interior of a polygon is connected. Its vertices are the rings of the polygon
  * and the points where two rings touch; a ring is connected with the points where it touches other rings.
  * The rings that touch each other cut the interior in parts if and only if the graph has a cycle:
  * for example, two rings that touch in two points, or three rings that touch each other in three different points.
  *
  * Points that are equal within the tolerance are one vertex. The equality is not transitive, so which points are
  * joined depends on the order in which they are added and on the container: it is the same ordered set
  * with the same order of insertions as in Boost.Geometry.
  */
class ComplementGraph
{
public:
    explicit ComplementGraph(size_t ring_count_)
        : ring_count(ring_count_)
    {
    }

    /// Two rings of the polygon touch at the point. The rings are numbered from 0: it is the exterior one.
    void addTurn(size_t ring1, size_t ring2, const Point & point)
    {
        vertices.insert(Vertex{ring1, nullptr});
        vertices.insert(Vertex{ring2, nullptr});
        const auto [it, inserted] = vertices.insert(Vertex{ring_count + point_count, &point});
        if (inserted)
            ++point_count;

        edges.emplace_back(static_cast<UInt32>(ring1), static_cast<UInt32>(it->id));
        edges.emplace_back(static_cast<UInt32>(ring2), static_cast<UInt32>(it->id));
    }

    [[nodiscard]] bool hasCycles()
    {
        std::sort(edges.begin(), edges.end());
        edges.erase(std::unique(edges.begin(), edges.end()), edges.end());

        /// An edge between two vertices that are connected already closes a cycle.
        Vector<UInt32> parents(ring_count + point_count);
        for (size_t i = 0; i < parents.size(); ++i)
            parents[i] = static_cast<UInt32>(i);

        auto find = [&](UInt32 vertex)
        {
            while (parents[vertex] != vertex)
            {
                parents[vertex] = parents[parents[vertex]];
                vertex = parents[vertex];
            }
            return vertex;
        };

        for (const auto & [ring, point] : edges)
        {
            const UInt32 root1 = find(ring);
            const UInt32 root2 = find(point);
            if (root1 == root2)
                return true;
            parents[root1] = root2;
        }
        return false;
    }

private:
    struct Vertex
    {
        size_t id;
        /// Null for a ring.
        const Point * point;

        bool operator<(const Vertex & other) const
        {
            if (point && other.point)
            {
                /// By the coordinates, where the coordinates that are equal within the tolerance do not decide.
                if (!Math::equals(point->x, other.point->x))
                    return point->x < other.point->x;
                if (!Math::equals(point->y, other.point->y))
                    return point->y < other.point->y;
                return false;
            }
            if (!point && !other.point)
                return id < other.id;
            return !point;
        }
    };

    size_t ring_count;
    size_t point_count = 0;
    std::set<Vertex> vertices;
    Vector<std::pair<UInt32, UInt32>> edges;
};


class Checker
{
public:
    Checker(const GeometryView & geometry_, RingOrder order_)
        : geometry(geometry_)
        , order(order_)
    {
    }

    Failure check(FailureDetails & details)
    {
        const std::span<const Part> parts = geometry.parts;

        if (geometry.type == GeometryType::Ring)
        {
            if (parts.size() > 1)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "A ring cannot have {} parts", parts.size());
            return checkRing(parts.empty() ? PointsView() : parts[0].points(), details);
        }

        if (geometry.type == GeometryType::Polygon)
        {
            for (size_t i = 1; i < parts.size(); ++i)
                if (parts[i].starts_polygon)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "A polygon cannot have two exterior rings");

            /// A polygon without rings is a polygon with an empty exterior ring.
            if (parts.empty())
                return Failure::FewPoints;
        }
        else if (geometry.type == GeometryType::MultiPolygon)
        {
            /// A multi-polygon without polygons is valid.
            if (parts.empty())
                return Failure::None;
            if (!parts[0].starts_polygon)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "A multi-polygon cannot start with an interior ring");
        }
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The validity is checked only for rings, polygons and multi-polygons");

        for (size_t i = 0; i < parts.size(); ++i)
        {
            const PointsView ring = parts[i].points();
            const bool is_interior = i != 0 && !parts[i].starts_polygon;
            if (const Failure failure = checkRingPoints(ring, details); failure != Failure::None)
                return failure;
            if (!isProperlyOriented(ring, is_interior, order))
                return Failure::WrongOrientation;
        }

        /// The turns of the geometry with itself, up to the first one that is not acceptable.
        const ArealGeometry areal(geometry);
        if (!findTurns(areal, details.turns))
            return Failure::SelfIntersections;

        return checkPolygons(areal, details.turns);
    }

private:
    const GeometryView & geometry;
    RingOrder order;

    [[nodiscard]] Failure checkRing(PointsView ring, FailureDetails & details) const
    {
        if (const Failure failure = checkRingPoints(ring, details); failure != Failure::None)
            return failure;

        const ArealGeometry areal(geometry);
        if (!findTurns(areal, details.turns))
            return Failure::SelfIntersections;

        return isProperlyOriented(ring, false, order) ? Failure::None : Failure::WrongOrientation;
    }

    /// Returns false if a turn that is not acceptable is found.
    [[nodiscard]] bool findTurns(const ArealGeometry & areal, Turns & turns) const
    {
        /// The rings are read as they are, in both directions of the exterior rings: only the acceptable operations differ.
        AcceptableTurns acceptable(geometry.type, order);
        return getSelfTurns<CS>(areal, false, 0, true, turn_policy_null, TurnInterrupt::of(acceptable), turns);
    }

    /// The checks of the relations between the rings, when all turns are acceptable.
    [[nodiscard]] Failure checkPolygons(const ArealGeometry & areal, const Turns & turns) const
    {
        const size_t polygon_count = areal.polygonCount();
        const size_t ring_count = areal.ringCount();

        /// Without interior rings there is nothing to check inside a polygon (and no turns inside it: they are not acceptable).
        if (ring_count > polygon_count)
        {
            /// The turns of every polygon: the ones between two of its rings, in the order they were found.
            Vector<UInt32> polygon_turns;
            Vector<size_t> polygon_turns_end;
            if (!turns.empty())
            {
                polygon_turns_end.resize(polygon_count, 0);
                for (const Turn & turn : turns)
                    if (turn.operations[0].seg_id.multi_index == turn.operations[1].seg_id.multi_index)
                        ++polygon_turns_end[turn.operations[0].seg_id.multi_index];

                size_t total = 0;
                for (size_t & end : polygon_turns_end)
                {
                    /// For now it is the beginning.
                    const size_t count = end;
                    end = total;
                    total += count;
                }

                polygon_turns.resize(total);
                for (size_t i = 0; i < turns.size(); ++i)
                    if (turns[i].operations[0].seg_id.multi_index == turns[i].operations[1].seg_id.multi_index)
                    {
                        size_t & end = polygon_turns_end[turns[i].operations[0].seg_id.multi_index];
                        polygon_turns[end] = static_cast<UInt32>(i);
                        ++end;
                    }
            }

            auto turns_of_polygon = [&](size_t polygon)
            {
                if (polygon_turns.empty())
                    return std::span<const UInt32>();
                const size_t begin = polygon == 0 ? 0 : polygon_turns_end[polygon - 1];
                return std::span<const UInt32>(polygon_turns.data() + begin, polygon_turns_end[polygon] - begin);
            };

            /// For every ring: `touches_exterior` if it has a turn with the exterior ring of its polygon,
            /// `has_turns` if it has a turn with a ring of its polygon.
            Vector<UInt8> ring_flags(ring_count, 0);

            for (size_t polygon = 0; polygon < polygon_count; ++polygon)
                if (const Failure failure = checkHoles(areal, polygon, turns, turns_of_polygon(polygon), ring_flags); failure != Failure::None)
                    return failure;

            for (size_t polygon = 0; polygon < polygon_count; ++polygon)
                if (!isInteriorConnected(areal, polygon, turns, turns_of_polygon(polygon)))
                    return Failure::DisconnectedInterior;
        }

        if (geometry.type == GeometryType::MultiPolygon && polygonsIntersect(areal, turns))
            return Failure::IntersectingInteriors;

        return Failure::None;
    }

    static constexpr UInt8 touches_exterior = 1;
    static constexpr UInt8 has_turns = 2;

    /// The interior rings of a polygon are inside its exterior ring, and no two of them have common inner points.
    [[nodiscard]] Failure checkHoles(
        const ArealGeometry & areal, size_t polygon, const Turns & turns, std::span<const UInt32> turn_indexes, Vector<UInt8> & ring_flags) const
    {
        const size_t hole_count = areal.interiorRingCount(static_cast<Int32>(polygon));
        if (hole_count == 0)
            return Failure::None;

        const size_t exterior_position = static_cast<size_t>(areal.ringPosition(static_cast<Int32>(polygon), -1));

        for (const UInt32 turn_index : turn_indexes)
        {
            const Int32 ring0 = turns[turn_index].operations[0].seg_id.ring_index;
            const Int32 ring1 = turns[turn_index].operations[1].seg_id.ring_index;
            const size_t position0 = exterior_position + static_cast<size_t>(ring0 + 1);
            const size_t position1 = exterior_position + static_cast<size_t>(ring1 + 1);
            if (ring0 == -1)
                ring_flags[position1] |= touches_exterior;
            else if (ring1 == -1)
                ring_flags[position0] |= touches_exterior;
            ring_flags[position0] |= has_turns;
            ring_flags[position1] |= has_turns;
        }

        /// A ring that does not touch the exterior ring is inside or outside of it as a whole: its first point tells.
        /// A ring that touches it is on one side of it as well (the turns are acceptable), and the side is told
        /// by the turns: they would not be acceptable if the ring were outside.
        const PointsView exterior = areal.ring(exterior_position).points;
        Vector<Point> first_points;
        first_points.reserve(hole_count);
        for (size_t i = 0; i < hole_count; ++i)
        {
            const size_t position = exterior_position + 1 + i;
            if (!(ring_flags[position] & touches_exterior))
                first_points.push_back(areal.ring(position).points[0]);
        }
        if (PointsOutsideRing::any(exterior, first_points))
            return Failure::InteriorRingsOutside;

        /// The rings without turns are related with each other. (The rings with turns only touch the other rings.)
        Vector<RelatedItem> items;
        Vector<Box> boxes;
        for (size_t i = 0; i < hole_count; ++i)
        {
            const size_t position = exterior_position + 1 + i;
            if (ring_flags[position] & has_turns)
                continue;

            const PointsView ring = areal.ring(position).points;
            RelatedItem & item = items.emplace_back();
            item.first_part = position;
            item.part_count = 1;
            item.setBounds(envelope(ring), ring);
            boxes.push_back(item.bounds);
        }

        return anyItemsIntersect(items, boxes, GeometryType::Ring) ? Failure::NestedInteriorRings : Failure::None;
    }

    [[nodiscard]] bool isInteriorConnected(
        const ArealGeometry & areal, size_t polygon, const Turns & turns, std::span<const UInt32> turn_indexes) const
    {
        /// Without turns no rings touch. One turn makes no cycle.
        if (turn_indexes.size() < 2)
            return true;

        ComplementGraph graph(areal.interiorRingCount(static_cast<Int32>(polygon)) + 1);
        for (const UInt32 turn_index : turn_indexes)
        {
            const Turn & turn = turns[turn_index];
            /// The exterior ring (its index is -1) is the vertex 0 of the graph, the interior ring `i` is the vertex `i + 1`.
            const Int32 vertex1 = turn.operations[0].seg_id.ring_index + 1;
            const Int32 vertex2 = turn.operations[1].seg_id.ring_index + 1;
            graph.addTurn(static_cast<size_t>(vertex1), static_cast<size_t>(vertex2), turn.point);
        }
        return !graph.hasCycles();
    }

    /// Two polygons of the multi-polygon have common inner points.
    [[nodiscard]] bool polygonsIntersect(const ArealGeometry & areal, const Turns & turns) const
    {
        const size_t polygon_count = areal.polygonCount();
        if (polygon_count < 2)
            return false;

        /// The polygons that have a turn which is not marked as a mere touch are not looked at: neither with each other
        /// nor with the other polygons. (All turns are acceptable here; this is what Boost.Geometry does.)
        Vector<UInt8> has_crossing_turns(polygon_count, 0);
        for (const Turn & turn : turns)
        {
            if (!turn.touch_only)
            {
                has_crossing_turns[turn.operations[0].seg_id.multi_index] = 1;
                has_crossing_turns[turn.operations[1].seg_id.multi_index] = 1;
            }
        }

        Vector<RelatedItem> items;
        Vector<Box> boxes;
        for (size_t polygon = 0; polygon < polygon_count; ++polygon)
        {
            if (has_crossing_turns[polygon])
                continue;

            const size_t exterior_position = static_cast<size_t>(areal.ringPosition(static_cast<Int32>(polygon), -1));
            const size_t hole_count = areal.interiorRingCount(static_cast<Int32>(polygon));
            const PointsView exterior = areal.ring(exterior_position).points;

            RelatedItem & item = items.emplace_back();
            item.first_part = exterior_position;
            item.part_count = 1 + hole_count;

            /// The polygons are paired by the boxes of their exterior rings.
            const Box box = envelope(exterior);
            boxes.push_back(box);

            Box bounds = box;
            for (size_t i = 0; i < hole_count; ++i)
                expand(bounds, envelope(areal.ring(exterior_position + 1 + i).points));
            item.setBounds(bounds, exterior);
        }

        return anyItemsIntersect(items, boxes, GeometryType::Polygon);
    }

    [[nodiscard]] bool anyItemsIntersect(const Vector<RelatedItem> & items, const Vector<Box> & boxes, GeometryType item_type) const
    {
        if (items.size() < 2)
            return false;

        bool found = false;
        auto visitor = [&](size_t index1, size_t index2)
        {
            if (!certainlyApart(items[index1], items[index2]) && itemsIntersect(items[index1], items[index2], item_type))
            {
                found = true;
                return false;
            }
            return true;
        };

        BoxPartition<decltype(visitor)> partition(boxes, visitor);
        partition.apply();
        return found;
    }

    /// The interiors of two rings or of two polygons have common points, or the interior of one of them
    /// has common points with the boundary of the other one.
    [[nodiscard]] bool itemsIntersect(const RelatedItem & a, const RelatedItem & b, GeometryType item_type) const
    {
        const GeometryView view_a{Dimension::Areal, geometry.parts.subspan(a.first_part, a.part_count), item_type};
        const GeometryView view_b{Dimension::Areal, geometry.parts.subspan(b.first_part, b.part_count), item_type};

        /// An interior ring is related as if it were an exterior ring of the other direction.
        const bool reverse = order == RingOrder::Counterclockwise;
        return relateAreal<CS>(view_a, view_b, relate_mask_interiors_intersect, reverse, reverse);
    }
};

}

bool isValid(const GeometryView & geometry, RingOrder order, String * message)
{
    FailureDetails details;
    const Failure failure = Checker(geometry, order).check(details);
    if (message)
        writeMessage(failure, details, geometry.type == GeometryType::MultiPolygon, *message);
    return failure == Failure::None;
}

}

}
