#pragma once

#include <Common/Exception.h>
#include <Common/Geometry/BoxPredicates.h>
#include <Common/Geometry/Envelope.h> // IWYU pragma: keep
#include <Common/Geometry/Math.h> // IWYU pragma: keep
#include <Common/Geometry/PointInGeometry.h>
#include <Common/Geometry/SphericalSegmentEnvelope.h>
#include <Common/Geometry/SphericalTraverseStrategies.h>
#include <Common/Geometry/TraverseStrategies.h> // IWYU pragma: keep
#include <Common/Geometry/Types.h>

#include <base/defines.h>
#include <base/types.h>

#include <algorithm>
#include <cmath>
#include <limits>

/** The pairs of items of two sets (points and segments, points and boxes) that are compared with each other
  * when a common point is looked for, found the way Boost.Geometry finds them (`partition`).
  *
  * The box of all items is divided in halves, in the two dimensions in turns. An item goes to the half that it
  * overlaps, or to the "exceeding" ones if it overlaps both halves, and only items that went the same way are compared:
  * the items of a half with each other and with the exceeding ones. A set of items that is still large is divided again.
  *
  * This is more than a way to save comparisons. Whether an item overlaps a half is found with other rules
  * and tolerances than whether two items have a common point: a point can be equal, within the tolerance, to the end
  * of a segment, and be in the other half than the segment, if the dividing line goes between them.
  * Such a pair is never compared, and the sets are found to have no common point.
  * So the answer depends on which pairs are compared, and the division is repeated here step by step: the same boxes,
  * the same tests, the same thresholds. Only the set of the compared pairs matters to a caller that looks
  * for any pair with a common point, and this set is kept.
  *
  * `Policy` describes the items, which are known by their numbers in the two sets:
  *
  *     void expandFirst(Box & box, UInt32 index) const;            /// makes the box contain an item of the first set
  *     void expandSecond(Box & box, UInt32 index) const;
  *     bool overlapsFirst(const Box & box, UInt32 index) const;    /// an item of the first set is not apart from the box
  *     bool overlapsSecond(const Box & box, UInt32 index) const;
  *     bool visit(UInt32 first, UInt32 second);                    /// compares a pair; true stops the search
  */

namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace Geo::Detail
{

/// The answer of a comparison as a number: several of them are combined with `&` and `|` where the answers are not
/// predictable, and a branch on each of them (which `&&` and `||` can become) would be slow.
constexpr UInt32 flag(bool value)
{
    return value;
}

template <typename Policy>
class PairPartition
{
public:
    explicit PairPartition(Policy & policy_) : policy(policy_) {}

    /// Returns true if the search was stopped by `visit`.
    /// `known_total`: the box of all items, if the caller has it: the box that the expansion by all items of the first
    /// set and then of the second one gives (zeros of the other sign are the same bounds: only their order matters).
    [[nodiscard]] bool run(size_t count1, size_t count2, const Box * known_total = nullptr)
    {
        if (count1 > std::numeric_limits<UInt32>::max() || count2 > std::numeric_limits<UInt32>::max())
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many elements in a geometry: {} and {}", count1, count2);

        /// Sets that are not large on both sides are not divided: every pair is compared.
        if (count1 <= min_elements || count2 <= min_elements)
        {
            for (size_t i = 0; i < count1; ++i)
                for (size_t j = 0; j < count2; ++j)
                    if (policy.visit(static_cast<UInt32>(i), static_cast<UInt32>(j)))
                        return true;
            return false;
        }

        scratch_capacity = std::max(count1, count2) + 1;
        scratch.resize(3 * scratch_capacity);

        indices.resize(count1 + count2);
        for (size_t i = 0; i < count1; ++i)
            indices[i] = static_cast<UInt32>(i);
        for (size_t j = 0; j < count2; ++j)
            indices[count1 + j] = static_cast<UInt32>(j);

        Box total = inverseBox();
        if (known_total)
        {
            total = *known_total;
        }
        else
        {
            expandWith<true>(total, List{0, count1});
            expandWith<false>(total, List{count1, count2});
        }

        /// The box of all items is made as the box of two lists is.
        return divide(total, List{0, count1}, List{count1, count2}, 0, 0, true, false);
    }

private:
    /// A set that has fewer items is not divided further.
    static constexpr size_t min_elements = 16;
    /// The depth of the division, for sets that no division separates.
    static constexpr size_t max_level = 100;

    /// Numbers of items: a range of `indices`. The lists of a step of the division are put after the lists
    /// of the steps above it and are dropped when the step is done, so nothing is allocated per step.
    struct List
    {
        size_t offset = 0;
        size_t size = 0;
    };

    struct Subsets
    {
        List lower;
        List upper;
        List exceeding;
    };

    static bool recurseOk(List list1, List list2, size_t level)
    {
        return list1.size >= min_elements && list2.size >= min_elements && level < max_level;
    }

    static bool recurseOk(List list1, List list2, List list3, size_t level)
    {
        return list1.size >= min_elements && recurseOk(list2, list3, level);
    }

    template <bool is_first>
    [[nodiscard]] ALWAYS_INLINE bool overlaps(const Box & box, UInt32 index) const
    {
        if constexpr (is_first)
            return policy.overlapsFirst(box, index);
        else
            return policy.overlapsSecond(box, index);
    }

    /// The items are distributed by the halves they overlap; an item that overlaps none is left out.
    /// The order of the items is kept in every list: the box of a list can depend on it.
    ///
    /// Where an item goes is not predictable, so nothing here branches on it: the item is written to the ends
    /// of all three lists, and the end of the list it belongs to moves.
    template <bool is_first>
    Subsets divideIntoSubsets(const Box & lower_box, const Box & upper_box, List input)
    {
        UInt32 * lower = scratch.data();
        UInt32 * upper = lower + scratch_capacity;
        UInt32 * exceeding = upper + scratch_capacity;
        size_t lower_size = 0;
        size_t upper_size = 0;
        size_t exceeding_size = 0;

        {
            const UInt32 * items = indices.data() + input.offset;
            for (size_t i = 0; i < input.size; ++i)
            {
                const UInt32 item = items[i];
                const UInt32 lower_overlapping = flag(overlaps<is_first>(lower_box, item));
                const UInt32 upper_overlapping = flag(overlaps<is_first>(upper_box, item));
                lower[lower_size] = item;
                upper[upper_size] = item;
                exceeding[exceeding_size] = item;
                lower_size += lower_overlapping & ~upper_overlapping;
                upper_size += upper_overlapping & ~lower_overlapping;
                exceeding_size += lower_overlapping & upper_overlapping;
            }
        }

        const size_t base = indices.size();
        indices.resize(base + lower_size + upper_size + exceeding_size);
        UInt32 * data = indices.data() + base;
        std::copy_n(lower, lower_size, data);
        std::copy_n(upper, upper_size, data + lower_size);
        std::copy_n(exceeding, exceeding_size, data + lower_size + upper_size);

        return Subsets{List{base, lower_size}, List{base + lower_size, upper_size}, List{base + lower_size + upper_size, exceeding_size}};
    }

    template <bool is_first>
    void expandWith(Box & box, List list) const
    {
        const UInt32 * items = indices.data() + list.offset;
        for (size_t i = 0; i < list.size; ++i)
        {
            if constexpr (is_first)
                policy.expandFirst(box, items[i]);
            else
                policy.expandSecond(box, items[i]);
        }
    }

    /// Every item of one list is compared with every item of the other one.
    bool visitAll(List list1, List list2)
    {
        const UInt32 * items1 = indices.data() + list1.offset;
        const UInt32 * items2 = indices.data() + list2.offset;
        for (size_t i = 0; i < list1.size; ++i)
            for (size_t j = 0; j < list2.size; ++j)
                if (policy.visit(items1[i], items2[j]))
                    return true;
        return false;
    }

    bool nextLevel(const Box & box, List input1, List input2, size_t level, size_t dimension)
    {
        return divide(box, input1, input2, level + 1, 1 - dimension, false, false);
    }

    /// `box_of_input`: the box is the one of exactly these two lists.
    /// `same_as_above`: the step above had this box and these lists, and divided in the other dimension.
    bool divide(const Box & box, List input1, List input2, size_t level, size_t dimension, bool box_of_input, bool same_as_above)
    {
        Box lower_box = box;
        Box upper_box = box;
        if (dimension == 0)
        {
            const Float64 middle = (box.min_corner.x + box.max_corner.x) / 2;
            lower_box.max_corner.x = middle;
            upper_box.min_corner.x = middle;
        }
        else
        {
            const Float64 middle = (box.min_corner.y + box.max_corner.y) / 2;
            lower_box.max_corner.y = middle;
            upper_box.min_corner.y = middle;
        }

        const size_t mark = indices.size();
        const Subsets first = divideIntoSubsets<true>(lower_box, upper_box, input1);
        const Subsets second = divideIntoSubsets<false>(lower_box, upper_box, input2);

        const bool res = visitSubsets(lower_box, upper_box, first, second, input1, input2, level, dimension, box_of_input, same_as_above);
        indices.resize(mark);
        return res;
    }

    bool visitSubsets(
        const Box & lower_box,
        const Box & upper_box,
        const Subsets & first,
        const Subsets & second,
        List input1,
        List input2,
        size_t level,
        size_t dimension,
        bool box_of_input,
        bool same_as_above)
    {
        if (first.exceeding.size != 0)
        {
            if (recurseOk(first.exceeding, second.exceeding, level))
            {
                const bool all_exceeding = first.exceeding.size == input1.size && second.exceeding.size == input2.size;
                if (all_exceeding && box_of_input && same_as_above)
                {
                    /// Nothing was separated in this dimension, nor in the other one by the step above, and the box
                    /// of the next step is the box of the same items again: this box. So the next step is the step above,
                    /// and the two of them repeat each other down to the last level, where every pair is compared.
                    /// (No other pairs are compared on the way: the other lists are empty.)
                    return visitAll(input1, input2);
                }

                Box exceeding_box = inverseBox();
                expandWith<true>(exceeding_box, first.exceeding);
                expandWith<false>(exceeding_box, second.exceeding);
                if (divide(exceeding_box, first.exceeding, second.exceeding, level + 1, 1 - dimension, true, all_exceeding && box_of_input))
                    return true;
            }
            else if (visitAll(first.exceeding, second.exceeding))
            {
                return true;
            }

            if (recurseOk(second.lower, second.upper, first.exceeding, level))
            {
                Box exceeding_box = inverseBox();
                expandWith<true>(exceeding_box, first.exceeding);
                if (nextLevel(exceeding_box, first.exceeding, second.lower, level, dimension)
                    || nextLevel(exceeding_box, first.exceeding, second.upper, level, dimension))
                    return true;
            }
            else if (visitAll(first.exceeding, second.lower) || visitAll(first.exceeding, second.upper))
            {
                return true;
            }
        }

        if (second.exceeding.size != 0)
        {
            if (recurseOk(first.lower, first.upper, second.exceeding, level))
            {
                Box exceeding_box = inverseBox();
                expandWith<false>(exceeding_box, second.exceeding);
                if (nextLevel(exceeding_box, first.lower, second.exceeding, level, dimension)
                    || nextLevel(exceeding_box, first.upper, second.exceeding, level, dimension))
                    return true;
            }
            else if (visitAll(first.lower, second.exceeding) || visitAll(first.upper, second.exceeding))
            {
                return true;
            }
        }

        if (recurseOk(first.lower, second.lower, level))
        {
            if (nextLevel(lower_box, first.lower, second.lower, level, dimension))
                return true;
        }
        else if (visitAll(first.lower, second.lower))
        {
            return true;
        }

        if (recurseOk(first.upper, second.upper, level))
            return nextLevel(upper_box, first.upper, second.upper, level, dimension);
        return visitAll(first.upper, second.upper);
    }

    Policy & policy;
    Vector<UInt32> indices;
    /// The three lists of the list that is being divided, before they are put into `indices`:
    /// each has room for all items and for one more.
    Vector<UInt32> scratch;
    size_t scratch_capacity = 0;
};


/** A segment in the plane as an item of `PairPartition`: its two points, where they are in the geometry
  * (a line of one point is a segment whose ends are that point).
  *
  * Whether the segment overlaps a box is the answer of `disjointSegmentBox`, and most of the time it is known
  * without that test, which is exact but long. The two shortcuts below hold for a box whose bounds are ordered numbers
  * and for coordinates that are not too large, so that no difference of two of them and no product of two differences
  * overflows (the caller sees to that).
  * They rely on what `disjointSegmentBox` does. In each dimension it takes the positions of the two sides of the box
  * relative to the first point, along the direction of the segment (`t_min`, `t_max`), and the length of the segment
  * (`diff`): the segment is apart from the box if `t_min > diff` or `t_max < 0`. If `diff` is zero within one epsilon,
  * positions that are zero within one epsilon are moved away from zero first, to the sides where they belong,
  * and positions of the same sign mean "apart". In the second dimension the same comparisons are made after
  * a multiplication by the length in the first dimension, to compare fractions of the segment.
  *
  * 1. The range of the segment in a dimension, widened by `margin`, does not reach the box in this dimension:
  *    the segment is apart from the box. `margin` is at least 16 epsilons of the largest of the two coordinates
  *    of the segment and 1; here it is taken of the largest coordinate of everything, once for all segments.
  *    If the box is on the far side of the first point, `t_max` is negative exactly (the difference of two different
  *    numbers has their order). If it is on the far side of the second point, `t_min` is the distance from the first
  *    point to a side that is farther than the second point by at least 15 epsilons of the larger coordinate, which is
  *    at least 7 epsilons of the length: more than the rounding of the two differences, so `t_min > diff` as numbers.
  *    Both positions are also farther than 15 epsilons from zero, so nothing is moved if the length is zero, and they
  *    have the same sign. This is the whole proof for the first dimension, where the test returns at once. In the
  *    second dimension the test may go on to the products: there the sign of every product is the sign of the position
  *    (no product underflows: where a length is a factor it is above one epsilon, or the comparison is with a product
  *    of the other sign; and none overflows), and the margin of 7 epsilons outweighs the rounding of the products
  *    the same way, so the positions of the second dimension replace the ones of the first dimension,
  *    and the last comparison (`t_min > diff` or `t_max < 0`) is made with them and says "apart".
  *
  * 2. The first point is in the box: the segment is not apart. The positions of the sides are then on the two sides
  *    of zero in both dimensions (`t_min <= 0 <= t_max`), so no comparison above holds, with or without the products.
  *    The same for the second point, with `t_min <= diff <= t_max` (differences and products of numbers that are
  *    not negative keep the order of their arguments when they are rounded), but for one case: if the segment has no
  *    height within one epsilon and the first point is above or below the box, both positions in the second
  *    dimension have the same sign, which means "apart". So a flat segment is taken by its second point only
  *    if the first point is within the heights of the box.
  */
struct PlaneSegment
{
    const Point * first = nullptr;
    const Point * second = nullptr;

    /// The margin for coordinates whose magnitudes are up to `magnitude`.
    static Float64 margin(Float64 magnitude) { return 16 * std::numeric_limits<Float64>::epsilon() * std::max(magnitude, 1.0); }

    /// Coordinates up to this magnitude are not too large for the shortcuts (the product of two differences of them
    /// is a number), and so are the bounds of a box that is made of such coordinates.
    static constexpr Float64 max_magnitude_for_shortcuts = 1e150;

    /// `!disjointSegmentBox(*first, *second, box)`. `shortcut_margin` is the margin of the shortcuts, if they can
    /// be used (see above); a negative number otherwise.
    /// Which of the shortcuts applies is not predictable, so they are found together, without branches.
    [[nodiscard]] ALWAYS_INLINE bool overlaps(const Box & box, Float64 shortcut_margin) const
    {
        if (shortcut_margin >= 0)
        {
            const Point & a = *first;
            const Point & b = *second;
            const UInt32 apart = flag(std::max(a.x, b.x) < box.min_corner.x - shortcut_margin)
                | flag(std::min(a.x, b.x) > box.max_corner.x + shortcut_margin)
                | flag(std::max(a.y, b.y) < box.min_corner.y - shortcut_margin)
                | flag(std::min(a.y, b.y) > box.max_corner.y + shortcut_margin);

            /// It is `Math::equals(height, 0.0)` for the height that `disjointSegmentBox` finds.
            const UInt32 flat = flag(std::fabs(b.y - a.y) <= std::numeric_limits<Float64>::epsilon());

            const UInt32 first_in_heights = flag(a.y >= box.min_corner.y) & flag(a.y <= box.max_corner.y);
            const UInt32 first_inside = first_in_heights & flag(a.x >= box.min_corner.x) & flag(a.x <= box.max_corner.x);
            const UInt32 second_inside = flag(b.x >= box.min_corner.x) & flag(b.x <= box.max_corner.x)
                & flag(b.y >= box.min_corner.y) & flag(b.y <= box.max_corner.y);
            const UInt32 inside = first_inside | ((first_in_heights | (flat ^ 1)) & second_inside);

            /// One of them at most.
            if (apart | inside) [[likely]]
                return inside != 0;
        }
        return overlapsExactly(box);
    }

    /// The test itself. It is long and seldom needed, so it is kept out of the loops that call `overlaps`.
    [[nodiscard]] NO_INLINE bool overlapsExactly(const Box & box) const
    {
        return !disjointSegmentBox(*first, *second, box);
    }

    /// A point whose `x` is outside of the range of `x` of the segment, widened by the margin, is not on the segment:
    /// it is on one side of both ends and not equal to any of them within the tolerance
    /// (see `PointInRing<Cartesian>::probe`: the margin here is at least twice the margin there, taken at the larger
    /// of the ends). It is not so for `y`: the tolerance of the side of a point relative to a short segment
    /// does not depend on how far above it the point is. `point_margin` is infinite if a coordinate
    /// of something is not a number: then every point can be on the segment.
    [[nodiscard]] ALWAYS_INLINE bool canHavePoint(const Point & point, Float64 point_margin) const
    {
        return !(point.x < std::min(first->x, second->x) - point_margin || point.x > std::max(first->x, second->x) + point_margin);
    }
};


/// ---- The sphere ----
///
/// The boxes are intervals of longitudes and latitudes in degrees, and every step is the one of Boost.Geometry
/// for its spherical equatorial coordinate system in degrees, with its conversions to radians and back.

/// Makes the box contain the point: `geometry::expand(box, point)`. The first point of a box makes it of its own
/// coordinates converted to radians and back; a next one extends the longitudes to the nearer side.
void expandSphereBoxByPoint(Box & box, const Point & point);

/// `EnvelopeStrategy<Spherical>::covers(box, point)`, which is asked for every item and every box of the partition.
/// A longitude outside of the longitudes of the box can still be in the box a turn later, which that test finds out
/// with a division. Far from the antimeridian it is not needed: for a box and a point between -179 and 179 degrees,
/// a point to the west of the box comes back, after a turn to the east, at more than 181 degrees, beyond the box;
/// and a point to the east of the box is compared as the start of the box plus the distance to the point,
/// which is the longitude of the point up to the rounding of two operations on numbers below 360: a point that is
/// farther than 1e-9 degrees to the east is found outside. A point that is nearer than that is left to the test.
ALWAYS_INLINE inline bool sphereBoxCovers(const Box & box, const Point & point)
{
    const Float64 min = box.min_corner.x;
    const Float64 max = box.max_corner.x;
    const Float64 x = point.x;
    if (min > -179.0 && max < 179.0 && min <= max && x > -179.0 && x < 179.0)
    {
        if (x < min || x > max + 1e-9)
            return false;
        if (x <= max)
            return point.y >= box.min_corner.y && point.y <= box.max_corner.y;
    }
    return EnvelopeStrategy<Spherical>::covers(box, point);
}

/// The cosines and sines of the latitudes of the boxes that arcs are tested against: one box is tested against many arcs.
class SphereBoxTrig
{
public:
    struct Entry
    {
        UInt64 bits = 0;
        Float64 cosine = 0;
        Float64 sine = 0;
    };

    SphereBoxTrig();

    /// For a latitude in radians.
    const Entry & of(Float64 latitude);

private:
    static constexpr size_t size = 4;
    Entry entries[size];
    size_t next = 0;
};

/// An arc of a great circle as an item of `PairPartition`, with what is found once for all its tests.
struct SphereSegment
{
    Point points[2];

    /// The box of the arc, found from its ends in degrees: boxes of several items are made of it.
    Box envelope;

    /// The test against a box takes the ends converted to radians, the western one first (as they are written,
    /// after their longitudes are brought to one turn), and the box of the arc found from that and converted to degrees:
    /// it can differ from `envelope` in the last bits.
    Box radian_envelope;
    Float64 lon1 = 0;
    Float64 lat1 = 0;
    Float64 lon2 = 0;
    Float64 lat2 = 0;
    Float64 cos_lat1 = 0;
    Float64 sin_lat1 = 0;
    Float64 cos_lat2 = 0;
    Float64 sin_lat2 = 0;
    /// The direction of the arc at its first end is the arc tangent of these two; it is seldom needed.
    Float64 azimuth_y = 0;
    Float64 azimuth_x = 0;

    /// The range of the longitudes of the ends: a point that is certainly not on the arc is told by it.
    PointInRing<Spherical>::Bounds bounds;

    /// The cosine and the sine of the latitude of a point: the same values as `sphericalTrig` gives (the functions
    /// of the longitude, which it would calculate too, are not needed for the box of an arc).
    struct LatitudeTrig
    {
        Float64 cos_lat = 0;
        Float64 sin_lat = 0;

        LatitudeTrig() = default;
        explicit LatitudeTrig(const Point & point);
    };

    SphereSegment(const Point & first, const Point & second)
        : SphereSegment(first, second, LatitudeTrig(first), LatitudeTrig(second))
    {
    }

    /// For consecutive segments of a line, which share a point.
    SphereSegment(const Point & first, const Point & second, const LatitudeTrig & trig1, const LatitudeTrig & trig2);

    /// The arc is not apart from the box: `!disjoint(segment, box)`.
    [[nodiscard]] ALWAYS_INLINE bool overlaps(const Box & box, SphereBoxTrig & box_trig) const
    {
        /// An end of the arc is in the box.
        if (sphereBoxCovers(box, points[0]) || sphereBoxCovers(box, points[1]))
            return true;

        if (SegmentEnvelope<Spherical>::disjoint(box, radian_envelope))
            return false;

        return overlapsByDirections(box, box_trig);
    }

    /// The box of the arc overlaps the box, and the ends of the arc are outside of it: the arc is apart from the box
    /// if all corners of the box are on one side of it, unless it passes over the box near its highest latitude.
    [[nodiscard]] bool overlapsByDirections(const Box & box, SphereBoxTrig & box_trig) const;
};

}

}
