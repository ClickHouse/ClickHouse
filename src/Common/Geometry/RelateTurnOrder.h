#pragma once

#include <Common/Geometry/OverlayTypes.h>
#include <Common/Geometry/Side.h>
#include <Common/Geometry/SortLikeStd.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <utility>

/** The order of the turns of two geometries along one of them, for the analysis of their relation.
  *
  * Boost.Geometry sorts the turns with `std::sort` by the segment, then by the position on the segment, and at one point
  * by the operation (`detail::relate::turns::less`). What the analysis finds depends on the order that the sort gives
  * to the turns that compare equal (several turns at one point of a line or of a ring). Moreover, the comparison
  * is not always an ordering: the positions on a segment are compared with a tolerance, and the order of operations
  * at one point can be not transitive. So `std::sort` is called the same way, from the same initial order,
  * but only where it is safe; see `SortLikeStd.h`.
  */

namespace DB::Geo::Detail
{

/// The comparison of two turns by their numbers. `Turn` has `point` and two `operations` with `seg_id` and `fraction`;
/// `LessOperation` is `bool (const Turn & left, const Turn & right, size_t op_id)`: the order at one point.
template <typename CS, typename Turn, typename LessOperation>
struct RelateTurnLess
{
    const Turn * turns;
    size_t op_id;
    LessOperation less_operation;

    bool operator()(UInt32 left_index, UInt32 right_index) const
    {
        const Turn & left = turns[left_index];
        const Turn & right = turns[right_index];
        const SegmentId & left_id = left.operations[op_id].seg_id;
        const SegmentId & right_id = right.operations[op_id].seg_id;

        if (left_id < right_id)
            return true;
        if (!(left_id == right_id))
            return false;

        const SegmentRatio & left_fraction = left.operations[op_id].fraction;
        const SegmentRatio & right_fraction = right.operations[op_id].fraction;
        if (left_fraction == right_fraction && PointEquals<CS>::apply(left.point, right.point))
            return less_operation(left, right, op_id);
        return left_fraction < right_fraction;
    }
};

/// The two turns are at the same point of a line or of a ring of the geometry of the operation `op_id`.
template <typename CS, typename Turn>
bool turnsOnTheSamePoint(size_t op_id, const Turn & previous, const Turn & current)
{
    const SegmentId & previous_id = previous.operations[op_id].seg_id;
    const SegmentId & current_id = current.operations[op_id].seg_id;

    if (previous_id.multi_index != current_id.multi_index || previous_id.ring_index != current_id.ring_index)
        return false;

    /// On different segments only if the second turn is at the start of the next segment.
    if (previous_id.segment_index != current_id.segment_index
        && (!current.operations[op_id].fraction.isZero() || previous_id.segment_index + 1 != current_id.segment_index))
        return false;

    return PointEquals<CS>::apply(previous.point, current.point);
}

/// The numbers of the turns in the order of the last sort; initially in the order in which the turns were found.
/// Every sort starts from the order of the previous one, as the sorts of one array do.
/// A few turns are sorted in place, without an allocation.
class RelateTurnOrder
{
public:
    /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-member-init, hicpp-member-init): the inline list is written as far as it is read.
    explicit RelateTurnOrder(size_t count_)
        : count(count_)
    {
        if (count > inline_capacity)
        {
            heap_order.resize(count);
            order = heap_order.data();
        }
        for (size_t i = 0; i < count; ++i)
            order[i] = static_cast<UInt32>(i);
    }

    template <typename CS, typename Turn, typename LessOperation>
    void sort(const Turn * turns, size_t op_id, LessOperation less_operation)
    {
        const RelateTurnLess<CS, Turn, LessOperation> less{turns, op_id, less_operation};
        if (count < 2)
            return;

        if (count == 2)
        {
            /// The most frequent case (two boundaries that cross). Every sort makes one comparison of two elements.
            if (less(order[1], order[0]))
                std::swap(order[0], order[1]);
            return;
        }

        if (count <= max_size_for_insertion_sort)
        {
            if (sortLikeStd(order, order + count, less) != SortLikeStdResult::LikeStd)
                is_undefined = true;
            return;
        }

        /// A stable sort first: it is safe with any comparison, and its result shows whether the comparison is an ordering.
        Vector<UInt32> sorted(order, order + count);
        Vector<UInt32> buffer(count);
        mergeSort(sorted.data(), sorted.data() + count, buffer.data(), less);

        bool has_ties = false;
        if (!isOrdered(turns, op_id, sorted.data(), less, has_ties))
        {
            /// The comparison is not an ordering of the turns (or it is not known to be one): the order is what
            /// `std::sort` makes of it, from the order the turns are in, if it makes anything.
            if (sortLikeStd(order, order + count, less) != SortLikeStdResult::LikeStd)
                is_undefined = true;
            return;
        }

        if (has_ties)
        {
            /// The order of the turns that compare equal is the one that `std::sort` makes.
            sortLikeStdWithOrdering(order, order + count, less);
            return;
        }

        /// Without ties every sort gives this.
        std::copy(sorted.begin(), sorted.end(), order);
    }

    [[nodiscard]] const UInt32 * data() const { return order; }
    [[nodiscard]] size_t size() const { return count; }

    /// One of the sorts was by a comparison that is not an ordering of the turns, and `std::sort` makes nothing of it
    /// (see `SortLikeStd.h`): the answer of Boost.Geometry for the geometries is not defined.
    [[nodiscard]] bool isUndefined() const { return is_undefined; }

private:
    static constexpr size_t inline_capacity = 32;
    /// Longer runs of turns at close positions of one segment are not verified.
    static constexpr size_t max_verified_run = 64;

    size_t count;
    bool is_undefined = false;
    UInt32 inline_order[inline_capacity];
    Vector<UInt32> heap_order;
    UInt32 * order = inline_order;

    /// Verifies that the comparison is an ordering of the turns, given the result of a sort by it.
    ///
    /// Turns of different segments are compared by the segments, and turns of one segment whose positions are apart
    /// (see `SegmentRatio`) by the approximations of the positions: both are orderings. So it is enough to look at
    /// every run of turns of one segment with close positions: the sorted run is cut into classes at the places
    /// where a turn is less than the next one, and then every turn must be less than all turns of the next classes
    /// and than none of its own and of the previous classes.
    template <typename Turn, typename Less>
    bool isOrdered(const Turn * turns, size_t op_id, const UInt32 * sorted, const Less & less, bool & has_ties) const
    {
        /// Positions that differ by this much or more are compared by their approximations.
        constexpr Float64 min_distance_of_distinct = 50;

        size_t classes[max_verified_run];
        const SegmentId * previous_seg_id = nullptr;
        Float64 previous_max_position = 0;
        for (size_t begin = 0; begin < count;)
        {
            const auto & first = turns[sorted[begin]].operations[op_id];

            /// The turns of the run must be after the previous run of the segment, and not close to it.
            Float64 lowest_position = -std::numeric_limits<Float64>::infinity();
            if (previous_seg_id)
            {
                if (first.seg_id == *previous_seg_id)
                    lowest_position = previous_max_position + min_distance_of_distinct;
                else if (!(*previous_seg_id < first.seg_id))
                    return false;
            }

            Float64 max_position = first.fraction.approximation;
            if (!std::isfinite(max_position) || max_position < lowest_position)
                return false;

            size_t end = begin + 1;
            for (; end < count; ++end)
            {
                const auto & next = turns[sorted[end]].operations[op_id];
                if (!(next.seg_id == first.seg_id))
                    break;
                const Float64 position = next.fraction.approximation;
                if (!std::isfinite(position) || position < lowest_position)
                    return false;
                if (position - max_position >= min_distance_of_distinct)
                    break;
                max_position = std::max(max_position, position);
            }
            previous_seg_id = &first.seg_id;
            previous_max_position = max_position;

            const size_t size = end - begin;
            if (size > max_verified_run)
                return false;

            if (size > 1)
            {
                const UInt32 * run = sorted + begin;
                classes[0] = 0;
                for (size_t i = 1; i < size; ++i)
                    classes[i] = classes[i - 1] + (less(run[i - 1], run[i]) ? 1 : 0);
                has_ties |= classes[size - 1] + 1 != size;

                for (size_t i = 0; i < size; ++i)
                {
                    for (size_t j = i + 1; j < size; ++j)
                    {
                        if (less(run[i], run[j]) != (classes[i] != classes[j]) || less(run[j], run[i]))
                            return false;
                    }
                }
            }

            begin = end;
        }
        return true;
    }
};

}
