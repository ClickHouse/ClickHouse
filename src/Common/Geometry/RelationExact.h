#pragma once

#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/Predicates.h>
#include <Common/Geometry/Types.h>

#include <algorithm>

/** Exact decisions that the topological relation of two geometries (`Relation.h`) is built from:
  * the sign of the cross product of two vectors, the order of directions around a point,
  * and how two segments meet. Nothing here depends on rounding: every decision is the sign of a determinant
  * that is calculated exactly (as `sideExact` does), or a comparison of coordinates.
  */

namespace DB::Geo::Relation::Detail
{

/// The stages of `crossSign` after the first one: a number with the sign of `(a - b) x (c - d)`.
/// It is `sideExactAdaptive` for four points instead of three: the analysis of the rounding errors of `orient2d`
/// (J. R. Shewchuk) does not use the fact that the two vectors start in one point.
inline Float64 crossAdaptive(Point a, Point b, Point c, Point d)
{
    constexpr Float64 epsilon = std::numeric_limits<Float64>::epsilon();

    const Float64 t1 = a.x - b.x;
    const Float64 t2 = c.y - d.y;
    const Float64 t3 = a.y - b.y;
    const Float64 t4 = c.x - d.x;
    const Float64 t5 = t1 * t2;
    const Float64 t6 = t3 * t4;
    const Float64 magnitude = std::abs(t5) + std::abs(t6);

    /// The exact value of the determinant of the rounded differences.
    Float64 rounded[4];
    Expansion::twoTwoDiff(t5, Expansion::twoProductTail(t1, t2, t5), t6, Expansion::twoProductTail(t3, t4, t6), rounded);
    Float64 det = (((0.0 + rounded[0]) + rounded[1]) + rounded[2]) + rounded[3];

    constexpr Float64 b_relative_bound = (1 + 3 * epsilon) * epsilon;
    Float64 absolute_bound = b_relative_bound * magnitude;
    if (std::abs(det) >= absolute_bound)
        return det;

    /// What the differences lost by rounding.
    const Float64 t1_tail = Expansion::twoDiffTail(a.x, b.x, t1);
    const Float64 t2_tail = Expansion::twoDiffTail(c.y, d.y, t2);
    const Float64 t3_tail = Expansion::twoDiffTail(a.y, b.y, t3);
    const Float64 t4_tail = Expansion::twoDiffTail(c.x, d.x, t4);
    if (t1_tail == 0 && t3_tail == 0 && t2_tail == 0 && t4_tail == 0)
        return det;

    constexpr Float64 sub_bound = (1.5 + 2 * epsilon) * epsilon;
    constexpr Float64 c_relative_bound = (2.25 + 8 * epsilon) * epsilon * epsilon;
    absolute_bound = c_relative_bound * magnitude + sub_bound * std::abs(det);
    det += (t1 * t2_tail + t2 * t1_tail) - (t3 * t4_tail + t4 * t3_tail);
    if (std::abs(det) >= absolute_bound)
        return det;

    auto determinant = [](Float64 a1, Float64 a2, Float64 a3, Float64 a4, Float64 * h)
    {
        Float64 left = 0;
        Float64 left_tail = 0;
        Float64 right = 0;
        Float64 right_tail = 0;
        Expansion::twoProduct(a1, a2, left, left_tail);
        Expansion::twoProduct(a3, a4, right, right_tail);
        Expansion::twoTwoDiff(left, left_tail, right, right_tail, h);
    };

    Float64 term[4];
    Float64 other_term[4];

    Float64 d_left[8];
    determinant(t1_tail, t2, t3_tail, t4, term);
    const int d_left_size = Expansion::fastExpansionSum(rounded, 4, term, 4, d_left);

    Float64 d_right[8];
    determinant(t1, t2_tail, t3, t4_tail, term);
    determinant(t1_tail, t2_tail, t3_tail, t4_tail, other_term);
    const int d_right_size = Expansion::fastExpansionSum(term, 4, other_term, 4, d_right);

    Float64 sum[16];
    const int sum_size = Expansion::fastExpansionSum(d_left, d_left_size, d_right, d_right_size, sum);

    return sum[sum_size - 1];
}

/// The sign of the cross product `(a - b) x (c - d)`: 1 if the direction from `d` to `c` is counterclockwise
/// of the direction from `b` to `a`, -1 if it is clockwise, 0 if the directions are the same or opposite.
/// Exact in the range of `isInExactRange`. `sideExact(p1, p2, p)` is `crossSign(p1, p, p2, p)`.
inline int crossSign(const Point & a, const Point & b, const Point & c, const Point & d)
{
    const Float64 t1 = a.x - b.x;
    const Float64 t2 = c.y - d.y;
    const Float64 t3 = a.y - b.y;
    const Float64 t4 = c.x - d.x;
    const Float64 t5 = t1 * t2;
    const Float64 t6 = t3 * t4;
    Float64 det = t5 - t6;
    const Float64 magnitude = std::abs(t5) + std::abs(t6);

    if (!(std::abs(det) >= side_error_bound * magnitude) && !((t5 > 0 && t6 <= 0) || (t5 < 0 && t6 >= 0))) [[unlikely]]
        det = crossAdaptive(a, b, c, d);

    return det == 0 ? 0 : (det > 0 ? 1 : -1);
}

/// The order of points by `x`, then by `y`.
inline bool lessXY(const Point & a, const Point & b)
{
    return a.x < b.x || (a.x == b.x && a.y < b.y);
}

inline int compareXY(const Point & a, const Point & b)
{
    if (a.x < b.x)
        return -1;
    if (a.x > b.x)
        return 1;
    if (a.y < b.y)
        return -1;
    if (a.y > b.y)
        return 1;
    return 0;
}

/// A direction: from the point `from` to the point `to`. Only the direction matters, not the length, so the edge
/// that leaves an intersection point of two segments along one of them is written with the ends of the segment
/// and needs no coordinates of the intersection point.
struct Direction
{
    Point to;
    Point from;
};

/// The quadrant of a direction: 0 for [0, 90] degrees from the positive `x` axis, 1 for (90, 180], 2 for (180, 270),
/// 3 for [270, 360). The direction must not be a zero vector.
inline int quadrantOf(const Direction & direction)
{
    if (direction.to.x >= direction.from.x)
        return direction.to.y >= direction.from.y ? 0 : 3;
    return direction.to.y >= direction.from.y ? 1 : 2;
}

/// Compares the angles that two directions make with the positive `x` axis, counted counterclockwise:
/// -1, 0, 1 if the angle of `p` is less than, equal to, greater than the angle of `q`.
inline int compareAngle(const Direction & p, const Direction & q)
{
    const int quadrant_p = quadrantOf(p);
    const int quadrant_q = quadrantOf(q);
    if (quadrant_p != quadrant_q)
        return quadrant_p > quadrant_q ? 1 : -1;
    /// In one quadrant `p` is greater if it is counterclockwise of `q`.
    return crossSign(q.to, q.from, p.to, p.from);
}

/// The point is in the bounding box of the segment (the border included).
inline bool inSegmentBox(const Point & p, const Point & s0, const Point & s1)
{
    return p.x >= std::min(s0.x, s1.x) && p.x <= std::max(s0.x, s1.x) && p.y >= std::min(s0.y, s1.y) && p.y <= std::max(s0.y, s1.y);
}

/// The point is on the segment (an end included). A segment whose ends coincide is that point.
inline bool isOnSegment(const Point & p, const Point & s0, const Point & s1)
{
    if (!inSegmentBox(p, s0, s1))
        return false;
    if (p == s0)
        return true;
    return sideExact(s0, s1, p) == 0;
}

/// How two segments meet.
enum class SegmentCrossKind : UInt8
{
    /// No common point.
    None,
    /// One common point that is not an end of either segment.
    Proper,
    /// One common point that is an end of at least one of the segments.
    Touch,
    /// The segments are on one line and share more than a point: the two ends of the common part are reported.
    Overlap,
};

struct SegmentCross
{
    SegmentCrossKind kind = SegmentCrossKind::None;
    /// The common points, except for `Proper`. Each of them is an end of one of the segments, so it is exact.
    Point points[2];
    /// 1 for `Touch`, 2 for `Overlap`, 0 otherwise.
    UInt8 count = 0;
};

/// Classifies the intersection of the segments `p1 p2` and `q1 q2`, neither of which is a single point.
/// The classification is the one of `RobustLineIntersector` of JTS, decided with the exact orientation.
inline void crossSegments(const Point & p1, const Point & p2, const Point & q1, const Point & q2, SegmentCross & result)
{
    result.kind = SegmentCrossKind::None;
    result.count = 0;

    if (std::max(p1.x, p2.x) < std::min(q1.x, q2.x) || std::max(q1.x, q2.x) < std::min(p1.x, p2.x)
        || std::max(p1.y, p2.y) < std::min(q1.y, q2.y) || std::max(q1.y, q2.y) < std::min(p1.y, p2.y))
        return;

    const int p_q1 = sideExact(p1, p2, q1);
    const int p_q2 = sideExact(p1, p2, q2);
    if ((p_q1 > 0 && p_q2 > 0) || (p_q1 < 0 && p_q2 < 0))
        return;

    const int q_p1 = sideExact(q1, q2, p1);
    const int q_p2 = sideExact(q1, q2, p2);
    if ((q_p1 > 0 && q_p2 > 0) || (q_p1 < 0 && q_p2 < 0))
        return;

    if (p_q1 == 0 && p_q2 == 0 && q_p1 == 0 && q_p2 == 0)
    {
        /// On one line: the common part is between the ends that are inside the other segment.
        const bool q1_in_p = inSegmentBox(q1, p1, p2);
        const bool q2_in_p = inSegmentBox(q2, p1, p2);
        const bool p1_in_q = inSegmentBox(p1, q1, q2);
        const bool p2_in_q = inSegmentBox(p2, q1, q2);

        auto set = [&](const Point & first, const Point & second, bool single)
        {
            result.points[0] = first;
            result.points[1] = second;
            result.count = single ? 1 : 2;
            result.kind = single ? SegmentCrossKind::Touch : SegmentCrossKind::Overlap;
        };

        if (q1_in_p && q2_in_p)
            set(q1, q2, false);
        else if (p1_in_q && p2_in_q)
            set(p1, p2, false);
        else if (q1_in_p && p1_in_q)
            set(q1, p1, q1 == p1 && !q2_in_p && !p2_in_q);
        else if (q1_in_p && p2_in_q)
            set(q1, p2, q1 == p2 && !q2_in_p && !p1_in_q);
        else if (q2_in_p && p1_in_q)
            set(q2, p1, q2 == p1 && !q1_in_p && !p2_in_q);
        else if (q2_in_p && p2_in_q)
            set(q2, p2, q2 == p2 && !q1_in_p && !p1_in_q);
        return;
    }

    if (p_q1 == 0 || p_q2 == 0 || q_p1 == 0 || q_p2 == 0)
    {
        result.kind = SegmentCrossKind::Touch;
        result.count = 1;
        if (p1 == q1 || p1 == q2)
            result.points[0] = p1;
        else if (p2 == q1 || p2 == q2)
            result.points[0] = p2;
        else if (p_q1 == 0)
            result.points[0] = q1;
        else if (p_q2 == 0)
            result.points[0] = q2;
        else if (q_p1 == 0)
            result.points[0] = p1;
        else
            result.points[0] = p2;
        return;
    }

    result.kind = SegmentCrossKind::Proper;
}

/// Sorts `[first, last)` by merging. Unlike `std::sort`, it stays inside the range whatever the comparison returns:
/// the comparisons of directions are orderings only while the orientation is exact, which is not so for coordinates
/// whose differences overflow. The sort is stable. `buffer` is the working memory.
/// The elements can be tens of millions, and a pass over them is tenths of a second, so the query is looked at
/// inside a pass: after a run of the first pass and after a pair of runs is merged. If the look throws,
/// the range can have some of its elements twice and some not at all: it is not used then.
template <typename T, typename Less>
void mergeSort(T * first, T * last, Vector<T> & buffer, Less && less)
{
    const size_t size = static_cast<size_t>(last - first);
    constexpr size_t run = 8;

    for (size_t begin = 0; begin < size; begin += run)
    {
        checkInterrupt(run);
        const size_t end = std::min(size, begin + run);
        for (size_t i = begin + 1; i < end; ++i)
        {
            T value = first[i];
            size_t j = i;
            while (j > begin && less(value, first[j - 1]))
            {
                first[j] = first[j - 1];
                --j;
            }
            first[j] = value;
        }
    }

    if (size <= run)
        return;

    resizeWithInterrupt(buffer, size);
    T * from = first;
    T * to = buffer.data();
    for (size_t width = run; width < size; width *= 2)
    {
        for (size_t begin = 0; begin < size; begin += 2 * width)
        {
            const size_t middle = std::min(size, begin + width);
            const size_t end = std::min(size, begin + 2 * width);
            size_t left = begin;
            size_t right = middle;
            size_t out = begin;
            if (end - begin < 2 * interrupt_period)
            {
                while (left < middle && right < end)
                {
                    if (less(from[right], from[left]))
                    {
                        to[out] = from[right];
                        ++out;
                        ++right;
                    }
                    else
                    {
                        to[out] = from[left];
                        ++out;
                        ++left;
                    }
                }
                while (left < middle)
                {
                    to[out] = from[left];
                    ++out;
                    ++left;
                }
                while (right < end)
                {
                    to[out] = from[right];
                    ++out;
                    ++right;
                }
            }
            else
            {
                /// The last pairs of runs of tens of millions of elements are tenths of a second each: they are merged
                /// in blocks, with a look at the query between them. A block is not longer than what the shorter
                /// of the two runs has left: every step takes one element of one of them.
                while (left < middle && right < end)
                {
                    const size_t steps = std::min<size_t>({interrupt_period, middle - left, end - right});
                    for (size_t step = 0; step < steps; ++step)
                    {
                        if (less(from[right], from[left]))
                        {
                            to[out] = from[right];
                            ++out;
                            ++right;
                        }
                        else
                        {
                            to[out] = from[left];
                            ++out;
                            ++left;
                        }
                    }
                    checkInterruptAfterPass(steps);
                }
                forEachIndexWithInterrupt(left, middle, [&](size_t i)
                {
                    to[out] = from[i];
                    ++out;
                });
                forEachIndexWithInterrupt(right, end, [&](size_t i)
                {
                    to[out] = from[i];
                    ++out;
                });
            }
            checkInterrupt(end - begin);
        }
        std::swap(from, to);
    }

    if (from != first)
        forEachIndexWithInterrupt(0, size, [&](size_t i) { first[i] = from[i]; });
}

}
