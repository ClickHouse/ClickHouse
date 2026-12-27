#include <Common/Geometry/ConvexHull.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/Predicates.h>

#include <algorithm>
#include <bit>
#include <cmath>

/** The convex hull is built in the same steps as in `boost::geometry::detail::convex_hull::graham_andrew`:
  * - the leftmost and the rightmost points are found;
  * - the points strictly to the left of the line from the leftmost point to the rightmost one are candidates
  *   for the upper side of the hull, the points strictly to the right of it are candidates for the lower side,
  *   and the points on the line are dropped;
  * - both sets are sorted and scanned, keeping the points where the side turns strictly.
  * The side of a point is decided by `sideExact` for the same triples of points in the same order,
  * and equal points are in the same order after sorting, so the result is the same even when `sideExact` is not exact
  * (if something overflows or underflows) and when equal points are different in bits (0.0 and -0.0).
  *
  * It is faster because it works in place in the memory of the result, and because for usual coordinates
  * (see `isPlainCoordinate`) the result is determined by the set of points alone, whatever the steps are.
  * Then most of the points are thrown away at once (see `InnerRegion`), and points that are already in order are not sorted.
  */

namespace DB::Geo
{

namespace
{

/// The order of points by x, then by y: `boost::geometry::less_exact`.
inline bool lessPoint(const Point & left, const Point & right)
{
    if (left.x == right.x)
        return left.y < right.y;
    return left.x < right.x;
}

/// Calls `f` for every range of points that the convex hull is built from.
template <typename F>
inline void forEachRange(const GeometryView & geometry, F && f)
{
    const bool areal = geometry.dimension == Dimension::Areal;
    for (const Part & part : geometry.parts)
    {
        /// A geometry can have millions of parts: a part is a step.
        checkInterrupt();
        if (part.size != 0 && (!areal || part.starts_polygon))
            f(part.points());
    }
}

inline bool isNegativeZero(Float64 coordinate)
{
    return std::bit_cast<UInt64>(coordinate) == 0x8000000000000000ULL;
}

/// If all coordinates are plain, `sideExact` is exact (see `isInExactRange`), and points that are equal are the same in bits,
/// because there are no negative zeros. Then the vertices of the hull and their order are determined by the set of points,
/// whatever way they are found. NaN is not plain.
inline bool isPlainCoordinate(Float64 coordinate)
{
    return isInExactRange(coordinate) && !isNegativeZero(coordinate);
}

/// Not zero, and the magnitude is less than `min_exact_coordinate`.
inline bool isTiny(Float64 coordinate)
{
    /// Without the sign bit, the bits of the magnitudes are in the order of the magnitudes.
    const UInt64 magnitude = std::bit_cast<UInt64>(coordinate) << 1;
    return (magnitude != 0) & (magnitude < (std::bit_cast<UInt64>(min_exact_coordinate) << 1));
}

bool hasNaN(const GeometryView & geometry)
{
    bool res = false;
    forEachRange(geometry, [&](PointsView points)
    {
        forEachWithInterrupt(points, [&](const Point & p) { res |= std::isnan(p.x) || std::isnan(p.y); });
    });
    return res;
}

/// The candidates for the upper and for the lower sides of the hull, in the memory of the result, the upper ones first.
/// There is a place for one more point before and after each of the two ranges.
struct Candidates
{
    /// The leftmost point (the lowest of such) and the rightmost point (the highest of such).
    Point left;
    Point right;
    Point * upper_begin = nullptr;
    Point * upper_end = nullptr;
    Point * lower_begin = nullptr;
    Point * lower_end = nullptr;
    /// See `isPlainCoordinate`.
    bool plain = true;
    /// The coordinates are taken for plain although there can be negative zeros among the candidates.
    bool has_negative_zeros = false;
};

/// Finds the candidates in the same way as Boost.Geometry does, into `buffer` of `count + 4` points.
/// Returns false if there is NaN: such points cannot be sorted.
bool selectCandidates(const GeometryView & geometry, const Point & first, size_t count, Point * buffer, Candidates & candidates)
{
    /// Of equal points the first one is taken.
    Point left = first;
    Point right = first;
    bool plain = true;
    forEachRange(geometry, [&](PointsView points)
    {
        forEachWithInterrupt(points, [&](const Point & p)
        {
            if (lessPoint(p, left))
                left = p;
            if (lessPoint(right, p))
                right = p;
            plain = plain && isPlainCoordinate(p.x) && isPlainCoordinate(p.y);
        });
    });

    if (!plain && hasNaN(geometry))
        return false;

    /// The upper candidates are written forwards from the beginning of the memory, the lower ones backwards from its end.
    /// The side of a point is not predictable, so a point is written to both places, and one of them (or none) is taken.
    Point * const upper_begin = buffer + 1;
    Point * upper_end = upper_begin;
    Point * const lower_end = buffer + count + 3;
    Point * lower_begin = lower_end;
    forEachRange(geometry, [&](PointsView points)
    {
        forEachWithInterrupt(points, [&](const Point & p)
        {
            const int side = sideExact(left, right, p);
            *upper_end = p;
            upper_end += side > 0;
            lower_begin[-1] = p;
            lower_begin -= side < 0;
        });
    });

    /// The order of the points before sorting matters only for equal points that are different in bits.
    if (!plain)
        reverseWithInterrupt(lower_begin, lower_end);

    candidates = Candidates{left, right, upper_begin, upper_end, lower_begin, lower_end, plain, false};
    return true;
}

/// The limits of x are inclusive, the limits of y are exclusive.
struct InnerRectangle
{
    Float64 min_x;
    Float64 max_x;
    Float64 min_y;
    Float64 max_y;

    [[nodiscard]] bool contains(const Point & p) const
    {
        return (p.x >= min_x) & (p.x <= max_x) & (p.y > min_y) & (p.y < max_y);
    }
};

/// A region inside the convex hull, made of points of the geometry, to throw away the points that are strictly inside it.
/// A point that is strictly between two points of the convex hull on one vertical line is not a vertex of the hull.
/// So a point is thrown away if it is:
/// - above a segment between two points of the geometry and below another such segment: for the segments between the points
///   that are the farthest along the diagonals, it is a comparison with a rectangle;
/// - between the line from the leftmost point to the rightmost one and an edge of a chain of points of the geometry
///   in the order of x: the chains go over and under that line through the farthest points along the diagonals and the y axis.
/// It needs plain coordinates. The sums and the differences of coordinates are rounded, so the points can be not the farthest ones:
/// it only matters that they are points of the geometry.
struct InnerRegion
{
    Point left;
    Point right;
    Point top;
    Point bottom;
    Point top_left;
    Point top_right;
    Point bottom_left;
    Point bottom_right;
    Float64 max_sum;
    Float64 min_sum;
    Float64 max_difference;
    Float64 min_difference;

    InnerRectangle rectangle;

    /// The chains from the leftmost point to the rightmost one. If there are fewer points, the rightmost point is repeated.
    Point upper[5];
    Point lower[5];

    explicit InnerRegion(const Point & first)
        : left(first), right(first), top(first), bottom(first)
        , top_left(first), top_right(first), bottom_left(first), bottom_right(first)
        , max_sum(first.x + first.y), min_sum(max_sum), max_difference(first.y - first.x), min_difference(max_difference)
        , rectangle{first.x, first.x, first.y, first.y}
    {
    }

    /// A point inside the rectangle changes nothing here, so it is enough to add the points outside of it.
    void add(const Point & p)
    {
        if (lessPoint(p, left)) [[unlikely]]
            left = p;
        if (lessPoint(right, p)) [[unlikely]]
            right = p;
        if (p.y > top.y) [[unlikely]]
            top = p;
        if (p.y < bottom.y) [[unlikely]]
            bottom = p;

        const Float64 sum = p.x + p.y;
        const Float64 difference = p.y - p.x;
        if (sum > max_sum) [[unlikely]]
        {
            max_sum = sum;
            top_right = p;
            updateRectangle();
        }
        if (sum < min_sum) [[unlikely]]
        {
            min_sum = sum;
            bottom_left = p;
            updateRectangle();
        }
        if (difference > max_difference) [[unlikely]]
        {
            max_difference = difference;
            top_left = p;
            updateRectangle();
        }
        if (difference < min_difference) [[unlikely]]
        {
            min_difference = difference;
            bottom_right = p;
            updateRectangle();
        }
    }

    void updateRectangle()
    {
        rectangle.min_x = std::max(top_left.x, bottom_left.x);
        rectangle.max_x = std::min(top_right.x, bottom_right.x);
        rectangle.min_y = std::max(bottom_left.y, bottom_right.y);
        rectangle.max_y = std::min(top_left.y, top_right.y);
    }

    void makeChains()
    {
        makeChain(upper, top_left, top, top_right);
        makeChain(lower, bottom_left, bottom, bottom_right);
    }

    void makeChain(Point * chain, const Point & a, const Point & b, const Point & c) const
    {
        size_t size = 0;
        chain[size] = left;
        ++size;
        for (const Point * p : {&a, &b, &c})
            if (p->x >= chain[size - 1].x)
            {
                chain[size] = *p;
                ++size;
            }
        while (size < 5)
        {
            chain[size] = right;
            ++size;
        }
    }

    /// `side` is the side of `p` relative to the line from the leftmost point to the rightmost one. Returns true if `p` is
    /// under the upper chain or over the lower one for certain: on the other side of the edge of the chain that is above or below it.
    [[nodiscard]] bool isInsideChains(int side, const Point & p) const
    {
        const Point * chain = side > 0 ? upper : lower;
        const size_t edge = (p.x >= chain[1].x) + (p.x >= chain[2].x) + (p.x >= chain[3].x);
        return side * sideIfCertain(chain[edge], chain[edge + 1], p) < 0;
    }
};

/// It pays off starting from this number of points.
constexpr size_t min_count_for_inner_region = 64;
constexpr size_t min_sample_for_inner_region = 16;
constexpr size_t max_sample_for_inner_region = 512;

/// The points of a ring of a convex polygon are the vertices of the hull, and they are already in order: there is nothing
/// to throw away and nothing to sort, so `InnerRegion` would be only a waste of time. It looks so if a few points
/// from all over the geometry, taken as a ring, turn to one side everywhere. A wrong guess costs only time.
bool looksLikeConvexRing(const GeometryView & geometry, size_t count)
{
    constexpr size_t sample_size = 16;
    Point sample[sample_size + 2];
    size_t size = 0;
    const size_t step = std::max<size_t>(1, count / sample_size);
    size_t position = 0;
    forEachRange(geometry, [&](PointsView points)
    {
        for (; position < points.size(); position += step)
            if (size < sample_size)
            {
                sample[size] = points[position];
                ++size;
            }
        position -= points.size();
    });

    sample[size] = sample[0];
    sample[size + 1] = sample[1];
    bool turns_left = false;
    bool turns_right = false;
    for (size_t i = 0; i < size; ++i)
    {
        const int side = sideExact(sample[i], sample[i + 1], sample[i + 2]);
        turns_left |= side > 0;
        turns_right |= side < 0;
    }
    return turns_left != turns_right;
}

/// Finds the candidates among plain points, into `buffer` of `count + 4` points: only the points outside of `InnerRegion`.
/// Negative zeros are let through, and it is reported if a candidate has one.
/// Returns false if there are other coordinates that are not plain.
bool selectPlainCandidates(const GeometryView & geometry, const Point & first, size_t count, Point * buffer, Candidates & candidates)
{
    InnerRegion region(first);
    bool exact = true;
    bool has_negative_zeros = false;

    /// Every point that is added to the region is checked. Then for a point inside its rectangle it is enough to check
    /// that its coordinates are not too small: they are not too large, and the point is not equal to a vertex of the hull,
    /// so it does not matter if it has a negative zero.
    auto add_to_region = [&](const Point * from, const Point * to)
    {
        for (const Point * it = from; it != to; ++it)
        {
            exact = exact && isInExactRange(it->x) && isInExactRange(it->y);
            has_negative_zeros = has_negative_zeros || isNegativeZero(it->x) || isNegativeZero(it->y);
            region.add(*it);
        }
    };

    Point * const begin = buffer + 1;
    Point * end = begin;

    /// To start from something, a sample of points from all over the geometry.
    const size_t step = count / std::clamp<size_t>(count / 8, min_sample_for_inner_region, max_sample_for_inner_region);
    size_t position = 0;
    forEachRange(geometry, [&](PointsView points)
    {
        for (; position < points.size(); position += step)
        {
            *end = points[position];
            ++end;
        }
        position -= points.size();
    });
    add_to_region(begin, end);
    if (!exact)
        return false;

    end = begin;

    /// The points outside of the rectangle are collected. Whether a point is outside is not predictable, so every point
    /// is written, and the place of the points that are inside is reused. The region is extended after every block of points.
    constexpr size_t block_size = 64;
    int has_tiny = 0;
    forEachRange(geometry, [&](PointsView points)
    {
        for (size_t block_begin = 0; block_begin < points.size(); block_begin += block_size)
        {
            /// A block is a step.
            checkInterrupt();
            const size_t block_end = std::min(points.size(), block_begin + block_size);
            const InnerRectangle rectangle = region.rectangle;
            Point * const collected_begin = end;
            for (size_t i = block_begin; i < block_end; ++i)
            {
                const Point p = points[i];
                has_tiny |= static_cast<int>(isTiny(p.x)) | static_cast<int>(isTiny(p.y));
                *end = p;
                end += !rectangle.contains(p);
            }
            add_to_region(collected_begin, end);
        }
    });

    if (!exact || has_tiny)
        return false;

    /// Now the region is complete, and the points are divided as usual: the upper candidates are written forwards
    /// from the beginning of the memory, the lower ones backwards from its end. This time the points inside the chains
    /// are thrown away too.
    region.makeChains();
    const InnerRectangle rectangle = region.rectangle;
    const Point left = region.left;
    const Point right = region.right;
    Point * upper_end = begin;
    Point * const lower_end = buffer + count + 3;
    Point * lower_begin = lower_end;

    /// The rectangle has grown since the points were collected.
    Point * const collected_end = end;
    end = begin;
    forEachIndexWithInterrupt(0, static_cast<size_t>(collected_end - begin), [&](size_t i)
    {
        const Point p = begin[i];
        *end = p;
        end += !rectangle.contains(p);
    });

    /// If at least half of the points are thrown away, the rest is divided in place: the lower candidates fit
    /// after them, and the upper candidates are written over the points that are already read. Otherwise all points are divided.
    const Part collected{begin, static_cast<size_t>(end - begin), false};
    const bool in_place = 2 * collected.size <= count + 2;
    const GeometryView source = in_place ? GeometryView{Dimension::Pointlike, std::span<const Part>(&collected, 1)} : geometry;

    /// The chains are of no use where the points are mostly vertices of the hull, as of a convex polygon.
    /// So if only a few of the last points were inside the chains, the chains are not checked for a number of the next points.
    constexpr size_t chain_checks_in_trial = 32;
    constexpr size_t min_thrown_away_in_trial = 4;
    constexpr size_t points_without_chain_checks = 256;
    size_t chain_checks = 0;
    size_t thrown_away = 0;
    size_t without_chain_checks = 0;

    forEachRange(source, [&](PointsView points)
    {
        /// Tens of millions of points are gone through in blocks, with a look at the query between them.
        forEachWithInterrupt(points, [&](const Point & point)
        {
            const Point p = point;
            if (rectangle.contains(p))
                return;

            const int side = sideExact(left, right, p);
            bool inside = false;
            if (without_chain_checks)
            {
                --without_chain_checks;
            }
            else
            {
                inside = region.isInsideChains(side, p);
                thrown_away += inside;
                ++chain_checks;
                if (chain_checks == chain_checks_in_trial)
                {
                    if (thrown_away < min_thrown_away_in_trial)
                        without_chain_checks = points_without_chain_checks;
                    chain_checks = 0;
                    thrown_away = 0;
                }
            }

            /// The side of a point is not predictable, so it is written to both places, and one of them (or none) is taken.
            *upper_end = p;
            upper_end += (side > 0) & !inside;
            lower_begin[-1] = p;
            lower_begin -= (side < 0) & !inside;
        });
    });

    candidates = Candidates{left, right, begin, upper_end, lower_begin, lower_end, true, has_negative_zeros};
    return true;
}

/// Sorts the candidates of one side of the hull.
/// If the coordinates are not plain, equal points must be left in the same order as Boost.Geometry does, and `std::sort`
/// is not stable, so the same `std::sort` gets the points in the same order as there. Otherwise any way of sorting will do.
/// The points of a ring of a convex polygon are already in order, forwards or backwards, starting from any place:
/// then they are not sorted.
void sortCandidates(Point * begin, Point * end, bool plain)
{
    if (end - begin < 2)
        return;

    if (plain && end - begin <= 16)
    {
        for (Point * it = begin + 1; it != end; ++it)
        {
            const Point p = *it;
            Point * place = it;
            for (; place != begin && lessPoint(p, place[-1]); --place)
                *place = place[-1];
            *place = p;
        }
        return;
    }

    if (plain)
    {
        /// The places where the next point is less than the previous one, and where it is greater.
        size_t descents = 0;
        size_t ascents = 0;
        Point * descent = nullptr;
        Point * ascent = nullptr;
        findIndexWithInterrupt(1, static_cast<size_t>(end - begin), [&](size_t i)
        {
            if (descents >= 2 && ascents >= 2)
                return true;
            Point * const it = begin + i;
            if (lessPoint(*it, it[-1]))
            {
                ++descents;
                descent = it;
            }
            else if (lessPoint(it[-1], *it))
            {
                ++ascents;
                ascent = it;
            }
            return false;
        });

        if (descents == 0)
            return;

        if (ascents == 0)
        {
            reverseWithInterrupt(begin, end);
            return;
        }

        if (descents == 1 && !lessPoint(*begin, end[-1]))
        {
            rotateWithInterrupt(begin, descent, end);
            return;
        }

        if (ascents == 1 && !lessPoint(end[-1], *begin))
        {
            rotateWithInterrupt(begin, ascent, end);
            reverseWithInterrupt(begin, end);
            return;
        }

        /// Any order of equal points will do here, so a large range is divided with looks at the query between its passes.
        interruptibleSort(begin, end, [](const Point & left, const Point & right) { return lessPoint(left, right); });
        return;
    }

    /// The order of equal points must be the one of this very `std::sort`, so the range cannot be divided before it
    /// as `interruptibleSort` does: the comparison counts the steps instead. It costs a part of the time of the sort,
    /// and only for the coordinates that are not plain, which are rare. If the query is cancelled, the points are left
    /// in an unspecified state in the memory of the result, which is not returned then.
    std::sort(begin, end, [](const Point & left, const Point & right)
    {
        checkInterrupt();
        return lessPoint(left, right);
    });
}

/// The Graham scan of one side of the hull: `begin` points to the leftmost point, then go the candidates in the order
/// of `lessPoint`, then the rightmost point; `end` is the end of them. A point stays if it is strictly to the left
/// (for the upper side, `factor` is 1) or to the right (for the lower side, `factor` is -1) of the line from the previous
/// remaining point to the next one. The remaining points are written to the same memory; returns the end of them.
template <int factor>
Point * scanHalfHull(Point * begin, Point * end)
{
    Point * top = begin;
    forEachIndexWithInterrupt(1, static_cast<size_t>(end - begin), [&](size_t i)
    {
        const Point p = begin[i];
        while (top != begin && factor * sideExact(top[-1], p, *top) <= 0)
            --top;
        ++top;
        *top = p;
    });
    return top + 1;
}

/// Makes the ring from the candidates, in the same memory, which begins at `buffer`. Returns the end of the ring.
Point * makeRing(const Candidates & candidates, Point * buffer)
{
    sortCandidates(candidates.upper_begin, candidates.upper_end, candidates.plain);
    sortCandidates(candidates.lower_begin, candidates.lower_end, candidates.plain);

    /// Each side goes from the leftmost point to the rightmost one.
    candidates.upper_begin[-1] = candidates.left;
    *candidates.upper_end = candidates.right;
    candidates.lower_begin[-1] = candidates.left;
    *candidates.lower_end = candidates.right;
    Point * out = scanHalfHull<1>(candidates.upper_begin - 1, candidates.upper_end + 1);
    Point * const lower_hull_begin = candidates.lower_begin - 1;
    Point * const lower_hull_end = scanHalfHull<-1>(lower_hull_begin, candidates.lower_end + 1);

    /// After the upper side, which ends with the rightmost point, goes the lower side backwards, without the rightmost point.
    /// It is moved towards the beginning of the memory, so it is reversed in place first.
    reverseWithInterrupt(lower_hull_begin, lower_hull_end - 1);
    const size_t lower_hull_size = static_cast<size_t>(lower_hull_end - 1 - lower_hull_begin);
    forEachIndexWithInterrupt(0, lower_hull_size, [&](size_t i) { out[i] = lower_hull_begin[i]; });
    out += lower_hull_size;

    /// A ring has at least four points.
    if (out - buffer < 4)
    {
        *out = candidates.left;
        ++out;
    }

    return out;
}

}

void convexHull(const GeometryView & geometry, Ring & hull)
{
    hull.clear();

    size_t count = 0;
    const Point * first = nullptr;
    forEachRange(geometry, [&](PointsView points)
    {
        if (!first)
            first = points.data();
        count += points.size();
    });

    if (count == 0)
        return;

    resizeWithInterrupt(hull, count + 4);
    Point * const buffer = hull.data();
    Candidates candidates;

    if (count >= min_count_for_inner_region && !looksLikeConvexRing(geometry, count)
        && selectPlainCandidates(geometry, *first, count, buffer, candidates))
    {
        const Point * const end = makeRing(candidates, buffer);

        /// A vertex with a zero coordinate can be equal to a point with the zero of the other sign,
        /// and which of them is taken depends on the order of the points. Then everything is done again, as Boost.Geometry does.
        auto has_zero = [](const Point & p) { return p.x == 0 || p.y == 0; };
        bool vertex_has_zero = false;
        if (candidates.has_negative_zeros)
        {
            vertex_has_zero = std::any_of(static_cast<const Point *>(buffer), end, has_zero);
            checkInterruptAfterPass(static_cast<size_t>(end - buffer));
        }
        if (!vertex_has_zero)
        {
            hull.resize(static_cast<size_t>(end - buffer));
            return;
        }
    }

    if (!selectCandidates(geometry, *first, count, buffer, candidates))
    {
        hull.clear();
        return;
    }

    hull.resize(static_cast<size_t>(makeRing(candidates, buffer) - buffer));
}

}
