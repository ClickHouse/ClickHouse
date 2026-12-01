#include <Common/Geometry/Enrich.h>

#include <Common/Geometry/EnrichStrategies.h>
#include <Common/Geometry/Math.h>
#include <Common/Geometry/Side.h>

#include <Common/Exception.h>
#include <base/defines.h>

#include <algorithm>
#include <cmath>
#include <compare>
#include <cstddef>
#include <iterator>
#include <limits>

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

/// A vector of plain elements, whose first `inline_capacity` elements are stored in place: most overlays have
/// a few turns, and they should need no allocation.
template <typename T, size_t inline_capacity>
class ScratchVector
{
public:
    ScratchVector() = default; /// NOLINT(cppcoreguidelines-pro-type-member-init): the elements are written before they are read.
    ScratchVector(const ScratchVector &) = delete;
    ScratchVector & operator=(const ScratchVector &) = delete;

    void push_back(const T & value) /// NOLINT(readability-identifier-naming)
    {
        if (count == capacity)
            grow(capacity * 2);
        items[count] = value;
        ++count;
    }

    /// New elements are not initialized.
    void resize(size_t new_size)
    {
        if (new_size > capacity)
            grow(new_size);
        count = new_size;
    }

    void clear() { count = 0; }

    size_t size() const { return count; }
    bool empty() const { return count == 0; }

    T * begin() { return items; }
    T * end() { return items + count; }
    const T * begin() const { return items; }
    const T * end() const { return items + count; }

    T & operator[](size_t index) { return items[index]; }
    const T & operator[](size_t index) const { return items[index]; }
    T & back() { return items[count - 1]; }

private:
    void grow(size_t new_capacity)
    {
        Vector<T> new_heap(new_capacity);
        std::copy(items, items + count, new_heap.data());
        heap.swap(new_heap);
        items = heap.data();
        capacity = new_capacity;
    }

    T inline_items[inline_capacity];
    Vector<T> heap;
    T * items = inline_items;
    size_t count = 0;
    size_t capacity = inline_capacity;
};


/** Sorting.
  *
  * Boost.Geometry sorts with `std::sort` in three places of this stage, and in each of them the result can depend on
  * the algorithm of `std::sort`, not only on the comparison:
  * - the comparison has ties (the turns are sorted by `y` alone; connections of a cluster along the same line
  *   are equivalent), and what is done next depends on the order of equivalent elements;
  * - the comparison is not always an ordering: it is made of equalities with a tolerance and of sides of points
  *   relative to segments, which are not transitive in degenerate configurations (invalid polygons mostly).
  *
  * So the same result needs the same algorithm, and `std::sort` is called here in the same way: for the same sequence
  * of answers of the comparison it makes the same permutation (the algorithm depends neither on the type of
  * the elements nor on the type of the iterator, for comparisons that are not `std::less` of numbers).
  *
  * But `std::sort` requires an ordering. With a comparison that is not one, its behaviour is undefined: implementations
  * leave the range (and the hardened libc++ aborts). So it is called only if
  * - the comparison is known to be an ordering of the range, or
  * - the range is so short that every implementation sorts it by insertion or by a network of comparisons, which stay
  *   in the range whatever the comparison answers; the iterators are checked in this case, so this does not
  *   depend on the implementation.
  * Otherwise (a long range and a comparison that is not an ordering of it) the result of Boost.Geometry is not
  * defined, and the range is sorted here by a merge sort, which needs nothing from the comparison.
  */

/// A stable sort that needs nothing from the comparison: it stays within the range whatever the comparison answers.
template <typename T, typename Less>
void insertionSort(T * begin, T * end, Less && less)
{
    for (T * current = begin + 1; current < end; ++current)
    {
        if (!less(*current, *(current - 1)))
            continue;

        T value = *current;
        T * position = current;
        do
        {
            *position = *(position - 1);
            --position;
        } while (position > begin && less(value, *(position - 1)));
        *position = value;
    }
}

/// Ranges up to this size are sorted by insertion (or by a network of comparisons) in the implementations
/// of `std::sort`: up to 16 elements in libstdc++, up to 23 in libc++.
constexpr size_t max_size_for_insertion_sort = 16;

/// The same for long ranges: a merge sort. `buffer` has the size of the range.
template <typename T, typename Less>
void mergeSort(T * begin, T * end, T * buffer, Less && less)
{
    const size_t size = end - begin;
    if (size <= max_size_for_insertion_sort)
    {
        insertionSort(begin, end, less);
        return;
    }

    T * middle = begin + size / 2;
    mergeSort(begin, middle, buffer, less);
    mergeSort(middle, end, buffer, less);

    T * left = begin;
    T * right = middle;
    T * out = buffer;
    while (left < middle && right < end)
    {
        if (less(*right, *left))
            *out++ = *right++;
        else
            *out++ = *left++;
    }
    out = std::copy(left, middle, out);
    out = std::copy(right, end, out);
    std::copy(buffer, out, begin);
}

/// `std::sort` has left the range or does not stop.
struct StdSortFailure
{
};

/// An iterator over an array that does not let an algorithm read or write outside of it.
template <typename T>
class CheckedIterator
{
public:
    using iterator_category = std::random_access_iterator_tag;
    using value_type = T;
    using difference_type = std::ptrdiff_t;
    using pointer = T *;
    using reference = T &;

    CheckedIterator() = default;
    CheckedIterator(T * data_, difference_type size_, difference_type position_) : data(data_), size(size_), position(position_) {}

    reference operator*() const
    {
        if (position < 0 || position >= size)
            throw StdSortFailure();
        return data[position];
    }

    pointer operator->() const { return &**this; }
    reference operator[](difference_type offset) const { return *(*this + offset); }

    CheckedIterator & operator++()
    {
        ++position;
        return *this;
    }

    CheckedIterator operator++(int)
    {
        CheckedIterator res = *this;
        ++position;
        return res;
    }

    CheckedIterator & operator--()
    {
        --position;
        return *this;
    }

    CheckedIterator operator--(int)
    {
        CheckedIterator res = *this;
        --position;
        return res;
    }

    CheckedIterator & operator+=(difference_type offset)
    {
        position += offset;
        return *this;
    }

    CheckedIterator & operator-=(difference_type offset)
    {
        position -= offset;
        return *this;
    }

    friend CheckedIterator operator+(CheckedIterator it, difference_type offset) { return it += offset; }
    friend CheckedIterator operator+(difference_type offset, CheckedIterator it) { return it += offset; }
    friend CheckedIterator operator-(CheckedIterator it, difference_type offset) { return it -= offset; }
    friend difference_type operator-(const CheckedIterator & left, const CheckedIterator & right) { return left.position - right.position; }
    friend bool operator==(const CheckedIterator & left, const CheckedIterator & right) { return left.position == right.position; }
    friend auto operator<=>(const CheckedIterator & left, const CheckedIterator & right) { return left.position <=> right.position; }

private:
    T * data = nullptr;
    difference_type size = 0;
    difference_type position = 0;
};

/// `std::sort` of a short range with a comparison that is possibly not an ordering.
/// Returns false if it has gone wrong; the contents of the range are unspecified then.
template <typename T, typename Less>
bool tryStdSortOfShortRange(T * data, size_t size, Less && less)
{
    chassert(size <= max_size_for_insertion_sort);

    /// An insertion sort makes less than `size * size / 2` comparisons.
    size_t comparisons_left = max_size_for_insertion_sort * max_size_for_insertion_sort;
    try
    {
        const auto difference = static_cast<std::ptrdiff_t>(size);
        std::sort(CheckedIterator<T>(data, difference, 0), CheckedIterator<T>(data, difference, difference), [&](const T & left, const T & right)
        {
            if (comparisons_left == 0)
                throw StdSortFailure();
            --comparisons_left;
            return less(left, right);
        });
        return true;
    }
    catch (const StdSortFailure &)
    {
        return false;
    }
}


/// Whether two points are at the same location for the overlay: the difference of the coordinates is within
/// 100 machine epsilons, relative to the largest magnitude of the coordinates (but not less than 1).
/// The value of 100 is the one that Boost.Geometry found to be large enough for the turns of one location to be found
/// equal, and small enough not to take a neighbouring vertex for the location itself when directions are measured from it.
/// The coordinates are compared as numbers in every coordinate system.
constexpr Float64 approximately_equals_multiplier = 100;

inline bool approximatelyEquals(Float64 ax, Float64 ay, Float64 bx, Float64 by)
{
    const Float64 factor = Math::toleranceFactor(ax, bx, ay, by) * approximately_equals_multiplier;
    return Math::equalsByFactor(ax, bx, factor) && Math::equalsByFactor(ay, by, factor);
}

inline bool approximatelyEquals(const Point & a, const Point & b)
{
    return approximatelyEquals(a.x, a.y, b.x, b.y);
}


/// The rings of the two geometries, as the operations of the turns refer to them.
struct Sources
{
    const ArealGeometry * geometries[2];
    bool reversed[2];

    PointsView ring(const SegmentId & id) const
    {
        const ArealGeometry & geometry = *geometries[id.source_index];
        return geometry.ring(static_cast<size_t>(geometry.ringPosition(id.multi_index, id.ring_index))).points;
    }

    /// The number of segments of the ring.
    Int64 segmentCount(const SegmentId & id) const
    {
        return static_cast<Int64>(ring(id).size()) - 1;
    }

    /// The point of the ring that is `offset` points after the first point of the segment (before it,
    /// if `offset` is negative), going around the ring.
    Point segmentPoint(const SegmentId & id, Int64 offset) const
    {
        const PointsView points = ring(id);
        const Int64 segment_count = static_cast<Int64>(points.size()) - 1;
        Int64 target = (id.segment_index + offset) % segment_count;
        if (target < 0)
            target += segment_count;
        return reversed[id.source_index] ? points[points.size() - 1 - target] : points[target];
    }

    /// How many segments further along the ring `second` is than `first`. Both are segments of the same ring.
    Int64 segmentDistance(const SegmentId & first, const SegmentId & second) const
    {
        const Int64 result = static_cast<Int64>(second.segment_index) - first.segment_index;
        if (second.segment_index >= first.segment_index)
            return result;
        return segmentCount(first) + result;
    }

    /// `second` is the same segment as `first` or the next one of the same ring.
    bool isConsecutive(const SegmentId & first, const SegmentId & second) const
    {
        return first.source_index == second.source_index && first.ring_index == second.ring_index
            && first.multi_index == second.multi_index && segmentDistance(first, second) <= 1;
    }

    /// The position of the ring among the rings of both geometries: its order is the order of
    /// (`source_index`, `multi_index`, `ring_index`).
    UInt64 ringOrdinal(const SegmentId & id) const
    {
        const UInt64 position = static_cast<UInt64>(geometries[id.source_index]->ringPosition(id.multi_index, id.ring_index));
        return id.source_index == 0 ? position : geometries[0]->ringCount() + position;
    }
};

/// The stage reads the points of segments by the identifiers kept in the turns, so the identifiers are checked once.
void checkTurns(const Sources & sources, const Turns & turns)
{
    if (turns.size() > std::numeric_limits<UInt32>::max() / 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Too many turns in an overlay of geometries: {}", turns.size());

    for (const Turn & turn : turns)
    {
        for (const TurnOperation & op : turn.operations)
        {
            const SegmentId & id = op.seg_id;
            bool valid = id.source_index == 0 || id.source_index == 1;
            if (valid)
            {
                const ArealGeometry & geometry = *sources.geometries[id.source_index];
                const Int64 position = geometry.ringPosition(id.multi_index, id.ring_index);
                valid = position >= 0 && id.segment_index >= 0
                    && static_cast<size_t>(id.segment_index) + 1 < geometry.ring(static_cast<size_t>(position)).points.size();
            }
            if (!valid)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "A turn of an overlay refers to the segment {}:{}:{}:{} that does not exist",
                    id.source_index, id.multi_index, id.ring_index, id.segment_index);
        }
    }
}


/// Clusters: sets of turns at the same location.

struct SweepPoint
{
    Float64 x;
    Float64 y;
    UInt32 turn_index;
};

struct ClusterSeed
{
    Float64 x;
    Float64 y;
};

/// Finds the clusters and gives their ids to the turns.
///
/// The turns are visited from top to bottom, and each one is compared to the turns below it that are close enough.
/// A cluster is represented by the point of the turn that started it; a turn that has an equal turn below it
/// joins (together with all turns below that are equal to it) the first cluster whose representative point is equal
/// to its point, or starts a new one. As the equality has a tolerance, it is not transitive, so:
/// - a turn can be in more than one cluster (its `cluster_id` is the one of the last of them);
/// - the result depends on the order of the visits, including the order of turns with the same `y`.
///
/// The ids of the clusters (which decide the order of everything done cluster by cluster later) are
/// the numbers of the clusters in the order of their creation, so they depend on the order of turns with the same `y`
/// as well. Boost.Geometry orders the turns with `std::sort` by `y` alone, so the order of the turns with the same `y`
/// is whatever the algorithm of `std::sort` makes of the initial order (the order of turn indices). The same call
/// is made here: the same sequence of comparisons gives the same order.
void getClusters(Turns & turns, TurnClusters & clusters)
{
    ScratchVector<SweepPoint, 32> points;
    bool has_nan = false;
    for (size_t i = 0; i < turns.size(); ++i)
    {
        Turn & turn = turns[i];
        turn.cluster_id = -1;
        if (turn.discarded)
            continue;
        points.push_back(SweepPoint{turn.point.x, turn.point.y, static_cast<UInt32>(i)});
        has_nan |= std::isnan(turn.point.x) || std::isnan(turn.point.y);
    }

    const size_t size = points.size();
    if (size < 2)
        return;

    if (!has_nan)
    {
        std::sort(points.begin(), points.end(), [](const SweepPoint & left, const SweepPoint & right) { return left.y > right.y; });
    }
    else
    {
        /// A comparison with NaN is not an ordering. Such points are equal to nothing; they go to the end.
        std::sort(points.begin(), points.end(), [](const SweepPoint & left, const SweepPoint & right)
        {
            const bool left_nan = std::isnan(left.y);
            const bool right_nan = std::isnan(right.y);
            if (left_nan != right_nan)
                return right_nan;
            if (!left_nan && left.y != right.y)
                return left.y > right.y;
            return left.turn_index < right.turn_index;
        });
    }

    ScratchVector<ClusterSeed, 16> seeds;
    /// (the number of the cluster, the index of the turn) as one number.
    ScratchVector<UInt64, 64> memberships;

    /// Turns that are further apart in `y` than this are not compared, whatever the tolerance of the equality is.
    constexpr Float64 max_distance = 1 / approximately_equals_multiplier;
    /// Equal points do not differ in a coordinate by more than this multiplied by the largest magnitude of
    /// the coordinates of one of them (and 1): the tolerance of the equality with a margin for what
    /// the other point adds to the magnitude.
    constexpr Float64 relative_reach = 128 * std::numeric_limits<Float64>::epsilon();

    for (size_t i = 0; i + 1 < size; ++i)
    {
        const SweepPoint & first = points[i];
        const Float64 reach = relative_reach * std::max(std::max(std::fabs(first.x), std::fabs(first.y)), 1.0);
        const Float64 max_distance_of_equal = std::min(max_distance, reach);

        Int64 cluster = -1;
        for (size_t j = i + 1; j < size; ++j)
        {
            const SweepPoint & second = points[j];
            if (first.y - second.y > max_distance_of_equal)
                break;
            if (!approximatelyEquals(first.x, first.y, second.x, second.y))
                continue;

            if (cluster < 0)
            {
                /// The first of the clusters with an equal representative point. The representative points are
                /// in descending order of `y`, so only the last clusters can have an equal one.
                for (size_t k = seeds.size(); k > 0; --k)
                {
                    const ClusterSeed & seed = seeds[k - 1];
                    if (!has_nan && seed.y - first.y > reach)
                        break;
                    if (approximatelyEquals(seed.x, seed.y, first.x, first.y))
                        cluster = static_cast<Int64>(k - 1);
                }

                if (cluster < 0)
                {
                    cluster = static_cast<Int64>(seeds.size());
                    seeds.push_back(ClusterSeed{first.x, first.y});
                }
                memberships.push_back((static_cast<UInt64>(cluster) << 32) | first.turn_index);
            }
            memberships.push_back((static_cast<UInt64>(cluster) << 32) | second.turn_index);
        }
    }

    if (seeds.empty())
        return;

    std::sort(memberships.begin(), memberships.end());
    const UInt64 * memberships_end = std::unique(memberships.begin(), memberships.end());

    clusters.resize(seeds.size());
    const UInt64 * position = memberships.begin();
    for (size_t k = 0; k < clusters.size(); ++k)
    {
        const UInt64 * cluster_end = position;
        while (cluster_end != memberships_end && (*cluster_end >> 32) == k)
            ++cluster_end;

        TurnCluster & cluster = clusters[k];
        cluster.id = static_cast<Int64>(k + 1);
        cluster.turn_indices.reserve(cluster_end - position);
        for (; position != cluster_end; ++position)
        {
            const Int64 turn_index = static_cast<Int64>(*position & 0xFFFFFFFF);
            cluster.turn_indices.push_back(turn_index);
            turns[turn_index].cluster_id = cluster.id;
        }
    }
}


/// Start turns are made in case the turn at the end of the previous segment is missed. Usually it is not missed:
/// then there are two turns for one location, and one of them has to go.

/// `turn` and `start_turn` are the turns of the same two rings at consecutive segments.
bool isCorrespondingTurn(const Sources & sources, const Turn & turn, const Turn & start_turn)
{
    size_t count = 0;
    for (size_t i = 0; i < 2; ++i)
    {
        for (size_t j = 0; j < 2; ++j)
        {
            if (sources.isConsecutive(turn.operations[i].seg_id, start_turn.operations[j].seg_id)
                && sources.isConsecutive(turn.operations[1 - i].seg_id, start_turn.operations[1 - j].seg_id))
                ++count;
        }
    }
    /// An intersection is on exactly two rings, and the corresponding turn is on the same two rings.
    return count == 2;
}

struct StartTurn
{
    /// The polygon and the ring of one of the operations (but not the geometry).
    UInt64 multi_and_ring;
    UInt32 turn_index;

    static UInt64 key(const SegmentId & id)
    {
        return (static_cast<UInt64>(static_cast<UInt32>(id.multi_index)) << 32) | static_cast<UInt32>(id.ring_index);
    }
};

void discardDuplicateStartTurns(const Sources & sources, Turns & turns)
{
    ScratchVector<StartTurn, 16> start_turns;
    for (size_t i = 0; i < turns.size(); ++i)
    {
        if (turns[i].method != TurnMethod::Start)
            continue;
        for (const TurnOperation & op : turns[i].operations)
            start_turns.push_back(StartTurn{StartTurn::key(op.seg_id), static_cast<UInt32>(i)});
    }

    auto less = [](const StartTurn & left, const StartTurn & right)
    {
        return left.multi_and_ring != right.multi_and_ring ? left.multi_and_ring < right.multi_and_ring : left.turn_index < right.turn_index;
    };
    std::sort(start_turns.begin(), start_turns.end(), less);

    for (Turn & turn : turns)
    {
        /// A turn that crosses has no corresponding turn.
        if (turn.method == TurnMethod::Crosses || turn.method == TurnMethod::Start)
            continue;

        const bool is_touch = turn.method == TurnMethod::Touch;
        for (const TurnOperation & op : turn.operations)
        {
            const UInt64 key = StartTurn::key(op.seg_id);
            const StartTurn * candidate = std::lower_bound(start_turns.begin(), start_turns.end(), StartTurn{key, 0}, less);
            for (; candidate != start_turns.end() && candidate->multi_and_ring == key; ++candidate)
            {
                Turn & start_turn = turns[candidate->turn_index];
                if (start_turn.cluster_id == turn.cluster_id && isCorrespondingTurn(sources, turn, start_turn))
                {
                    /// The start turn is discarded, unless the other one is a touch: then the start turn is used.
                    (is_touch ? turn : start_turn).discarded = true;
                }
            }
        }
    }
}

/// A turn that touches at the end of a segment, and a turn on the next segment that touches in its interior,
/// with the same segment of the other ring: one segment would touch the next one in its middle. This is not possible
/// geometrically and comes from the rounding. The second turn is discarded.
void discardTouchInteriorAfterTouchTurns(const Sources & sources, Turns & turns)
{
    using SegmentPair = std::pair<SegmentId, SegmentId>;
    ScratchVector<SegmentPair, 16> touches;
    for (const Turn & turn : turns)
        if (turn.method == TurnMethod::Touch)
            touches.push_back(SegmentPair(turn.operations[0].seg_id, turn.operations[1].seg_id));
    std::sort(touches.begin(), touches.end());

    /// The previous segment of the ring; false if the ring has only this segment.
    auto previous_segment = [&](SegmentId & id)
    {
        const Int64 segment_count = sources.segmentCount(id);
        if (segment_count <= 1)
            return false;
        id.segment_index = id.segment_index == 0 ? static_cast<Int32>(segment_count - 1) : id.segment_index - 1;
        return true;
    };

    for (Turn & turn : turns)
    {
        if (turn.method != TurnMethod::TouchInterior)
            continue;

        /// A touch with the same segment for one of the operations and the previous segment for the other one.
        for (size_t i = 0; i < 2 && !turn.discarded; ++i)
        {
            SegmentPair wanted(turn.operations[0].seg_id, turn.operations[1].seg_id);
            if (previous_segment(i == 0 ? wanted.first : wanted.second) && std::binary_search(touches.begin(), touches.end(), wanted))
                turn.discarded = true;
        }
    }
}

void discardDuplicateTurns(const Sources & sources, Turns & turns)
{
    size_t start_count = 0;
    size_t touch_count = 0;
    size_t touch_interior_count = 0;
    for (const Turn & turn : turns)
    {
        start_count += turn.method == TurnMethod::Start;
        touch_count += turn.method == TurnMethod::Touch;
        touch_interior_count += turn.method == TurnMethod::TouchInterior;
    }

    if (start_count > 0)
        discardDuplicateStartTurns(sources, turns);
    if (touch_count > 0 && touch_interior_count > 0)
        discardTouchInteriorAfterTouchTurns(sources, turns);
}


/// 1 if the point is inside the ring, 0 if it is on its boundary, -1 if it is outside.
template <typename CS>
int pointInRing(const Point & point, PointsView ring)
{
    if (ring.size() < 4)
        return -1;

    typename Winding<CS>::State state;
    for (size_t i = 1; i < ring.size(); ++i)
        if (!Winding<CS>::apply(point, ring[i - 1], ring[i], state))
            break;
    return Winding<CS>::result(state);
}

/// The same for a geometry: for the first of its polygons that has the point inside its exterior ring or on it.
/// (So the answer for a point on the common boundary of two polygons, or inside two overlapping polygons,
/// is the one for the first polygon.)
template <typename CS>
int pointInGeometry(const Point & point, const ArealGeometry & geometry)
{
    size_t position = 0;
    for (size_t polygon = 0; polygon < geometry.polygonCount(); ++polygon)
    {
        const size_t interior_count = geometry.interiorRingCount(static_cast<Int32>(polygon));
        int code = pointInRing<CS>(point, geometry.ring(position).points);
        if (code == 1)
        {
            for (size_t i = 1; i <= interior_count; ++i)
            {
                const int interior_code = pointInRing<CS>(point, geometry.ring(position + i).points);
                if (interior_code != -1)
                {
                    code = -interior_code;
                    break;
                }
            }
        }
        if (code >= 0)
            return code;
        position += 1 + interior_count;
    }
    return -1;
}

/// For a turn of a geometry with itself: it is within the other geometry, in the sense that makes it a turn
/// of the intersection. For a difference the second geometry is taken inside out.
template <typename CS>
bool isSelfTurnWithinOther(OverlayType type, const Sources & sources, const Turn & turn)
{
    if (turn.operations[0].seg_id.source_index == 0)
    {
        const int code = pointInGeometry<CS>(turn.point, *sources.geometries[1]);
        return type == OverlayType::Difference ? code < 0 : code > 0;
    }
    return pointInGeometry<CS>(turn.point, *sources.geometries[0]) > 0;
}

/// Removes the discarded turns from the clusters, and then the clusters of one turn.
/// A cluster that has lost all its turns stays (with its id), as it does in Boost.Geometry.
void cleanupClusters(Turns & turns, TurnClusters & clusters)
{
    for (TurnCluster & cluster : clusters)
        std::erase_if(cluster.turn_indices, [&](Int64 index) { return turns[index].discarded; });

    std::erase_if(clusters, [&](const TurnCluster & cluster)
    {
        if (cluster.turn_indices.size() != 1)
            return false;
        turns[cluster.turn_indices.front()].cluster_id = -1;
        return true;
    });
}

/// Marks the turns that the traversal must not use.
template <typename CS>
void discardTurns(OverlayType type, const Sources & sources, Turns & turns, TurnClusters & clusters)
{
    discardDuplicateTurns(sources, turns);

    const TurnOperationType target_operation = type == OverlayType::Union ? TurnOperationType::Union : TurnOperationType::Intersection;
    const TurnOperationType opposite_operation = type == OverlayType::Union ? TurnOperationType::Intersection : TurnOperationType::Union;

    bool has_self_turns = false;
    for (Turn & turn : turns)
    {
        const bool is_self = turn.isSelf();
        has_self_turns |= is_self;

        /// A union does not go through the turns where both boundaries bound the intersection, and vice versa.
        /// Of the turns of a geometry with itself, only the ones of the target operation are kept
        /// (in a cluster they all are needed to find out what the cluster looks like).
        if (turn.both(TurnOperationType::None) || turn.both(opposite_operation) || turn.both(TurnOperationType::Blocked)
            || (is_self && !turn.isClustered() && !turn.both(target_operation)))
        {
            turn.discarded = true;
            turn.cluster_id = -1;
        }
    }

    if (has_self_turns)
    {
        if (type == OverlayType::Union)
        {
            /// Where a geometry touches itself inside the other geometry, there is no boundary of the union.
            for (Turn & turn : turns)
                if (!turn.discarded && turn.isSelf() && isSelfTurnWithinOther<CS>(type, sources, turn))
                    turn.discarded = true;
        }
        else
        {
            /// A cluster of turns of a geometry with itself that is not within the other geometry is not a part
            /// of the intersection.
            for (const TurnCluster & cluster : clusters)
            {
                if (cluster.turn_indices.empty())
                    continue;
                bool is_self_cluster = true;
                for (Int64 index : cluster.turn_indices)
                    is_self_cluster &= turns[index].isSelf();
                if (!is_self_cluster)
                    continue;

                if (!isSelfTurnWithinOther<CS>(type, sources, turns[cluster.turn_indices.front()]))
                    for (Int64 index : cluster.turn_indices)
                        turns[index].discarded = true;
            }

            /// The same for a single turn, but it stays: it cannot start a ring but can be passed.
            for (Turn & turn : turns)
            {
                if (!turn.discarded && turn.isSelf() && !isSelfTurnWithinOther<CS>(type, sources, turn))
                {
                    turn.operations[0].enriched.startable = false;
                    turn.operations[1].enriched.startable = false;
                }
            }
        }
    }

    cleanupClusters(turns, clusters);
}


/// The next turn of every operation along its ring.

struct RingOperation
{
    /// The ring (see `ringOrdinal`) in the high half and the segment in the low half:
    /// the order of the identifiers of segments.
    UInt64 segment_key;
    /// The position on the segment: `SegmentRatio::approximation`, with NaN replaced.
    Float64 approximation;
    UInt32 turn_index;
    UInt8 operation_index;
    bool discarded;
};

/// The order of two operations on the same segment along the segment.
template <typename CS>
struct LessOnSegment
{
    const Sources & sources;
    const Turns & turns;

    bool operator()(const RingOperation & left, const RingOperation & right) const
    {
        const Turn & left_turn = turns[left.turn_index];
        const Turn & right_turn = turns[right.turn_index];
        const TurnOperation & left_op = left_turn.operations[left.operation_index];
        const TurnOperation & right_op = right_turn.operations[right.operation_index];

        if (!(left_op.fraction == right_op.fraction))
            return left_op.fraction < right_op.fraction;

        /// The same position (the distance between the turns is zero due to the precision).

        /// Two real crossings: the segments that cross this one are compared to each other.
        if (left_turn.method == TurnMethod::Crosses && right_turn.method == TurnMethod::Crosses)
            return lessByRelativeOrder(left, right);

        const bool left_both_blocked = left_turn.both(TurnOperationType::Blocked);
        const bool right_both_blocked = right_turn.both(TurnOperationType::Blocked);
        if (left_both_blocked != right_both_blocked)
            return left_both_blocked;

        const bool left_both_union = left_turn.both(TurnOperationType::Union);
        const bool right_both_union = right_turn.both(TurnOperationType::Union);
        if (left_both_union != right_both_union)
            return left_both_union;

        return left.turn_index < right.turn_index;
    }

    bool lessByRelativeOrder(const RingOperation & left, const RingOperation & right) const
    {
        const SegmentId & subject_id = turns[left.turn_index].operations[left.operation_index].seg_id;
        const SegmentId & left_other_id = turns[left.turn_index].operations[1 - left.operation_index].seg_id;
        const SegmentId & right_other_id = turns[right.turn_index].operations[1 - right.operation_index].seg_id;

        const Point pi = sources.segmentPoint(subject_id, 0);
        const Point pj = sources.segmentPoint(subject_id, 1);
        const Point ri = sources.segmentPoint(left_other_id, 0);
        const Point rj = sources.segmentPoint(left_other_id, 1);
        const Point si = sources.segmentPoint(right_other_id, 0);
        const Point sj = sources.segmentPoint(right_other_id, 1);

        const int side_rj_p = Side<CS>::apply(pi, pj, rj);
        const int side_sj_p = Side<CS>::apply(pi, pj, sj);

        /// The one that turns left goes last.
        if (side_rj_p != side_sj_p)
            return side_rj_p < side_sj_p;

        const int side_sj_r = Side<CS>::apply(ri, rj, sj);
        const int side_rj_s = Side<CS>::apply(si, sj, rj);

        /// If both turn left, the one that turns more goes last. If both turn right, it does not matter:
        /// the same is done.
        if (side_rj_s != side_sj_r)
            return side_rj_s < side_sj_r;

        return left.turn_index < right.turn_index;
    }
};

/// The operations of one ring in the order along the ring: gives every operation the next one.
/// Operations of discarded turns are in the list, but nothing travels to them and they travel nowhere.
void assignTravelTargetsOnRing(const RingOperation * operations, size_t size, Turns & turns)
{
    auto following = [size](size_t position) { return position + 1 == size ? 0 : position + 1; };

    for (size_t index = 0; index < size; ++index)
    {
        const RingOperation & indexed = operations[index];
        if (indexed.discarded)
            continue;

        Turn & turn = turns[indexed.turn_index];
        TurnOperation & op = turn.operations[indexed.operation_index];

        size_t skipped_count = 0;
        auto advance = [&](size_t position)
        {
            size_t result = following(position);
            while (operations[result].discarded)
            {
                result = following(result);
                if (!turns[operations[result].turn_index].is_traversable)
                    ++skipped_count;
            }
            return result;
        };

        size_t next_index = advance(index);

        /// The next turn is after the cluster: other turns of the same cluster on the same segment are passed.
        if (turn.isClustered())
        {
            while (turn.cluster_id == turns[operations[next_index].turn_index].cluster_id
                && indexed.segment_key == operations[next_index].segment_key
                && indexed.turn_index != operations[next_index].turn_index)
            {
                next_index = advance(next_index);
            }
        }

        /// The next turn cannot be reached. The turn itself is not discarded: its other operation can be of use.
        if (skipped_count > 0)
            continue;

        op.enriched.travels_to_ip_index = operations[next_index].turn_index;
        op.enriched.travels_to_vertex_index = static_cast<Int64>(operations[next_index].segment_key & 0xFFFFFFFF);
    }
}

/// Orders the operations of every ring along the ring and gives every operation the next one.
///
/// The order is the one of the comparison of Boost.Geometry: by the segment, then by the position on the segment
/// (equal within a tolerance), then by rules for turns at the same position. Where this comparison is an ordering,
/// it has no ties, so every sorting algorithm gives the same result, and a cheaper way than a sort by this comparison
/// is taken: the operations are sorted by the segment and by the approximate position (a plain ordering of numbers),
/// which is the final order for the operations whose approximate positions differ enough; only the operations of
/// a segment whose approximate positions are close to each other are sorted by the full comparison.
///
/// The comparison is not always an ordering: at the same position a crossing is compared with another crossing
/// by the sides of the segments, and with a turn of another kind by the indices of the turns, and the equality of
/// positions has a tolerance. Then the result of Boost.Geometry is whatever `std::sort` makes of it, and the same
/// is done here if `std::sort` can be called (see the comment about sorting).
template <typename CS>
void assignTravelTargets(const Sources & sources, Turns & turns)
{
    ScratchVector<RingOperation, 64> operations;
    operations.resize(turns.size() * 2);
    for (size_t i = 0; i < turns.size(); ++i)
    {
        const Turn & turn = turns[i];
        for (size_t j = 0; j < 2; ++j)
        {
            const TurnOperation & op = turn.operations[j];
            RingOperation & item = operations[i * 2 + j];
            item.segment_key = (sources.ringOrdinal(op.seg_id) << 32) | static_cast<UInt32>(op.seg_id.segment_index);
            item.approximation = std::isnan(op.fraction.approximation) ? std::numeric_limits<Float64>::infinity() : op.fraction.approximation;
            item.turn_index = static_cast<UInt32>(i);
            item.operation_index = static_cast<UInt8>(j);
            item.discarded = turn.discarded;
        }
    }

    std::sort(operations.begin(), operations.end(), [](const RingOperation & left, const RingOperation & right)
    {
        if (left.segment_key != right.segment_key)
            return left.segment_key < right.segment_key;
        if (left.approximation != right.approximation)
            return left.approximation < right.approximation;
        if (left.turn_index != right.turn_index)
            return left.turn_index < right.turn_index;
        return left.operation_index < right.operation_index;
    });

    /// Positions that are further apart than this are compared by their approximations (see `SegmentRatio`).
    constexpr Float64 min_distance_of_distinct = 50;
    const LessOnSegment<CS> less_on_segment{sources, turns};
    Vector<RingOperation> buffer;

    const size_t size = operations.size();
    for (size_t ring_begin = 0; ring_begin < size;)
    {
        size_t ring_end = ring_begin + 1;
        while (ring_end < size && (operations[ring_end].segment_key >> 32) == (operations[ring_begin].segment_key >> 32))
            ++ring_end;

        RingOperation * ring = &operations[ring_begin];
        const size_t ring_size = ring_end - ring_begin;

        /// Runs of operations of one segment with close approximate positions.
        bool is_ordering = true;
        for (size_t begin = 0; begin < ring_size;)
        {
            size_t end = begin + 1;
            while (end < ring_size && ring[end].segment_key == ring[begin].segment_key
                && !(ring[end].approximation - ring[end - 1].approximation >= min_distance_of_distinct))
                ++end;

            if (end - begin > max_size_for_insertion_sort)
            {
                buffer.resize(end - begin);
                mergeSort(ring + begin, ring + end, buffer.data(), less_on_segment);
            }
            else if (end - begin > 1)
            {
                insertionSort(ring + begin, ring + end, less_on_segment);

                /// The comparison of two operations is consistent with itself, so only three or more of them
                /// can be compared in a way that is not an ordering. It is worth to know only if the ring
                /// can be sorted by `std::sort` then.
                if (end - begin > 2 && ring_size <= max_size_for_insertion_sort)
                    for (size_t i = begin; i < end && is_ordering; ++i)
                        for (size_t j = i + 1; j < end && is_ordering; ++j)
                            is_ordering = less_on_segment(ring[i], ring[j]);
            }

            begin = end;
        }

        if (!is_ordering)
        {
            /// As Boost.Geometry does: `std::sort` of the operations of the ring, initially in the order of the turns.
            RingOperation sorted[max_size_for_insertion_sort];
            std::copy(ring, ring + ring_size, sorted);
            insertionSort(sorted, sorted + ring_size, [](const RingOperation & left, const RingOperation & right)
            {
                return left.turn_index != right.turn_index ? left.turn_index < right.turn_index : left.operation_index < right.operation_index;
            });

            auto less = [&](const RingOperation & left, const RingOperation & right)
            {
                if (left.segment_key != right.segment_key)
                    return left.segment_key < right.segment_key;
                return less_on_segment(left, right);
            };
            if (tryStdSortOfShortRange(sorted, ring_size, less))
                std::copy(sorted, sorted + ring_size, ring);
        }

        assignTravelTargetsOnRing(ring, ring_size, turns);
        ring_begin = ring_end;
    }
}

/// Changes an operation of a turn where both boundaries bound the union, which follows a turn with a blocked
/// operation, to blocked, so that it is not followed back. It compensates for a wrong operation in rare
/// configurations where two polygons share a part of the boundary.
void blockUnionAfterBlocked(Turns & turns)
{
    for (size_t turn_index = 0; turn_index < turns.size(); ++turn_index)
    {
        const Turn & turn = turns[turn_index];
        if (turn.isClustered() || turn.discarded || turn.isSelf() || !turn.combination(TurnOperationType::Blocked, TurnOperationType::Union))
            continue;

        const TurnOperation & blocked_op = turn.operations[turn.operations[0].operation == TurnOperationType::Blocked ? 0 : 1];
        const Int64 next_index = blocked_op.enriched.travels_to_ip_index;
        if (next_index < 0 || next_index >= static_cast<Int64>(turns.size()))
            continue;

        /// For a turn of a geometry with itself "the other geometry" would be ambiguous.
        Turn & next_turn = turns[next_index];
        if (next_turn.isSelf() || !next_turn.both(TurnOperationType::Union))
            continue;

        const size_t same_source_index = next_turn.operations[0].seg_id.source_index == blocked_op.seg_id.source_index ? 0 : 1;
        TurnOperation & opposite_op = next_turn.operations[1 - same_source_index];
        if (opposite_op.enriched.travels_to_ip_index != static_cast<Int64>(turn_index))
            continue;

        opposite_op.operation = TurnOperationType::Blocked;
    }
}


/// The numbers of polygons on the left and on the right of every operation.

/// The position of a point relative to the directed segment from `p1` to `p2`, counterclockwise around `p2`:
/// 1: behind `p2` on the line (on the side of `p1`), 2: on the right, 3: ahead of `p2` on the line, 4: on the left,
/// 0: the segment is degenerate or the point is `p2`.
template <typename CS>
int positionCode(const Point & p1, const Point & p2, const Point & point)
{
    const int side = Side<CS>::apply(p1, p2, point);
    if (side == 1)
        return 4;
    if (side == -1)
        return 2;

    const int direction = DirectionCode<CS>::apply(p1, p2, point);
    if (direction == -1)
        return 1;
    if (direction == 1)
        return 3;
    return 0;
}

/// A segment of a ring that enters a cluster or leaves it.
struct Connection
{
    SegmentId seg_id;
    bool outgoing = false;
    /// The point of the ring before the cluster (for an incoming connection) or after it (for an outgoing one).
    Point point;
    /// The same point of the other connection of the same segment.
    Point opposite_point;
    /// `point` or `opposite_point` is not a point of the segment: the points of the segment itself are in the cluster.
    bool is_shifted = false;
    int position_code = 0;
    /// The number of the segment among the segments of the cluster.
    UInt32 segment_ordinal = 0;

    size_t zone_count_left = 0;
    size_t zone_count_right = 0;
    size_t rank = 0;
};

struct ClusterOperation
{
    SegmentId seg_id;
    UInt32 turn_index;
    UInt8 operation_index;
};

struct ConnectionPoints
{
    Point from;
    Point to;
    bool is_shifted = false;
};

/// The points of the ring before and after the turn at `point_turn` on the segment. The turn can be at an end
/// of the segment (and the neighbour segments can be shorter than the tolerance), so points that are
/// at the location of the turn are skipped. The number of skipped points is limited: a defensive measure.
ConnectionPoints getConnectionPoints(const Sources & sources, const SegmentId & seg_id, const Point & point_turn)
{
    constexpr Int64 max_iterations = 10;
    ConnectionPoints res;

    Int64 from_offset = 0;
    do
    {
        res.from = sources.segmentPoint(seg_id, from_offset);
        --from_offset;
    } while (approximatelyEquals(res.from, point_turn) && from_offset > -max_iterations);

    Int64 to_offset = 1;
    do
    {
        res.to = sources.segmentPoint(seg_id, to_offset);
        ++to_offset;
    } while (approximatelyEquals(res.to, point_turn) && to_offset < max_iterations);

    res.is_shifted = from_offset < -1 || to_offset > 2;
    return res;
}

/// The order of the connections of a cluster around its point: counterclockwise from the first incoming one.
/// Connections along the same line are equivalent if both are incoming or both are outgoing.
template <typename CS>
struct OrderAroundCluster
{
    Point point_turn;

    /// Negative if `left` goes before `right`, positive if it goes after, zero if they are equivalent.
    /// The result for swapped arguments is the opposite one by construction.
    int compare(const Connection & left, const Connection & right) const
    {
        if (left.position_code != right.position_code)
            return left.position_code < right.position_code ? -1 : 1;

        /// The codes 1 and 3 are for the direction of the first segment and for the opposite one: the same line.
        if (left.position_code != 1 && left.position_code != 3)
        {
            const int side_left = Side<CS>::apply(point_turn, right.point, left.point);
            const int side_right = Side<CS>::apply(point_turn, left.point, right.point);
            if (side_right != side_left)
                return side_left < side_right ? -1 : 1;
        }

        /// The outgoing ones go first.
        return static_cast<int>(right.outgoing) - static_cast<int>(left.outgoing);
    }

    bool operator()(const Connection & left, const Connection & right) const { return compare(left, right) < 0; }
};

/// The comparison is an ordering of the connections (a strict weak ordering), so `std::sort` may be called with it.
/// `sorted` are the connections sorted by `insertionSort`.
template <typename CS>
bool isOrdering(const Connection * sorted, size_t size, const OrderAroundCluster<CS> & order)
{
    /// The classes of equivalent connections are found by comparing the neighbours;
    /// then every pair must compare as their classes do.
    ScratchVector<UInt8, 64> starts_class;
    starts_class.resize(size);
    starts_class[0] = true;
    for (size_t i = 1; i < size; ++i)
    {
        const int result = order.compare(sorted[i - 1], sorted[i]);
        if (result > 0)
            return false;
        starts_class[i] = result < 0;
    }

    for (size_t i = 0; i + 2 < size; ++i)
    {
        bool same_class = !starts_class[i + 1];
        for (size_t j = i + 2; j < size; ++j)
        {
            same_class = same_class && !starts_class[j];
            if (order.compare(sorted[i], sorted[j]) != (same_class ? 0 : -1))
                return false;
        }
    }
    return true;
}

/// Sorts the connections of a cluster as Boost.Geometry does: with `std::sort`. What is done next depends on the order
/// of the equivalent ones (the connections along the same line), which is specific to the algorithm of `std::sort`
/// (see the comment about sorting).
template <typename CS>
void sortConnections(ScratchVector<Connection, 32> & connections, const OrderAroundCluster<CS> & order)
{
    const size_t size = connections.size();
    if (size <= max_size_for_insertion_sort)
    {
        Connection sorted[max_size_for_insertion_sort];
        std::copy(connections.begin(), connections.end(), sorted);
        if (tryStdSortOfShortRange(sorted, size, order))
            std::copy(sorted, sorted + size, connections.begin());
        else
            insertionSort(connections.begin(), connections.end(), order);
        return;
    }

    Vector<Connection> sorted(connections.begin(), connections.end());
    insertionSort(sorted.data(), sorted.data() + size, order);
    if (isOrdering(sorted.data(), size, order))
        std::sort(connections.begin(), connections.end(), order);
    else
        std::copy(sorted.begin(), sorted.end(), connections.begin());
}

/// What the operations on a segment get from the outgoing connection of the segment.
struct SegmentCounts
{
    size_t zone_count_left;
    size_t zone_count_right;
    size_t rank;
};

struct ClusterScratch
{
    ScratchVector<ClusterOperation, 16> operations;
    ScratchVector<Connection, 32> connections;
    ScratchVector<size_t, 32> zone_counts;
    ScratchVector<SegmentCounts, 16> counts_of_segment;
};

/// For the operations of the turns of a cluster: the numbers of polygons on the left and on the right
/// of the segments that leave the cluster, the ranks of these segments around the cluster,
/// and the number of open zones of the cluster: the sectors between the segments that are in no polygon.
template <typename CS>
void assignClusterCounts(const Sources & sources, Turns & turns, TurnCluster & cluster, ClusterScratch & scratch)
{
    const Point point_turn = turns[cluster.turn_indices.front()].point;

    /// The connections are unique by the segment and the direction.
    auto & operations = scratch.operations;
    operations.clear();
    for (Int64 index : cluster.turn_indices)
        for (size_t i = 0; i < 2; ++i)
            operations.push_back(ClusterOperation{turns[index].operations[i].seg_id, static_cast<UInt32>(index), static_cast<UInt8>(i)});

    /// One of the incoming points is the origin: directions are counted from it. It does not matter which one.
    const SegmentId first_seg_id = operations[0].seg_id;
    const ConnectionPoints first_points = getConnectionPoints(sources, first_seg_id, point_turn);
    const Point point_origin = first_points.from;

    if (operations.size() <= max_size_for_insertion_sort)
        insertionSort(operations.begin(), operations.end(), [](const ClusterOperation & left, const ClusterOperation & right) { return left.seg_id < right.seg_id; });
    else
        std::sort(operations.begin(), operations.end(), [](const ClusterOperation & left, const ClusterOperation & right) { return left.seg_id < right.seg_id; });

    auto & connections = scratch.connections;
    connections.clear();
    UInt32 segment_count = 0;
    for (size_t i = 0; i < operations.size(); ++i)
    {
        const SegmentId & seg_id = operations[i].seg_id;
        if (i > 0 && seg_id == operations[i - 1].seg_id)
            continue;

        const ConnectionPoints points = seg_id == first_seg_id ? first_points : getConnectionPoints(sources, seg_id, point_turn);

        Connection incoming;
        incoming.seg_id = seg_id;
        incoming.outgoing = false;
        incoming.point = points.from;
        incoming.opposite_point = points.to;
        incoming.is_shifted = points.is_shifted;
        incoming.position_code = positionCode<CS>(point_origin, point_turn, points.from);
        incoming.segment_ordinal = segment_count;
        connections.push_back(incoming);

        Connection outgoing;
        outgoing.seg_id = seg_id;
        outgoing.outgoing = true;
        outgoing.point = points.to;
        outgoing.opposite_point = points.from;
        outgoing.is_shifted = points.is_shifted;
        outgoing.position_code = positionCode<CS>(point_origin, point_turn, points.to);
        outgoing.segment_ordinal = segment_count;
        connections.push_back(outgoing);

        ++segment_count;
    }

    sortConnections(connections, OrderAroundCluster<CS>{point_turn});
    const size_t size = connections.size();

    /// Ranks: connections along the same line have the same rank.
    size_t rank = 0;
    connections[0].rank = 0;
    for (size_t i = 0; i + 1 < size; ++i)
    {
        const Connection & previous = connections[i];
        Connection & item = connections[i + 1];
        if (item.position_code != previous.position_code)
            item.rank = ++rank;
        else if (item.position_code == 1 || item.position_code == 3)
            item.rank = rank;
        else
            item.rank = Side<CS>::apply(point_turn, previous.point, item.point) == 0 ? rank : ++rank;
    }
    const size_t rank_size = rank + 1;

    /// The zone `r` is the sector between the ranks `r` and `r + 1`. A ring covers the zones from its incoming
    /// connection, counterclockwise, to its outgoing one: the polygon is on the right of the ring.
    auto & zone_counts = scratch.zone_counts;
    zone_counts.resize(rank_size);
    std::fill(zone_counts.begin(), zone_counts.end(), 0);
    [&]
    {
        for (size_t i = 0; i < size; ++i)
        {
            const Connection & item = connections[i];
            if (item.outgoing)
                continue;

            /// The next outgoing connection of the same geometry, cyclically.
            size_t end_rank = item.rank;
            size_t iteration = 0;
            for (size_t j = i + 1 == size ? 0 : i + 1;; j = j + 1 == size ? 0 : j + 1, ++iteration)
            {
                /// There is none. What has been counted so far is used: a defensive measure.
                if (iteration > size)
                    return;
                const Connection & next = connections[j];
                end_rank = next.rank;
                if (next.outgoing && item.seg_id.source_index == next.seg_id.source_index)
                    break;
            }

            for (size_t r = item.rank; r != end_rank; r = r + 1 == rank_size ? 0 : r + 1)
                ++zone_counts[r];
        }
    }();

    cluster.open_count = 0;
    for (size_t i = 0; i < size; ++i)
    {
        Connection & item = connections[i];
        const size_t zone_before = (item.rank + rank_size - 1) % rank_size;
        item.zone_count_left = zone_counts[item.outgoing ? item.rank : zone_before];
        item.zone_count_right = zone_counts[item.outgoing ? zone_before : item.rank];
    }
    for (size_t r = 0; r < rank_size; ++r)
        cluster.open_count += zone_counts[r] == 0;

    if (cluster.open_count == 0)
    {
        /// A closed cluster can have a spike: an incoming and an outgoing connection that look like the same line
        /// but diverge a bit. It is measured over the whole segments, not from the point of the cluster.
        for (size_t i = 0; i < size; ++i)
        {
            Connection & current = connections[i];
            Connection & next = connections[i + 1 == size ? 0 : i + 1];
            if (current.outgoing == next.outgoing)
                continue;
            if (current.rank != next.rank || current.zone_count_left != 1 || current.zone_count_right != 1
                || next.zone_count_left != 1 || next.zone_count_right != 1)
                continue;
            if (current.is_shifted || next.is_shifted)
                continue;

            /// Exact comparisons: it is about the tiniest differences.
            if (current.opposite_point == next.point || current.point == next.point)
                continue;
            if (DistanceMeasure<CS>::apply(current.opposite_point, current.point, next.point) <= 0)
                continue;

            /// The cluster is open here.
            ++cluster.open_count;
            current.zone_count_left = 0;
            next.zone_count_right = 0;
        }
    }

    /// Back to the operations: each one gets the properties of the outgoing connection of its segment.
    auto & counts_of_segment = scratch.counts_of_segment;
    counts_of_segment.resize(segment_count);
    for (size_t i = 0; i < size; ++i)
    {
        const Connection & item = connections[i];
        if (item.outgoing)
            counts_of_segment[item.segment_ordinal] = SegmentCounts{item.zone_count_left, item.zone_count_right, item.rank};
    }

    UInt32 segment = 0;
    for (size_t i = 0; i < operations.size(); ++i)
    {
        if (i > 0 && !(operations[i].seg_id == operations[i - 1].seg_id))
            ++segment;
        const SegmentCounts & counts = counts_of_segment[segment];
        TurnEnrichment & enriched = turns[operations[i].turn_index].operations[operations[i].operation_index].enriched;
        enriched.count_left = static_cast<Int64>(counts.zone_count_left);
        enriched.count_right = static_cast<Int64>(counts.zone_count_right);
        enriched.rank = counts.rank;
    }

    /// The operations of a turn were found from its two segments as wholes, and the counts are found from the point
    /// of the cluster. If the two disagree (the boundary that should bound the union has a polygon on its left,
    /// and the other one has none) and both operations lead to the same turn, the segments are nearly collinear:
    /// both operations are made to continue.
    for (Int64 index : cluster.turn_indices)
    {
        Turn & turn = turns[index];
        if (!turn.combination(TurnOperationType::Union, TurnOperationType::Intersection))
            continue;

        TurnOperation & op0 = turn.operations[0];
        TurnOperation & op1 = turn.operations[1];
        const TurnOperation & union_op = op0.operation == TurnOperationType::Union ? op0 : op1;
        const TurnOperation & intersection_op = op0.operation == TurnOperationType::Union ? op1 : op0;
        if (!(union_op.enriched.count_left > 0 && intersection_op.enriched.count_left == 0))
            continue;
        if (op0.enriched.travels_to_ip_index != op1.enriched.travels_to_ip_index)
            continue;

        op0.operation = TurnOperationType::Continue;
        op1.operation = TurnOperationType::Continue;
        op0.enriched.count_left = std::min(op0.enriched.count_left, op1.enriched.count_left);
        op1.enriched.count_left = op0.enriched.count_left;
        op0.enriched.count_right = std::min(op0.enriched.count_right, op1.enriched.count_right);
        op1.enriched.count_right = op0.enriched.count_right;
    }
}

/// The counts for a turn that is not in a cluster follow from its operations.
void assignCounts(Turn & turn)
{
    using enum TurnOperationType;

    /// Sets a field of the operations by their types.
    auto assign = [&](Int64 TurnEnrichment::* field, TurnOperationType type1, Int64 count1, TurnOperationType type2, Int64 count2)
    {
        for (TurnOperation & op : turn.operations)
        {
            if (op.operation == type1)
                op.enriched.*field = count1;
            else if (op.operation == type2)
                op.enriched.*field = count2;
        }
    };
    auto assign_both = [&](Int64 TurnEnrichment::* field, Int64 count)
    {
        turn.operations[0].enriched.*field = count;
        turn.operations[1].enriched.*field = count;
    };

    if (turn.combination(Intersection, Union))
    {
        assign(&TurnEnrichment::count_left, Union, 0, Intersection, 1);
        assign(&TurnEnrichment::count_right, Union, 1, Intersection, 2);

        /// The segments cross, so the counts on the way to the turn are known as well. For other operations
        /// they are not (they would need the geometry); where they are needed, the distance ahead is used instead.
        assign(&TurnEnrichment::count_left_incoming, Union, 1, Intersection, 0);
        assign(&TurnEnrichment::count_right_incoming, Union, 2, Intersection, 1);
    }
    else if (turn.combination(Blocked, Union))
    {
        assign(&TurnEnrichment::count_left, Union, 0, Blocked, 1);
        assign_both(&TurnEnrichment::count_right, 1);
    }
    else if (turn.combination(Blocked, Intersection))
    {
        assign_both(&TurnEnrichment::count_left, 1);
        assign(&TurnEnrichment::count_right, Blocked, 1, Intersection, 2);
    }
    else if (turn.both(Continue))
    {
        assign_both(&TurnEnrichment::count_left, 0);
        assign_both(&TurnEnrichment::count_right, 2);
    }
    else if (turn.both(Union))
    {
        assign_both(&TurnEnrichment::count_left, 0);
        assign_both(&TurnEnrichment::count_right, 1);
    }
    else if (turn.both(Intersection))
    {
        assign_both(&TurnEnrichment::count_left, 1);
        assign_both(&TurnEnrichment::count_right, 2);
    }
}

template <typename CS>
void assignSideCounts(const Sources & sources, Turns & turns, TurnClusters & clusters)
{
    if (!clusters.empty())
    {
        ClusterScratch scratch;
        for (TurnCluster & cluster : clusters)
            if (!cluster.turn_indices.empty())
                assignClusterCounts<CS>(sources, turns, cluster, scratch);

        /// A cluster of turns of one geometry with itself that has remained is within the other geometry
        /// (or it would have been discarded): one more polygon on the right.
        for (const TurnCluster & cluster : clusters)
        {
            bool is_self_cluster = true;
            for (Int64 index : cluster.turn_indices)
                is_self_cluster &= turns[index].isSelf();
            if (!is_self_cluster)
                continue;

            for (Int64 index : cluster.turn_indices)
                for (TurnOperation & op : turns[index].operations)
                    op.enriched.count_right += 1;
        }
    }

    for (Turn & turn : turns)
        if (!turn.isClustered() && !turn.discarded)
            assignCounts(turn);
}


/// For an operation: walks along its ring towards the next turn while the ring keeps the direction of the segment
/// of the turn, and reports how far that is and to which side the ring turns then (0: it does not, up to the next turn).
/// It tells apart operations that leave a turn along the same line.
template <typename CS>
void assignPropertiesAhead(const Sources & sources, const Turns & turns, const Turn & turn, TurnOperation & op)
{
    const Turn & next_turn = turns[op.enriched.travels_to_ip_index];
    const TurnOperation & next_op = next_turn.operations[next_turn.operations[0].seg_id.ringId() == op.seg_id.ringId() ? 0 : 1];
    const Int64 point_count_to_next_turn = sources.segmentDistance(op.seg_id, next_op.seg_id);

    const Point point_of_segment0 = sources.segmentPoint(op.seg_id, 0);
    Point point_of_segment1;
    Point side_changing_point_ahead = turn.point;
    int final_side = 0;
    for (Int64 i = 0; i <= point_count_to_next_turn; ++i)
    {
        const Point current_point = i == point_count_to_next_turn ? next_turn.point : sources.segmentPoint(op.seg_id, i + 1);
        if (i == 0)
            point_of_segment1 = current_point;

        const int side = Side<CS>::apply(point_of_segment0, point_of_segment1, current_point);
        if (side != 0)
        {
            final_side = side;
            break;
        }
        side_changing_point_ahead = current_point;
    }

    op.enriched.ahead_distance_of_side_change = ComparableDistance<CS>::apply(point_of_segment0, side_changing_point_ahead);
    op.enriched.ahead_side = final_side;
}

template <typename CS>
void assignPropertiesAhead(const Sources & sources, Turns & turns, const TurnClusters & clusters)
{
    auto has_target = [&](const TurnOperation & op)
    {
        return op.enriched.travels_to_ip_index >= 0 && op.enriched.travels_to_ip_index < static_cast<Int64>(turns.size());
    };

    for (const TurnCluster & cluster : clusters)
    {
        for (Int64 index : cluster.turn_indices)
        {
            Turn & turn = turns[index];
            for (TurnOperation & op : turn.operations)
                if (has_target(op))
                    assignPropertiesAhead<CS>(sources, turns, turn, op);
        }
    }

    for (Turn & turn : turns)
    {
        if (turn.discarded || turn.isClustered() || !turn.both(TurnOperationType::Continue))
            continue;
        if (!has_target(turn.operations[0]) || !has_target(turn.operations[1]))
            continue;

        assignPropertiesAhead<CS>(sources, turns, turn, turn.operations[0]);
        assignPropertiesAhead<CS>(sources, turns, turn, turn.operations[1]);
    }
}

}


template <typename CS>
void enrichTurns(OverlayType type, const ArealGeometry & geometry1, const ArealGeometry & geometry2,
    bool reverse1, bool reverse2, Turns & turns, TurnClusters & clusters)
{
    clusters.clear();
    if (turns.empty())
        return;

    const Sources sources{{&geometry1, &geometry2}, {reverse1, reverse2}};
    checkTurns(sources, turns);

    getClusters(turns, clusters);
    discardTurns<CS>(type, sources, turns, clusters);

    assignTravelTargets<CS>(sources, turns);
    blockUnionAfterBlocked(turns);

    /// After the turns are discarded (the clusters are final), and before the counts, which are found
    /// from the points of the clusters.
    for (const TurnCluster & cluster : clusters)
        if (cluster.turn_indices.size() >= 2)
            ClusterColocation<CS>::apply(cluster.turn_indices, turns);

    assignSideCounts<CS>(sources, turns, clusters);
    assignPropertiesAhead<CS>(sources, turns, clusters);
}

template void enrichTurns<Cartesian>(OverlayType, const ArealGeometry &, const ArealGeometry &, bool, bool, Turns &, TurnClusters &);

}

}
