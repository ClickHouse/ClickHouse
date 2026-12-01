#include <Common/Geometry/RingAssembly.h>

#include <Common/Geometry/Math.h>
#include <Common/Geometry/Measures.h>
#include <Common/Geometry/PointInGeometry.h>
#include <Common/Geometry/TraverseStrategies.h>

#include <cmath>
#include <cstring>
#include <limits>

namespace DB::Geo::Detail
{

namespace
{

/// A ring that can take part in the result.
struct RingEntry
{
    /// The points as they are stored: of an input ring, they are not reversed even if `reversed` is set.
    PointsView points;
    /// The signed area of `points`: positive for clockwise.
    Float64 area;
    /// 0 or 1: a ring of the first or of the second geometry; 2: a ring made by the traversal.
    UInt32 source;
    /// The position of the ring in its geometry (see `ArealGeometry::ring`), or the number of the ring of the traversal.
    UInt32 position;
    /// The ring is written to the result backwards.
    bool reversed;
    /// The ring that this ring is a hole of, or -1.
    Int32 parent;
    /// The absolute area of the parent, if it was found by the search.
    Float64 parent_area;

    /// The area of the ring as it is written to the result. (If the ring is reversed, the area of the points
    /// in the reverse order can differ from it in the last bits: only the sign and the magnitude are used.)
    Float64 realArea() const { return reversed ? -area : area; }
};

constexpr Int32 no_parent = -1;


/// `pointInGeometry` for many points and the same geometry: remembers the bounds of the rings
/// that were asked about more than once.
template <typename CS>
class PointInPolygons
{
public:
    PointInPolygons(const ArealGeometry & geometry_, Scratch & scratch_)
        : geometry(geometry_), scratch(scratch_)
    {
    }

    int apply(const Point & point)
    {
        return pointInPolygons(
            geometry.ringCount(),
            [&](size_t position) { return geometry.ring(position).ring_index < 0; },
            [&](size_t position) { return pointInRing(point, position); });
    }

private:
    using Bounds = typename PointInRing<CS>::Bounds;

    enum State : UInt8
    {
        NotAsked,
        AskedOnce,
        HasBounds,
    };

    const ArealGeometry & geometry;
    Scratch & scratch;
    Bounds * bounds = nullptr;
    UInt8 * states = nullptr;

    int pointInRing(const Point & point, size_t position)
    {
        PointsView ring = geometry.ring(position).points;
        if (ring.size() < 4)
            return -1;

        if (!states)
        {
            states = scratch.allocateFilled<UInt8>(geometry.ringCount(), NotAsked);
            bounds = scratch.allocate<Bounds>(geometry.ringCount());
        }

        /// The bounds cost a pass over the ring, like the answer itself: they are worth it from the second question on.
        if (states[position] == NotAsked)
        {
            states[position] = AskedOnce;
        }
        else
        {
            if (states[position] == AskedOnce)
            {
                bounds[position] = PointInRing<CS>::bounds(ring);
                states[position] = HasBounds;
            }
            if (PointInRing<CS>::certainlyOutside(bounds[position], point))
                return -1;
        }

        return PointInRing<CS>::apply(point, ring);
    }
};

/// The position of a ring relative to the other geometry is decided by its first point. If the point is on the boundary
/// of the other geometry, the next points are tried until one is not on the boundary. These are the points
/// of the whole geometry that the ring belongs to, from its second point on, not the points of the ring:
/// Boost.Geometry does so, and the results depend on it.
template <typename CS>
int ringInGeometry(const Point & first_point, const ArealGeometry & own_geometry, PointInPolygons<CS> & other_geometry)
{
    int result = other_geometry.apply(first_point);
    if (result != 0)
        return result;

    bool skip = true;
    for (size_t position = 0; position < own_geometry.ringCount(); ++position)
    {
        for (const Point & point : own_geometry.ring(position).points)
        {
            if (skip)
            {
                skip = false;
                continue;
            }
            result = other_geometry.apply(point);
            if (result != 0)
                return result;
        }
    }
    return result;
}

/// The rings of an input geometry that have no turns and that are on the side of the other geometry
/// that the operation takes.
template <typename CS>
void selectRings(
    OverlayType type,
    UInt32 source,
    const ArealGeometry & own_geometry,
    const UInt8 * ring_flags,
    PointInPolygons<CS> & other_geometry,
    RingEntry * entries,
    size_t & entry_count)
{
    for (size_t position = 0; position < own_geometry.ringCount(); ++position)
    {
        PointsView ring = own_geometry.ring(position).points;
        if (ring.empty())
            continue;
        if (ring_flags && ring_flags[position])
            continue;

        const bool within_other = ringInGeometry<CS>(ring[0], own_geometry, other_geometry) > 0;

        bool include;
        bool reversed = false;
        switch (type)
        {
            case OverlayType::Union:
                include = !within_other;
                break;
            case OverlayType::Intersection:
                include = within_other;
                break;
            case OverlayType::Difference:
                /// A ring of the first geometry stays if it is outside the second one.
                /// A ring of the second geometry inside the first one becomes a hole (or an island in a hole): it is reversed.
                include = source == 0 ? !within_other : within_other;
                reversed = source == 1 && include;
                break;
        }

        if (!include)
            continue;

        RingEntry & entry = entries[entry_count++];
        entry.points = ring;
        entry.area = ringArea<CS>(ring);
        entry.source = source;
        entry.position = static_cast<UInt32>(position);
        entry.reversed = reversed;
        entry.parent = no_parent;
        entry.parent_area = -1;
    }
}


/// The search of the parents of the holes among many rings: every pair of rings whose boxes can have a common point
/// is visited. The rings are divided by the middle of the box in turns by `x` and by `y`, the same way
/// and in the same order as Boost.Geometry does it (its `partition`): if several rings of the same area
/// have a hole inside, the one that is visited first becomes its parent.
template <typename CS>
class ParentSearch
{
public:
    ParentSearch(RingEntry * entries_, size_t entry_count_, Scratch & scratch)
        : entries(entries_), entry_count(entry_count_)
    {
        real_areas = scratch.allocate<Float64>(entry_count);
        absolute_areas = scratch.allocate<Float64>(entry_count);
        envelopes = scratch.allocate<Box>(entry_count);

        for (size_t i = 0; i < entry_count; ++i)
        {
            real_areas[i] = entries[i].realArea();
            absolute_areas[i] = std::fabs(real_areas[i]);
            envelopes[i] = EnvelopeStrategy<CS>::envelope(entries[i].points);
            expandByEpsilon(envelopes[i]);
        }
    }

    void run()
    {
        if (entry_count <= min_elements)
        {
            for (UInt32 i = 0; i < entry_count; ++i)
                for (UInt32 j = i + 1; j < entry_count; ++j)
                    visit(i, j);
            return;
        }

        Indices all(entry_count);
        Box total = inverseBox();
        for (UInt32 i = 0; i < entry_count; ++i)
        {
            EnvelopeStrategy<CS>::expand(total, envelopes[i]);
            all[i] = i;
        }
        partitionOne(0, total, all, 0);
    }

private:
    using Indices = Vector<UInt32>;

    static constexpr size_t min_elements = 16;
    static constexpr size_t max_level = 100;

    RingEntry * entries;
    size_t entry_count;
    Float64 * real_areas;
    Float64 * absolute_areas;
    Box * envelopes;

    static Box inverseBox()
    {
        Box box;
        box.min_corner = Point(std::numeric_limits<Float64>::max(), std::numeric_limits<Float64>::max());
        box.max_corner = Point(std::numeric_limits<Float64>::lowest(), std::numeric_limits<Float64>::lowest());
        return box;
    }

    /// The box is made a bit larger, so that a point on its border is inside whatever the rounding.
    static void expandByEpsilon(Box & box)
    {
        auto scaled_epsilon = [](Float64 value) { return std::max(std::fabs(value), 1.0) * std::numeric_limits<Float64>::epsilon(); };
        box.min_corner.x = box.min_corner.x - scaled_epsilon(box.min_corner.x);
        box.min_corner.y = box.min_corner.y - scaled_epsilon(box.min_corner.y);
        box.max_corner.x = box.max_corner.x + scaled_epsilon(box.max_corner.x);
        box.max_corner.y = box.max_corner.y + scaled_epsilon(box.max_corner.y);
    }

    /// The first point of the inner ring is inside the outer ring or on it. If it is on the ring,
    /// the next points of the inner ring are tried until one is not on the outer ring.
    static bool isRingCoveredByRing(PointsView inner, PointsView outer)
    {
        int result = PointInRing<CS>::apply(inner[0], outer);
        for (size_t i = 1; result == 0 && i < inner.size(); ++i)
            result = PointInRing<CS>::apply(inner[i], outer);
        return result >= 0;
    }

    void visit(UInt32 outer, UInt32 inner)
    {
        /// The larger ring can be the parent; of two rings of the same area, the first one.
        if (absolute_areas[outer] < absolute_areas[inner])
            std::swap(outer, inner);

        if (!(Math::larger(real_areas[outer], 0.0) && Math::smaller(real_areas[inner], 0.0)))
            return;

        RingEntry & inner_entry = entries[inner];
        if (!EnvelopeStrategy<CS>::covers(envelopes[outer], inner_entry.points[0]))
            return;
        if (!isRingCoveredByRing(inner_entry.points, entries[outer].points))
            return;

        /// The smallest of the rings that have the hole inside is its parent.
        if (inner_entry.parent == no_parent || absolute_areas[outer] < inner_entry.parent_area)
        {
            inner_entry.parent = static_cast<Int32>(outer);
            inner_entry.parent_area = absolute_areas[outer];
        }
    }

    void handleOne(const Indices & input)
    {
        for (size_t i = 0; i < input.size(); ++i)
            for (size_t j = i + 1; j < input.size(); ++j)
                visit(input[i], input[j]);
    }

    void handleTwo(const Indices & input1, const Indices & input2)
    {
        for (UInt32 index1 : input1)
            for (UInt32 index2 : input2)
                visit(index1, index2);
    }

    static void divideBox(int dimension, const Box & box, Box & lower_box, Box & upper_box)
    {
        lower_box = box;
        upper_box = box;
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
    }

    /// A ring whose box has common points with both halves goes to `exceeding`.
    void divideIntoSubsets(const Box & lower_box, const Box & upper_box, const Indices & input, Indices & lower, Indices & upper, Indices & exceeding) const
    {
        for (UInt32 index : input)
        {
            const bool lower_overlapping = !EnvelopeStrategy<CS>::disjoint(lower_box, envelopes[index]);
            const bool upper_overlapping = !EnvelopeStrategy<CS>::disjoint(upper_box, envelopes[index]);

            if (lower_overlapping && upper_overlapping)
                exceeding.push_back(index);
            else if (lower_overlapping)
                lower.push_back(index);
            else if (upper_overlapping)
                upper.push_back(index);
        }
    }

    void expandWithElements(Box & box, const Indices & input) const
    {
        for (UInt32 index : input)
            EnvelopeStrategy<CS>::expand(box, envelopes[index]);
    }

    Box boxOf(const Indices & input) const
    {
        Box box = inverseBox();
        expandWithElements(box, input);
        return box;
    }

    static bool canRecurse(const Indices & input, size_t level) { return input.size() >= min_elements && level < max_level; }

    void nextLevelOne(int dimension, const Box & box, const Indices & input, size_t level)
    {
        if (canRecurse(input, level))
            partitionOne(1 - dimension, box, input, level + 1);
        else
            handleOne(input);
    }

    void nextLevelTwo(int dimension, const Box & box, const Indices & input1, const Indices & input2, size_t level)
    {
        if (input1.size() >= min_elements && canRecurse(input2, level))
            partitionTwo(1 - dimension, box, input1, input2, level + 1);
        else
            handleTwo(input1, input2);
    }

    void partitionOne(int dimension, const Box & box, const Indices & input, size_t level)
    {
        Box lower_box;
        Box upper_box;
        divideBox(dimension, box, lower_box, upper_box);

        Indices lower;
        Indices upper;
        Indices exceeding;
        divideIntoSubsets(lower_box, upper_box, input, lower, upper, exceeding);

        if (!exceeding.empty())
        {
            /// The rings that are on both sides: with each other (divided in the other dimension, where they
            /// can be apart), and with the rings of every side.
            const Box exceeding_box = boxOf(exceeding);
            nextLevelOne(dimension, exceeding_box, exceeding, level);
            nextLevelTwo(dimension, exceeding_box, exceeding, lower, level);
            nextLevelTwo(dimension, exceeding_box, exceeding, upper, level);
        }

        nextLevelOne(dimension, lower_box, lower, level);
        nextLevelOne(dimension, upper_box, upper, level);
    }

    void partitionTwo(int dimension, const Box & box, const Indices & input1, const Indices & input2, size_t level)
    {
        Box lower_box;
        Box upper_box;
        divideBox(dimension, box, lower_box, upper_box);

        Indices lower1;
        Indices upper1;
        Indices exceeding1;
        Indices lower2;
        Indices upper2;
        Indices exceeding2;
        divideIntoSubsets(lower_box, upper_box, input1, lower1, upper1, exceeding1);
        divideIntoSubsets(lower_box, upper_box, input2, lower2, upper2, exceeding2);

        if (!exceeding1.empty())
        {
            if (exceeding1.size() >= min_elements && canRecurse(exceeding2, level))
            {
                Box exceeding_box = boxOf(exceeding1);
                expandWithElements(exceeding_box, exceeding2);
                partitionTwo(1 - dimension, exceeding_box, exceeding1, exceeding2, level + 1);
            }
            else
                handleTwo(exceeding1, exceeding2);

            /// All three sizes are checked, so that the same combinations are not divided again and again.
            if (lower2.size() >= min_elements && upper2.size() >= min_elements && canRecurse(exceeding1, level))
            {
                const Box exceeding_box = boxOf(exceeding1);
                partitionTwo(1 - dimension, exceeding_box, exceeding1, lower2, level + 1);
                partitionTwo(1 - dimension, exceeding_box, exceeding1, upper2, level + 1);
            }
            else
            {
                handleTwo(exceeding1, lower2);
                handleTwo(exceeding1, upper2);
            }
        }

        if (!exceeding2.empty())
        {
            if (lower1.size() >= min_elements && upper1.size() >= min_elements && canRecurse(exceeding2, level))
            {
                const Box exceeding_box = boxOf(exceeding2);
                partitionTwo(1 - dimension, exceeding_box, lower1, exceeding2, level + 1);
                partitionTwo(1 - dimension, exceeding_box, upper1, exceeding2, level + 1);
            }
            else
            {
                handleTwo(lower1, exceeding2);
                handleTwo(upper1, exceeding2);
            }
        }

        if (lower1.size() >= min_elements && canRecurse(lower2, level))
            partitionTwo(1 - dimension, lower_box, lower1, lower2, level + 1);
        else
            handleTwo(lower1, lower2);

        if (upper1.size() >= min_elements && canRecurse(upper2, level))
            partitionTwo(1 - dimension, upper_box, upper1, upper2, level + 1);
        else
            handleTwo(upper1, upper2);
    }
};

/// Finds for every ring of a negative area (a hole) the ring that it is a hole of.
template <typename CS>
void assignParents(OverlayType type, RingEntry * entries, size_t entry_count, Scratch & scratch)
{
    size_t count_positive = 0;
    size_t index_positive = 0;
    for (size_t i = 0; i < entry_count; ++i)
    {
        if (entries[i].realArea() > 0)
        {
            ++count_positive;
            index_positive = i;
        }
    }

    /// No holes: the most frequent case.
    if (count_positive == entry_count)
        return;

    /// One exterior ring: all other rings are its holes, no need to check. It is so for the union of two polygons
    /// that overlap. Not for the difference: its holes can be outside of the only exterior ring.
    if (count_positive == 1 && type != OverlayType::Difference)
    {
        for (size_t i = 0; i < entry_count; ++i)
            if (i != index_positive)
                entries[i].parent = static_cast<Int32>(index_positive);
        return;
    }

    ParentSearch<CS> search(entries, entry_count, scratch);
    search.run();
}

}


template <typename CS>
void assembleRings(
    OverlayType type,
    const ArealGeometry & geometry1,
    const ArealGeometry & geometry2,
    const UInt8 * ring_flags1,
    const UInt8 * ring_flags2,
    std::span<const size_t> traversed_ring_ends,
    size_t staging_begin,
    Scratch & scratch,
    FlatMultiPolygon & output)
{
    /// The rings in the order that decides the order of the result: the rings of the first geometry,
    /// of the second one, and the rings of the traversal.
    const size_t max_entries = geometry1.ringCount() + geometry2.ringCount() + traversed_ring_ends.size();
    RingEntry * entries = scratch.allocate<RingEntry>(max_entries);
    size_t entry_count = 0;

    {
        PointInPolygons<CS> in_geometry1(geometry1, scratch);
        PointInPolygons<CS> in_geometry2(geometry2, scratch);
        selectRings<CS>(type, 0, geometry1, ring_flags1, in_geometry2, entries, entry_count);
        selectRings<CS>(type, 1, geometry2, ring_flags2, in_geometry1, entries, entry_count);
    }

    const size_t first_traversed_entry = entry_count;
    {
        size_t ring_begin = staging_begin;
        for (size_t i = 0; i < traversed_ring_ends.size(); ++i)
        {
            RingEntry & entry = entries[entry_count++];
            entry.points = PointsView(output.points.data() + ring_begin, traversed_ring_ends[i] - ring_begin);
            entry.area = ringArea<CS>(entry.points);
            entry.source = 2;
            entry.position = static_cast<UInt32>(i);
            entry.reversed = false;
            entry.parent = no_parent;
            entry.parent_area = -1;
            ring_begin = traversed_ring_ends[i];
        }
    }

    assignParents<CS>(type, entries, entry_count, scratch);

    /// The holes of every ring, in the order of the rings.
    Int32 * first_child = scratch.allocateFilled<Int32>(entry_count, -1);
    Int32 * next_sibling = scratch.allocate<Int32>(entry_count);
    for (size_t i = entry_count; i-- > 0;)
    {
        Int32 parent = entries[i].parent;
        if (parent != no_parent)
        {
            next_sibling[i] = first_child[parent];
            first_child[parent] = static_cast<Int32>(i);
        }
    }

    /// The points of a ring as they are written to the result. Only rings of the second geometry are reversed.
    auto final_points = [&](const RingEntry & entry) -> PointsView
    {
        if (!entry.reversed)
            return entry.points;
        const ArealGeometry & geometry = entry.source == 0 ? geometry1 : geometry2;
        const ArealRing & ring = geometry.ring(entry.position);
        return geometry.ringPoints(ring.multi_index, ring.ring_index, true);
    };

    auto final_area = [&](const RingEntry & entry) -> Float64
    {
        return entry.reversed ? ringArea<CS>(final_points(entry)) : entry.area;
    };

    /// The rings of the result, in the order of writing. Every ring without a parent makes a polygon with its holes,
    /// if the polygon has an area.
    struct ResultRing
    {
        UInt32 entry;
        bool starts_polygon;
    };

    ResultRing * result_rings = scratch.allocate<ResultRing>(entry_count);
    size_t result_ring_count = 0;
    bool in_place = true;
    bool has_traversed_rings = false;
    size_t last_traversed_entry = 0;

    for (size_t i = 0; i < entry_count; ++i)
    {
        const RingEntry & entry = entries[i];
        if (entry.parent != no_parent)
            continue;

        const size_t polygon_begin = result_ring_count;
        result_rings[result_ring_count++] = ResultRing{static_cast<UInt32>(i), true};

        size_t point_count = entry.points.size();
        Float64 interior_area = 0;
        for (Int32 child = first_child[i]; child != -1; child = next_sibling[child])
        {
            /// A hole of less than 4 points is not a ring.
            if (entries[child].points.size() < 4)
                continue;
            point_count += entries[child].points.size();
            interior_area += final_area(entries[child]);
            result_rings[result_ring_count++] = ResultRing{static_cast<UInt32>(child), false};
        }

        bool has_area = false;
        if (point_count >= 4)
        {
            const Float64 area = final_area(entry) + interior_area;
            has_area = !Math::equals(area, 0.0) && area > 0;
        }

        if (!has_area)
        {
            result_ring_count = polygon_begin;
            continue;
        }

        /// The rings of the traversal are in `output.points` already. If the result has only them, and in the same
        /// order, they stay where they are (the rings that are dropped are closed up).
        for (size_t j = polygon_begin; j < result_ring_count; ++j)
        {
            const UInt32 index = result_rings[j].entry;
            if (index < first_traversed_entry || (j > 0 && index <= last_traversed_entry))
                in_place = false;
            if (index >= first_traversed_entry)
                has_traversed_rings = true;
            last_traversed_entry = index;
        }
    }

    Vector<Point> & points = output.points;

    if (result_ring_count == 0)
    {
        points.resize(staging_begin);
        return;
    }

    if (in_place)
    {
        Point * const data = points.data();
        size_t position = staging_begin;
        for (size_t j = 0; j < result_ring_count; ++j)
        {
            PointsView ring = entries[result_rings[j].entry].points;
            if (j > 0 && result_rings[j].starts_polygon)
                output.polygon_ends.push_back(output.ring_ends.size());
            if (ring.data() != data + position)
                std::memmove(data + position, ring.data(), ring.size() * sizeof(Point));
            position += ring.size();
            output.ring_ends.push_back(position);
        }
        output.polygon_ends.push_back(output.ring_ends.size());
        points.resize(position);
        return;
    }

    /// The rings of the traversal are moved aside, and all rings are written in the order of the result.
    Vector<Point> traversed_points;
    if (has_traversed_rings)
    {
        const Point * old_data = points.data() + staging_begin;
        traversed_points.assign(points.begin() + staging_begin, points.end());
        for (size_t i = first_traversed_entry; i < entry_count; ++i)
            entries[i].points = PointsView(traversed_points.data() + (entries[i].points.data() - old_data), entries[i].points.size());
    }

    size_t total_points = 0;
    for (size_t j = 0; j < result_ring_count; ++j)
        total_points += entries[result_rings[j].entry].points.size();

    points.resize(staging_begin + total_points);
    Point * const data = points.data();
    size_t position = staging_begin;
    for (size_t j = 0; j < result_ring_count; ++j)
    {
        PointsView ring = final_points(entries[result_rings[j].entry]);
        if (j > 0 && result_rings[j].starts_polygon)
            output.polygon_ends.push_back(output.ring_ends.size());
        std::memcpy(data + position, ring.data(), ring.size() * sizeof(Point));
        position += ring.size();
        output.ring_ends.push_back(position);
    }
    output.polygon_ends.push_back(output.ring_ends.size());
}

template void assembleRings<Cartesian>(
    OverlayType, const ArealGeometry &, const ArealGeometry &, const UInt8 *, const UInt8 *, std::span<const size_t>, size_t, Scratch &, FlatMultiPolygon &);

}
