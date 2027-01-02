#include <Common/Geometry/TopologyGraph.h>

#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/NodingIntersection.h>

#include <base/defines.h>

#include <algorithm>
#include <cmath>
#include <cstring>

namespace DB::Geo::TopologyDetail
{

using namespace NodingDetail;

namespace
{

int comparePoints(const Point & a, const Point & b)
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

/// The sums and the products wrap around, as in every hash function.
NO_SANITIZE_UNSIGNED_OVERFLOW UInt64 hashCoordinate(UInt64 hash, Float64 value)
{
    /// A negative zero is equal to a positive one.
    value += 0.0;
    UInt64 bits = 0;
    std::memcpy(&bits, &value, sizeof(bits));
    hash ^= bits + 0x9E3779B97F4A7C15ULL + (hash << 6) + (hash >> 2);
    hash *= 0xFF51AFD7ED558CCDULL;
    hash ^= hash >> 33;
    return hash;
}

Box boxOf(PointsView points)
{
    Box box(points[0], points[0]);
    forEachWithInterrupt(points, [&](const Point & point)
    {
        box.min_corner.x = std::min(box.min_corner.x, point.x);
        box.min_corner.y = std::min(box.min_corner.y, point.y);
        box.max_corner.x = std::max(box.max_corner.x, point.x);
        box.max_corner.y = std::max(box.max_corner.y, point.y);
    });
    return box;
}

/// One segment of a ring for a ray from `point` in the direction of `x` (`RayCrossingCounter` of JTS).
/// Returns true if the point is on the segment; otherwise adds to `crossings` if the ray crosses the segment.
bool countSegment(const Point & point, const Point & p1, const Point & p2, size_t & crossings)
{
    if (p1.x < point.x && p2.x < point.x)
        return false;
    if (point == p2)
        return true;
    if (p1.y == point.y && p2.y == point.y)
    {
        const Float64 min_x = std::min(p1.x, p2.x);
        const Float64 max_x = std::max(p1.x, p2.x);
        return point.x >= min_x && point.x <= max_x;
    }
    if ((p1.y > point.y && p2.y <= point.y) || (p2.y > point.y && p1.y <= point.y))
    {
        int side = orientation(p1, p2, point);
        if (side == 0)
            return true;
        if (p2.y < p1.y)
            side = -side;
        if (side > 0)
            ++crossings;
    }
    return false;
}

}

void sortTileRecursiveOrder(std::span<const Box> boxes, Vector<UInt32> & order, bool as_searched)
{
    const size_t count = boxes.size();
    order.resize(count);
    forEachIndexWithInterrupt(0, count, [&](size_t i) { order[i] = static_cast<UInt32>(i); });
    if (count < 2)
        return;
    checkInterrupt(count);

    constexpr size_t node_capacity = 10;

    /// The entries of the level that is being packed (the boxes, then the nodes), and for every entry the list
    /// of the boxes under it in the order of the search: its first and last box, linked by `next`.
    Vector<Box> entry_boxes(boxes.begin(), boxes.end());
    checkInterruptAfterPass(count);
    Vector<UInt32> entry_first(order);
    checkInterruptAfterPass(count);
    Vector<UInt32> entry_last(order);
    checkInterruptAfterPass(count);
    Vector<UInt32> next(count, none);
    checkInterruptAfterPass(count);
    Vector<UInt32> entries(order);
    checkInterruptAfterPass(count);
    Vector<Box> parent_boxes;
    Vector<UInt32> parent_first;
    Vector<UInt32> parent_last;

    auto centre_x = [&](UInt32 i) { return (entry_boxes[i].min_corner.x + entry_boxes[i].max_corner.x) / 2; };
    auto centre_y = [&](UInt32 i) { return (entry_boxes[i].min_corner.y + entry_boxes[i].max_corner.y) / 2; };

    while (true)
    {
        const size_t entry_count = entries.size();
        /// There can be millions of boxes (the faces of a polygonization): the query is looked at from the comparisons.
        std::stable_sort(entries.begin(), entries.end(), [&](UInt32 a, UInt32 b)
        {
            checkInterrupt();
            return centre_x(a) < centre_x(b);
        });
        const size_t leaf_count = (entry_count + node_capacity - 1) / node_capacity;
        const size_t slice_count = static_cast<size_t>(std::ceil(std::sqrt(static_cast<Float64>(leaf_count))));
        const size_t slice_capacity = (entry_count + slice_count - 1) / slice_count;

        parent_boxes.clear();
        parent_first.clear();
        parent_last.clear();
        for (size_t begin = 0; begin < entry_count; begin += slice_capacity)
        {
            const size_t end = std::min(entry_count, begin + slice_capacity);
            std::stable_sort(entries.begin() + begin, entries.begin() + end, [&](UInt32 a, UInt32 b)
            {
                checkInterrupt();
                return centre_y(a) < centre_y(b);
            });

            /// The nodes of the slice.
            for (size_t i = begin; i < end; ++i)
            {
                checkInterruptAtStep(i);
                const UInt32 entry = entries[i];
                if ((i - begin) % node_capacity == 0)
                {
                    parent_boxes.push_back(entry_boxes[entry]);
                    parent_first.push_back(entry_first[entry]);
                }
                else
                {
                    Box & box = parent_boxes.back();
                    box.min_corner.x = std::min(box.min_corner.x, entry_boxes[entry].min_corner.x);
                    box.min_corner.y = std::min(box.min_corner.y, entry_boxes[entry].min_corner.y);
                    box.max_corner.x = std::max(box.max_corner.x, entry_boxes[entry].max_corner.x);
                    box.max_corner.y = std::max(box.max_corner.y, entry_boxes[entry].max_corner.y);
                    next[parent_last.back()] = entry_first[entry];
                    parent_last.pop_back();
                }
                parent_last.push_back(entry_last[entry]);
            }
        }

        /// The first level gives the order of the leaves; the search goes down from the only node of the last level.
        if (!as_searched || parent_boxes.size() == 1)
        {
            size_t position = 0;
            checkInterrupt(count);
            for (size_t parent = 0; parent < parent_first.size(); ++parent)
                for (UInt32 i = parent_first[parent];; i = next[i])
                {
                    checkInterruptAtStep(position);
                    order[position] = i;
                    ++position;
                    if (i == parent_last[parent])
                        break;
                }
            return;
        }

        std::swap(entry_boxes, parent_boxes);
        std::swap(entry_first, parent_first);
        std::swap(entry_last, parent_last);
        entries.resize(entry_boxes.size());
        forEachIndexWithInterrupt(0, entries.size(), [&](size_t i) { entries[i] = static_cast<UInt32>(i); });
    }
}

bool isCounterClockwise(PointsView ring)
{
    if (ring.size() < 4)
        return false;
    const size_t count = ring.size() - 1;

    /// The highest point where the ring comes from below, and the point before it.
    Point up_high = ring[0];
    Point up_low;
    Float64 previous_y = up_high.y;
    size_t up_high_index = 0;
    for (size_t i = 1; i <= count; ++i)
    {
        checkInterruptAtStep(i);
        const Float64 y = ring[i].y;
        if (y > previous_y && y >= up_high.y)
        {
            up_high = ring[i];
            up_high_index = i;
            up_low = ring[i - 1];
        }
        previous_y = y;
    }
    /// A flat ring.
    if (up_high_index == 0)
        return false;

    /// The first point after it where the ring goes down, and the point before that one.
    size_t down_low_index = up_high_index;
    do
    {
        checkInterrupt();
        down_low_index = (down_low_index + 1) % count;
    } while (down_low_index != up_high_index && ring[down_low_index].y == up_high.y);

    const Point & down_low = ring[down_low_index];
    const size_t down_high_index = down_low_index > 0 ? down_low_index - 1 : count - 1;
    const Point & down_high = ring[down_high_index];

    if (up_high == down_high)
    {
        /// A peak: the turn at it tells.
        if (up_low == up_high || down_low == up_high || up_low == down_low)
            return false;
        return orientation(up_low, up_high, down_low) > 0;
    }
    /// A flat top: its direction tells.
    return down_high.x - up_high.x < 0;
}


void SegmentLocator::clear()
{
    lines.clear();
    segment_count = 0;
    query_count = 0;
    is_indexed = false;
}

void SegmentLocator::add(PointsView line)
{
    if (line.size() < 2)
        return;
    lines.push_back(line);
    segment_count += line.size() - 1;
}

void SegmentLocator::add(const GeometryView & geometry)
{
    for (const Part & part : geometry.parts)
        add(part.points());
    checkInterruptAfterPass(geometry.parts.size());
}

bool SegmentLocator::useIndex()
{
    if (is_indexed)
        return true;
    /// The index costs about as much as a few scans.
    ++query_count;
    if (segment_count < 64 || query_count <= 8)
        return false;

    boxes.clear();
    box_line.clear();
    box_segment.clear();
    for (size_t line = 0; line < lines.size(); ++line)
    {
        checkInterrupt();
        const PointsView points = lines[line];
        for (size_t i = 0; i + 1 < points.size(); i += segments_per_box)
        {
            checkInterrupt();
            const size_t end = std::min(points.size(), i + segments_per_box + 1);
            boxes.push_back(boxOf(points.subspan(i, end - i)));
            box_line.push_back(static_cast<UInt32>(line));
            box_segment.push_back(static_cast<UInt32>(i));
        }
    }
    tree.build(boxes);
    is_indexed = true;
    return true;
}

template <typename OnSegment>
void SegmentLocator::forSegmentsNear(const Box & box, OnSegment && on_segment)
{
    if (useIndex())
    {
        tree.query(box, [&](UInt32 id) -> bool
        {
            /// A search can go through a large part of the segments (the ray of a point of a comb crosses all its teeth),
            /// and there is a search for every edge of a graph.
            checkInterrupt(segments_per_box);
            const PointsView points = lines[box_line[id]];
            const size_t begin = box_segment[id];
            const size_t end = std::min(points.size() - 1, begin + segments_per_box);
            for (size_t i = begin; i < end; ++i)
                if (on_segment(points[i], points[i + 1]))
                    return true;
            return false;
        });
        return;
    }

    checkInterrupt(segment_count);
    for (const PointsView points : lines)
    {
        for (size_t i = 0; i + 1 < points.size(); ++i)
        {
            checkInterruptAtStep(i);
            if (on_segment(points[i], points[i + 1]))
                return;
        }
    }
}

Int8 SegmentLocator::locateInArea(const Point & point)
{
    size_t crossings = 0;
    bool on_boundary = false;
    const Float64 infinity = std::numeric_limits<Float64>::infinity();
    forSegmentsNear(Box(Point(point.x, point.y), Point(infinity, point.y)), [&](const Point & p1, const Point & p2)
    {
        on_boundary = countSegment(point, p1, p2, crossings);
        return on_boundary;
    });
    if (on_boundary)
        return LocationBoundary;
    return (crossings % 2) == 1 ? LocationInterior : LocationExterior;
}

bool SegmentLocator::isOnLine(const Point & point)
{
    bool found = false;
    forSegmentsNear(Box(point, point), [&](const Point & p1, const Point & p2)
    {
        found = inSegmentBox(p1, p2, point) && orientation(p1, p2, point) == 0;
        return found;
    });
    return found;
}


template <typename OnNew, typename OnMerge>
bool TopologyGraph::mergeEdges(const SegmentStrings & noded, OnNew && on_new, OnMerge && on_merge)
{
    points.clear();
    edge_ends.clear();
    labels.clear();
    failure = nullptr;

    size_t table_size = 16;
    while (table_size < 2 * noded.size())
        table_size *= 2;
    assignWithInterrupt(merge_table, table_size, none);
    const size_t mask = table_size - 1;

    /// The first two points of an edge read in the direction that does not depend on how the edge is written:
    /// two lines are the same edge if these are equal (the noding guarantees that the rest is equal then).
    auto key_of = [&](PointsView line, Point & first, Point & second) -> bool
    {
        int order = comparePoints(line.front(), line.back());
        if (order == 0)
            order = comparePoints(line[1], line[line.size() - 2]);
        if (order == 0)
            return false;
        first = order < 0 ? line.front() : line.back();
        second = order < 0 ? line[1] : line[line.size() - 2];
        return true;
    };

    for (size_t i = 0; i < noded.size(); ++i)
    {
        const PointsView line = noded.string(i);
        checkInterrupt(line.size());

        /// A piece that the noding has collapsed.
        if (line.size() < 2 || line[0] == line[1] || line[line.size() - 1] == line[line.size() - 2])
            continue;

        Point first;
        Point second;
        if (!key_of(line, first, second))
            return fail("Edge direction cannot be determined because endpoints are equal");

        UInt64 hash = hashCoordinate(0, first.x);
        hash = hashCoordinate(hash, first.y);
        hash = hashCoordinate(hash, second.x);
        hash = hashCoordinate(hash, second.y);

        size_t slot = hash & mask;
        UInt32 found = none;
        for (; merge_table[slot] != none; slot = (slot + 1) & mask)
        {
            const PointsView other = edgePoints(merge_table[slot]);
            Point other_first;
            Point other_second;
            key_of(other, other_first, other_second);
            if (other_first == first && other_second == second)
            {
                found = merge_table[slot];
                break;
            }
        }

        if (found == none)
        {
            const UInt32 edge = static_cast<UInt32>(edge_ends.size());
            merge_table[slot] = edge;
            appendWithInterrupt(points, line);
            edge_ends.push_back(static_cast<UInt32>(points.size()));
            on_new(edge, noded.tags[i]);
        }
        else
        {
            const PointsView other = edgePoints(found);
            if (other.size() != line.size())
                return fail("Merge of edges of different sizes - probable noding error");
            const bool same_direction = other[0] == line[0] && other[1] == line[1];
            on_merge(found, noded.tags[i], same_direction);
        }
    }
    return true;
}

bool TopologyGraph::buildOverlayEdges(const SegmentStrings & noded, bool has_edges[2])
{
    for (int index = 0; index < 2; ++index)
    {
        depth_delta[index].clear();
        source_dimension[index].clear();
        source_hole[index].clear();
        has_edges[index] = false;
    }

    auto parse = [](UInt32 tag, int index, Int8 & dimension, bool & is_hole, Int32 & delta)
    {
        const int tag_index = (tag & EdgeSource::second_geometry) ? 1 : 0;
        if (tag_index != index)
        {
            dimension = -1;
            is_hole = false;
            delta = 0;
            return;
        }
        const bool is_area = (tag & EdgeSource::area) != 0;
        dimension = is_area ? 2 : 1;
        is_hole = (tag & EdgeSource::hole) != 0;
        delta = is_area ? ((tag & EdgeSource::negative_depth) ? -1 : 1) : 0;
    };

    const bool ok = mergeEdges(
        noded,
        [&](UInt32, UInt32 tag)
        {
            has_edges[(tag & EdgeSource::second_geometry) ? 1 : 0] = true;
            for (int index = 0; index < 2; ++index)
            {
                Int8 dimension = 0;
                bool is_hole = false;
                Int32 delta = 0;
                parse(tag, index, dimension, is_hole, delta);
                source_dimension[index].push_back(dimension);
                source_hole[index].push_back(is_hole);
                depth_delta[index].push_back(delta);
            }
        },
        [&](UInt32 edge, UInt32 tag, bool same_direction)
        {
            has_edges[(tag & EdgeSource::second_geometry) ? 1 : 0] = true;
            for (int index = 0; index < 2; ++index)
            {
                Int8 dimension = 0;
                bool is_hole = false;
                Int32 delta = 0;
                parse(tag, index, dimension, is_hole, delta);
                /// The merged edge is of a hole unless one of the edges is of a shell.
                const bool is_shell = source_dimension[index][edge] == 2 && !source_hole[index][edge];
                const bool other_is_shell = dimension == 2 && !is_hole;
                source_hole[index][edge] = !(is_shell || other_is_shell);
                source_dimension[index][edge] = std::max(source_dimension[index][edge], dimension);
                depth_delta[index][edge] += same_direction ? delta : -delta;
            }
        });
    if (!ok)
        return false;

    labels.resize(edgeCount());
    for (size_t edge = 0; edge < edgeCount(); ++edge)
    {
        checkInterrupt();
        EdgeLabel & label = labels[edge];
        for (int index = 0; index < 2; ++index)
        {
            const Int8 dimension = source_dimension[index][edge];
            const Int32 delta = depth_delta[index][edge];
            if (dimension < 0)
                continue;
            if (dimension == 1)
            {
                label.dimension[index] = LabelLine;
                continue;
            }
            label.is_hole[index] = source_hole[index][edge];
            if (delta == 0)
            {
                label.dimension[index] = LabelCollapse;
                continue;
            }
            /// The area is on the right of a ring that is oriented as it should be.
            label.dimension[index] = LabelBoundary;
            label.left[index] = delta > 0 ? LocationExterior : LocationInterior;
            label.right[index] = delta > 0 ? LocationInterior : LocationExterior;
            label.line[index] = LocationInterior;
        }
    }

    buildStars();
    return true;
}

bool TopologyGraph::buildWindingEdges(const SegmentStrings & noded)
{
    passages.clear();
    group_count = 0;
    const bool ok = mergeEdges(
        noded,
        [&](UInt32 edge, UInt32 tag)
        {
            passages.push_back(Passage{edge, tag >> 1, (tag & 1) ? -1 : 1});
            group_count = std::max<size_t>(group_count, (tag >> 1) + 1);
        },
        [&](UInt32 edge, UInt32 tag, bool same_direction)
        {
            const Int32 count = (tag & 1) ? -1 : 1;
            passages.push_back(Passage{edge, tag >> 1, same_direction ? count : -count});
            group_count = std::max<size_t>(group_count, (tag >> 1) + 1);
        });
    if (!ok)
        return false;

    /// The passages in the order of the edges.
    assignWithInterrupt(passage_begin, edgeCount() + 1, 0);
    forEachWithInterrupt(passages, [&](const Passage & passage) { ++passage_begin[passage.edge + 1]; });
    forEachIndexWithInterrupt(0, edgeCount(), [&](size_t edge) { passage_begin[edge + 1] += passage_begin[edge]; });
    resizeWithInterrupt(sorted_passages, passages.size());
    sort_buffer.assign(passage_begin.begin(), passage_begin.end());
    checkInterruptAfterPass(edgeCount());
    for (size_t i = 0; i < passages.size(); ++i)
    {
        checkInterruptAtStep(i);
        const Passage & passage = passages[i];
        sorted_passages[sort_buffer[passage.edge]] = passage;
        ++sort_buffer[passage.edge];
    }

    buildStars();
    return true;
}

bool TopologyGraph::buildPlainEdges(const SegmentStrings & noded)
{
    const bool ok = mergeEdges(noded, [](UInt32, UInt32) {}, [](UInt32, UInt32, bool) {});
    if (!ok)
        return false;
    buildStars();
    return true;
}

void TopologyGraph::buildSeparateEdges(const SegmentStrings & lines)
{
    points.clear();
    edge_ends.clear();
    labels.clear();
    failure = nullptr;
    for (size_t i = 0; i < lines.size(); ++i)
    {
        const PointsView line = lines.string(i);
        checkInterrupt(line.size());
        if (line.size() < 2)
            continue;
        appendWithInterrupt(points, line);
        edge_ends.push_back(static_cast<UInt32>(points.size()));
    }
    buildStars();
}

bool TopologyGraph::lessAngle(UInt32 a, UInt32 b) const
{
    const Point & direction_a = directionPoint(a);
    const Point & direction_b = directionPoint(b);
    if (direction_a == direction_b)
        return false;
    const Point & center = origin(a);
    const int quadrant_a = quadrant(center, direction_a);
    const int quadrant_b = quadrant(center, direction_b);
    if (quadrant_a != quadrant_b)
        return quadrant_a < quadrant_b;
    return orientation(center, direction_b, direction_a) < 0;
}

void TopologyGraph::buildStars()
{
    const size_t count = halfEdgeCount();
    resizeWithInterrupt(origin_next, count);
    resizeWithInterrupt(node_of, count);
    node_edge.clear();
    node_first.clear();
    assignWithInterrupt(flags, count, 0);

    /// The half-edges in the order of their origins: the ones of a node are together.
    resizeWithInterrupt(origin_keys, count);
    for (size_t i = 0; i < count; ++i)
    {
        checkInterrupt();
        const Point & point = origin(static_cast<UInt32>(i));
        origin_keys[i] = OriginKey{point.x, point.y, static_cast<UInt32>(i)};
    }
    /// There can be millions of edges.
    interruptibleSort(origin_keys.begin(), origin_keys.end(), [](const OriginKey & a, const OriginKey & b)
    {
        if (a.x != b.x)
            return a.x < b.x;
        if (a.y != b.y)
            return a.y < b.y;
        return a.half_edge < b.half_edge;
    });

    for (size_t begin = 0; begin < count;)
    {
        /// Hundreds of thousands of half-edges can start at one node: they are found in blocks, with a look at the query
        /// between them.
        const size_t end = findIndexWithInterrupt(begin + 1, count, [&](size_t i)
        {
            return origin_keys[i].x != origin_keys[begin].x || origin_keys[i].y != origin_keys[begin].y;
        });
        checkInterrupt();

        const UInt32 node = static_cast<UInt32>(node_edge.size());
        node_edge.push_back(origin_keys[begin].half_edge);

        /// The half-edges of the node counterclockwise. The comparison is an ordering as long as the orientation
        /// predicate is exact; the sorts used here stay in bounds even if it is not.
        star_buffer.clear();
        for (size_t i = begin; i < end; ++i)
        {
            checkInterruptAtStep(i - begin);
            star_buffer.push_back(origin_keys[i].half_edge);
        }
        if (star_buffer.size() >= interrupt_period)
        {
            /// Millions of lines can meet in one point. The half-edges of one direction stay in the order of
            /// a stable sort, so the range is not divided before the sort as `interruptibleSort` does it:
            /// the comparison counts the steps, and that is nothing next to its exact predicate.
            std::stable_sort(star_buffer.begin(), star_buffer.end(), [&](UInt32 a, UInt32 b)
            {
                checkInterrupt();
                return lessAngle(a, b);
            });
        }
        else if (star_buffer.size() > 16)
            std::stable_sort(star_buffer.begin(), star_buffer.end(), [&](UInt32 a, UInt32 b) { return lessAngle(a, b); });
        else
        {
            for (size_t i = 1; i < star_buffer.size(); ++i)
            {
                const UInt32 value = star_buffer[i];
                size_t j = i;
                for (; j > 0 && lessAngle(value, star_buffer[j - 1]); --j)
                    star_buffer[j] = star_buffer[j - 1];
                star_buffer[j] = value;
            }
        }

        node_first.push_back(star_buffer[0]);
        for (size_t i = 0; i < star_buffer.size(); ++i)
        {
            checkInterruptAtStep(i);
            node_of[star_buffer[i]] = node;
            origin_next[star_buffer[i]] = star_buffer[i + 1 == star_buffer.size() ? 0 : i + 1];
        }
        begin = end;
    }
}

size_t TopologyGraph::degree(UInt32 half_edge) const
{
    size_t result = 0;
    UInt32 e = half_edge;
    do
    {
        ++result;
        e = origin_next[e];
    } while (e != half_edge);
    return result;
}


bool TopologyGraph::propagateAreaLocations(UInt32 node_half_edge, int index)
{
    if (origin_next[node_half_edge] == node_half_edge)
        return true;

    /// Starts from a boundary edge of the geometry: the locations of its sides are known.
    UInt32 start = node_half_edge;
    while (!label(start).isBoundary(index))
    {
        start = origin_next[start];
        if (start == node_half_edge)
            return true;
    }

    /// Goes around the node counterclockwise: the left side of an edge is the right side of the next one.
    Int8 location = label(start).leftOf(index, isForward(start));
    for (UInt32 e = origin_next[start]; e != start; e = origin_next[e])
    {
        EdgeLabel & edge_label = labels[e >> 1];
        if (!edge_label.isBoundary(index))
        {
            edge_label.line[index] = location;
            continue;
        }
        if (edge_label.rightOf(index, isForward(e)) != location)
            return fail("side location conflict");
        location = edge_label.leftOf(index, isForward(e));
        if (location == LocationNone)
            return fail("found single null side");
    }
    return true;
}

void TopologyGraph::propagateLinearLocations(int index, bool is_input_line)
{
    /// The edges whose location is known, the first one on the top of the stack.
    stack.clear();
    for (size_t i = halfEdgeCount(); i > 0; --i)
    {
        checkInterruptAtStep(i);
        const EdgeLabel & edge_label = label(static_cast<UInt32>(i - 1));
        if (edge_label.isLinear(index) && !edge_label.isLineLocationUnknown(index))
            stack.push_back(static_cast<UInt32>(i - 1));
    }

    while (!stack.empty())
    {
        const UInt32 node_half_edge = stack.back();
        stack.pop_back();
        checkInterrupt();

        const Int8 location = label(node_half_edge).line[index];
        /// A line of a linear geometry tells only where the exterior goes on.
        if (is_input_line && location != LocationExterior)
            continue;

        for (UInt32 e = origin_next[node_half_edge]; e != node_half_edge; e = origin_next[e])
        {
            EdgeLabel & edge_label = labels[e >> 1];
            if (edge_label.isLineLocationUnknown(index))
            {
                edge_label.line[index] = location;
                stack.push_back(sym(e));
            }
        }
    }
}

bool TopologyGraph::labelOverlay(const OverlayInput & input)
{
    /// 1. Around every node, from the boundaries of the areas to the other edges.
    for (const UInt32 node_half_edge : node_edge)
    {
        checkInterrupt();
        for (int index = 0; index < 2; ++index)
            if (input.isArea(index) && !propagateAreaLocations(node_half_edge, index))
                return false;
    }

    /// 2. Along the connected lines and collapsed boundaries.
    for (int index = 0; index < 2; ++index)
        if (index == 0 || input.hasEdges(index))
            propagateLinearLocations(index, input.isLine(index));

    /// 3. A collapsed boundary whose location is still not known is in the area if it is of a hole.
    for (EdgeLabel & edge_label : labels)
    {
        checkInterrupt();
        for (int index = 0; index < 2; ++index)
            if (edge_label.isLineLocationUnknown(index) && edge_label.isCollapse(index))
                edge_label.line[index] = edge_label.is_hole[index] ? LocationInterior : LocationExterior;
    }

    for (int index = 0; index < 2; ++index)
        if (index == 0 || input.hasEdges(index))
            propagateLinearLocations(index, input.isLine(index));

    /// 4. The edges that are not connected to the other geometry: where their ends are in it.
    for (size_t edge = 0; edge < edgeCount(); ++edge)
    {
        checkInterruptAtStep(edge);
        EdgeLabel & edge_label = labels[edge];
        for (int index = 0; index < 2; ++index)
        {
            if (!edge_label.isLineLocationUnknown(index))
                continue;
            Int8 location = LocationExterior;
            if (input.isArea(index) && !input.is_collapsed[index] && input.locator[index] && !input.locator[index]->empty())
            {
                const UInt32 half_edge = static_cast<UInt32>(2 * edge);
                const bool is_interior = input.locator[index]->locateInArea(origin(half_edge)) != LocationExterior
                    && input.locator[index]->locateInArea(destination(half_edge)) != LocationExterior;
                location = is_interior ? LocationInterior : LocationExterior;
            }
            edge_label.setAll(index, location);
        }
    }
    return true;
}

void TopologyGraph::markResultArea(OperationCode operation)
{
    for (size_t edge = 0; edge < edgeCount(); ++edge)
    {
        checkInterruptAtStep(edge);
        const EdgeLabel & edge_label = labels[edge];
        if (!edge_label.isBoundaryEither())
            continue;
        const bool forward = isResultOfOperation(operation, edge_label.rightOrLine(0, true), edge_label.rightOrLine(1, true));
        const bool backward = isResultOfOperation(operation, edge_label.rightOrLine(0, false), edge_label.rightOrLine(1, false));
        /// An edge with the result on both sides is inside the result.
        if (forward != backward)
            flags[2 * edge + (forward ? 0 : 1)] |= flag_result_area;
    }
}


bool TopologyGraph::linkResultAreaMaxRingAtNode(UInt32 node_half_edge)
{
    /// Around the node counterclockwise: every incoming edge of the result is followed by the next outgoing one.
    const UInt32 end_out = origin_next[node_half_edge];
    UInt32 current_out = end_out;
    UInt32 current_result_in = none;
    bool is_linking = false;
    do
    {
        if (current_result_in != none && next_result_max[current_result_in] != none)
            return true;

        if (!is_linking)
        {
            const UInt32 current_in = sym(current_out);
            if (flags[current_in] & flag_result_area)
            {
                current_result_in = current_in;
                is_linking = true;
            }
        }
        else if (flags[current_out] & flag_result_area)
        {
            next_result_max[current_result_in] = current_out;
            is_linking = false;
        }
        current_out = origin_next[current_out];
    } while (current_out != end_out);

    if (is_linking)
        return fail("no outgoing edge found");
    return true;
}

bool TopologyGraph::linkMinRingEdgesAtNode(UInt32 node_half_edge, UInt32 max_ring)
{
    /// Around the node counterclockwise, the edges of one maximal ring only: an incoming edge is followed
    /// by the outgoing edge before it, which cuts the maximal ring into rings that do not touch themselves.
    const UInt32 end_out = node_half_edge;
    UInt32 current_max_ring_out = end_out;
    UInt32 current_out = origin_next[end_out];
    do
    {
        const UInt32 current_in = sym(current_out);
        if (max_ring_of[current_in] == max_ring && next_result[current_in] != none)
            return true;

        if (current_max_ring_out == none)
        {
            if (max_ring_of[current_out] == max_ring)
                current_max_ring_out = current_out;
        }
        else if (max_ring_of[current_in] == max_ring)
        {
            next_result[current_in] = current_max_ring_out;
            current_max_ring_out = none;
        }
        current_out = origin_next[current_out];
    } while (current_out != end_out);

    if (current_max_ring_out != none)
        return fail("Unmatched edge found during min-ring linking");
    return true;
}

bool TopologyGraph::buildMinimalRing(UInt32 start)
{
    const UInt32 ring = static_cast<UInt32>(ring_ends.size());
    const size_t begin = ring_points.size();

    auto add = [&](const Point & point)
    {
        if (ring_points.size() == begin || !(ring_points.back() == point))
            ring_points.push_back(point);
    };

    UInt32 edge = start;
    do
    {
        if (ring_of[edge] == ring)
            return fail("Edge visited twice during ring-building");

        const PointsView edge_points = edgePoints(edge >> 1);
        checkInterrupt(edge_points.size());
        const bool is_first = ring_points.size() == begin;
        if (isForward(edge))
        {
            for (size_t i = is_first ? 0 : 1; i < edge_points.size(); ++i)
            {
                checkInterruptAtStep(i);
                add(edge_points[i]);
            }
        }
        else
        {
            for (size_t i = edge_points.size() - (is_first ? 0 : 1); i > 0; --i)
            {
                checkInterruptAtStep(i);
                add(edge_points[i - 1]);
            }
        }

        ring_of[edge] = ring;
        edge = next_result[edge];
        if (edge == none)
            return fail("Found null edge in ring");
    } while (edge != start);

    if (!(ring_points[begin] == ring_points.back()))
        ring_points.push_back(ring_points[begin]);
    if (ring_points.size() - begin < 4)
        return fail("Invalid number of points in a ring of the result");

    ring_ends.push_back(static_cast<UInt32>(ring_points.size()));
    const PointsView ring_view = ringPoints(ring);
    ring_is_hole.push_back(isCounterClockwise(ring_view));
    ring_shell.push_back(none);
    ring_boxes.push_back(boxOf(ring_view));
    hole_next.push_back(none);
    hole_first.push_back(none);
    hole_last.push_back(none);
    return true;
}

void TopologyGraph::addHole(UInt32 shell, UInt32 hole)
{
    ring_shell[hole] = shell;
    if (hole_first[shell] == none)
        hole_first[shell] = hole;
    else
        hole_next[hole_last[shell]] = hole;
    hole_last[shell] = hole;
}

bool TopologyGraph::placeFreeHoles()
{
    if (free_holes.empty())
        return true;

    shell_boxes.clear();
    for (const UInt32 shell : shells)
        shell_boxes.push_back(ring_boxes[shell]);
    checkInterruptAfterPass(shells.size());
    shell_tree.build(shell_boxes);
    shell_locators.clear();
    assignWithInterrupt(shell_locator_of, shells.size(), none);

    for (const UInt32 hole : free_holes)
    {
        const Box & hole_box = ring_boxes[hole];
        candidates.clear();
        shell_tree.query(hole_box, [&](UInt32 id) { candidates.push_back(id); });
        checkInterrupt(candidates.size() + 1);
        /// The numbers are different, so the order does not depend on the algorithm.
        interruptibleSort(candidates.begin(), candidates.end(), [](UInt32 a, UInt32 b) { return a < b; });

        /// The smallest of the shells that have the hole inside.
        UInt32 containing = none;
        for (const UInt32 candidate : candidates)
        {
            checkInterrupt();
            const UInt32 shell = shells[candidate];
            const Box & shell_box = ring_boxes[shell];
            /// A free hole does not touch its shell, so it is strictly inside the box of the shell.
            if (!(hole_box.min_corner.x > shell_box.min_corner.x && hole_box.max_corner.x < shell_box.max_corner.x
                    && hole_box.min_corner.y > shell_box.min_corner.y && hole_box.max_corner.y < shell_box.max_corner.y))
                continue;

            if (shell_locator_of[candidate] == none)
            {
                shell_locator_of[candidate] = static_cast<UInt32>(shell_locators.size());
                growIfFullWithInterrupt(shell_locators);
                shell_locators.emplace_back();
                shell_locators.back().add(ringPoints(shell));
            }
            SegmentLocator & locator = shell_locators[shell_locator_of[candidate]];

            bool is_inside = false;
            for (const Point & point : ringPoints(hole))
            {
                const Int8 location = locator.locateInArea(point);
                if (location == LocationBoundary)
                    continue;
                is_inside = location == LocationInterior;
                break;
            }
            if (!is_inside)
                continue;

            if (containing != none)
            {
                const Box & best = ring_boxes[containing];
                if (!(shell_box.min_corner.x >= best.min_corner.x && shell_box.max_corner.x <= best.max_corner.x
                        && shell_box.min_corner.y >= best.min_corner.y && shell_box.max_corner.y <= best.max_corner.y))
                    continue;
            }
            containing = shell;
        }

        if (containing == none)
            return fail("unable to assign free hole to a shell");
        addHole(containing, hole);
    }
    return true;
}

bool TopologyGraph::buildPolygons(Geometry & result)
{
    const size_t count = halfEdgeCount();
    assignWithInterrupt(next_result_max, count, none);
    assignWithInterrupt(max_ring_of, count, none);
    assignWithInterrupt(next_result, count, none);
    assignWithInterrupt(ring_of, count, none);
    ring_points.clear();
    ring_ends.clear();
    ring_is_hole.clear();
    ring_shell.clear();
    ring_boxes.clear();
    hole_next.clear();
    hole_first.clear();
    hole_last.clear();
    shells.clear();
    free_holes.clear();
    max_ring_starts.clear();

    for (size_t i = 0; i < count; ++i)
    {
        checkInterrupt();
        if ((flags[i] & flag_result_area) && !linkResultAreaMaxRingAtNode(static_cast<UInt32>(i)))
            return false;
    }

    /// The maximal rings: the closed walks along the linked edges. Such a ring can touch itself.
    for (size_t i = 0; i < count; ++i)
    {
        checkInterruptAtStep(i);
        if (!(flags[i] & flag_result_area) || max_ring_of[i] != none)
            continue;
        if (!labels.empty() && !labels[i >> 1].isBoundaryEither())
            continue;

        const UInt32 max_ring = static_cast<UInt32>(max_ring_starts.size());
        const UInt32 start = static_cast<UInt32>(i);
        max_ring_starts.push_back(start);
        UInt32 edge = start;
        do
        {
            checkInterrupt();
            if (max_ring_of[edge] == max_ring)
                return fail("Ring edge visited twice");
            if (next_result_max[edge] == none)
                return fail("Ring edge missing");
            max_ring_of[edge] = max_ring;
            edge = next_result_max[edge];
        } while (edge != start);
    }

    /// The minimal rings of every maximal ring: at most one of them is a shell, and the other ones are its holes.
    for (size_t max_ring = 0; max_ring < max_ring_starts.size(); ++max_ring)
    {
        const UInt32 start = max_ring_starts[max_ring];
        UInt32 edge = start;
        do
        {
            checkInterrupt();
            if (!linkMinRingEdgesAtNode(edge, static_cast<UInt32>(max_ring)))
                return false;
            edge = next_result_max[edge];
        } while (edge != start);

        const size_t first_ring = ring_ends.size();
        edge = start;
        do
        {
            checkInterrupt();
            if (ring_of[edge] == none && !buildMinimalRing(edge))
                return false;
            edge = next_result_max[edge];
        } while (edge != start);

        UInt32 shell = none;
        size_t shell_count = 0;
        for (size_t ring = first_ring; ring < ring_ends.size(); ++ring)
        {
            if (!ring_is_hole[ring])
            {
                shell = static_cast<UInt32>(ring);
                ++shell_count;
            }
        }
        checkInterruptAfterPass(ring_ends.size() - first_ring);
        if (shell_count > 1)
            return fail("found two shells in EdgeRing list");

        if (shell != none)
        {
            for (size_t ring = first_ring; ring < ring_ends.size(); ++ring)
                if (ring_is_hole[ring])
                    addHole(shell, static_cast<UInt32>(ring));
            shells.push_back(shell);
        }
        else
        {
            for (size_t ring = first_ring; ring < ring_ends.size(); ++ring)
                free_holes.push_back(static_cast<UInt32>(ring));
        }
    }

    if (!placeFreeHoles())
        return false;

    for (const UInt32 shell : shells)
    {
        checkInterrupt();
        result.addPart(ringPoints(shell));
        for (UInt32 hole = hole_first[shell]; hole != none; hole = hole_next[hole])
        {
            checkInterrupt();
            result.addPart(ringPoints(hole));
        }
        result.endPolygon();
    }
    return true;
}


bool TopologyGraph::isResultLine(
    const EdgeLabel & edge_label, OperationCode operation, bool has_result_area, bool allow_collapse, int area_index) const
{
    /// The boundary of one area is not a line of the result, and neither is a collapsed boundary inside its area.
    if (edge_label.isBoundarySingleton() || edge_label.isInteriorCollapse())
        return false;
    if (!allow_collapse && edge_label.isBoundaryCollapse())
        return false;

    if (operation != OperationIntersection)
    {
        if (edge_label.isCollapseAndNotPartInterior())
            return false;
        /// A line inside the area of the result is not in the result of a union or a difference.
        if (has_result_area && edge_label.line[area_index == 0 ? 0 : 1] == LocationInterior)
            return false;
    }

    auto effective_location = [&](int index)
    {
        return edge_label.isCollapse(index) || edge_label.isLine(index) ? static_cast<Int8>(LocationInterior) : edge_label.line[index];
    };
    return isResultOfOperation(operation, effective_location(0), effective_location(1));
}

void TopologyGraph::addMergedLine(UInt32 start, Geometry & result)
{
    const size_t begin = result.points.size();
    result.points.push_back(origin(start));

    UInt32 half_edge = start;
    while (true)
    {
        flags[half_edge] |= flag_visited;
        flags[sym(half_edge)] |= flag_visited;

        const PointsView edge_points = edgePoints(half_edge >> 1);
        checkInterrupt(edge_points.size());
        if (isForward(half_edge))
        {
            for (size_t i = 1; i < edge_points.size(); ++i)
            {
                checkInterruptAtStep(i);
                result.points.push_back(edge_points[i]);
            }
        }
        else
        {
            for (size_t i = edge_points.size() - 1; i > 0; --i)
            {
                checkInterruptAtStep(i);
                result.points.push_back(edge_points[i - 1]);
            }
        }

        /// The line goes on through a node where exactly two edges of the result meet.
        const UInt32 back = sym(half_edge);
        if (line_degree[node_of[back]] != 2)
            break;
        UInt32 next = none;
        for (UInt32 e = origin_next[back]; e != back; e = origin_next[e])
        {
            if ((flags[e] & flag_result_line) && !(flags[e] & flag_visited))
            {
                next = e;
                break;
            }
        }
        if (next == none)
            break;
        half_edge = next;
    }

    /// The line has the direction of its first edge.
    if (!isForward(start))
        reverseWithInterrupt(result.points.data() + begin, result.points.data() + result.points.size());
    result.endPart();
}

void TopologyGraph::buildLines(
    const OverlayInput & input, OperationCode operation, bool has_result_area, bool allow_collapse, Geometry & result)
{
    const int area_index = input.areaIndex();
    assignWithInterrupt(line_degree, node_edge.size(), 0);
    has_dropped_collapse_lines = false;
    bool has_lines = false;
    for (size_t edge = 0; edge < edgeCount(); ++edge)
    {
        checkInterruptAtStep(edge);
        if ((flags[2 * edge] | flags[2 * edge + 1]) & (flag_result_area | flag_result_line))
            continue;
        if (!isResultLine(labels[edge], operation, has_result_area, allow_collapse, area_index))
        {
            if (!allow_collapse && labels[edge].isBoundaryCollapse()
                && isResultLine(labels[edge], operation, has_result_area, true, area_index))
                has_dropped_collapse_lines = true;
            continue;
        }
        flags[2 * edge] |= flag_result_line;
        flags[2 * edge + 1] |= flag_result_line;
        ++line_degree[node_of[2 * edge]];
        ++line_degree[node_of[2 * edge + 1]];
        has_lines = true;
    }
    if (!has_lines)
        return;

    /// The lines that start in the nodes where the lines end or branch, and then the closed lines.
    const size_t count = halfEdgeCount();
    for (size_t i = 0; i < count; ++i)
    {
        checkInterruptAtStep(i);
        if ((flags[i] & flag_result_line) && !(flags[i] & flag_visited) && line_degree[node_of[i]] != 2)
            addMergedLine(static_cast<UInt32>(i), result);
    }
    for (size_t i = 0; i < count; ++i)
    {
        checkInterruptAtStep(i);
        if ((flags[i] & flag_result_line) && !(flags[i] & flag_visited))
            addMergedLine(static_cast<UInt32>(i), result);
    }
}

void TopologyGraph::buildIntersectionPoints(Geometry & result)
{
    /// A node where edges of both geometries meet and no edge of the result does.
    candidates.clear();
    for (const UInt32 node_half_edge : node_edge)
    {
        checkInterrupt();
        bool is_of[2] = {false, false};
        bool in_result = false;
        UInt32 e = node_half_edge;
        do
        {
            if (flags[e] & (flag_result_area | flag_result_line))
            {
                in_result = true;
                break;
            }
            const EdgeLabel & edge_label = label(e);
            for (int index = 0; index < 2; ++index)
                is_of[index] |= edge_label.isBoundary(index) || edge_label.isLine(index);
            e = origin_next[e];
        } while (e != node_half_edge);

        if (!in_result && is_of[0] && is_of[1])
            candidates.push_back(node_half_edge);
    }

    /// The order of PostGIS: it keeps the nodes in a hash table that, as a rule, lists them from the last one
    /// to the first one in the order of the edges.
    /// The half-edges are different, so the order does not depend on the algorithm.
    interruptibleSort(candidates.begin(), candidates.end(), [](UInt32 a, UInt32 b) { return a < b; });
    for (size_t i = candidates.size(); i > 0; --i)
    {
        checkInterruptAtStep(i);
        result.add(origin(candidates[i - 1]));
    }
}


bool TopologyGraph::computeFaces()
{
    const size_t count = halfEdgeCount();
    assignWithInterrupt(cycle_of, count, none);
    cycle_start.clear();
    for (size_t i = 0; i < count; ++i)
    {
        checkInterruptAtStep(i);
        if (cycle_of[i] != none)
            continue;
        const UInt32 cycle = static_cast<UInt32>(cycle_start.size());
        cycle_start.push_back(static_cast<UInt32>(i));
        UInt32 e = static_cast<UInt32>(i);
        do
        {
            checkInterrupt();
            cycle_of[e] = cycle;
            e = cycleNext(e);
        } while (e != i);
    }
    const size_t cycle_count = cycle_start.size();

    /// The connected parts of the graph, by their nodes. A part is known by its least node,
    /// which is its leftmost node (the lowest of the leftmost ones).
    const size_t node_count = node_edge.size();
    resizeWithInterrupt(component_of, node_count);
    forEachIndexWithInterrupt(0, node_count, [&](size_t i) { component_of[i] = static_cast<UInt32>(i); });
    auto find = [&](UInt32 node)
    {
        while (component_of[node] != node)
        {
            component_of[node] = component_of[component_of[node]];
            node = component_of[node];
        }
        return node;
    };
    for (size_t edge = 0; edge < edgeCount(); ++edge)
    {
        checkInterruptAtStep(edge);
        const UInt32 a = find(node_of[2 * edge]);
        const UInt32 b = find(node_of[2 * edge + 1]);
        /// The least node is the root.
        if (a < b)
            component_of[b] = a;
        else if (b < a)
            component_of[a] = b;
    }

    /// The faces: the cycles, where the outer cycle of every part is joined with the cycle of the other parts
    /// that surrounds it, or with the unbounded face (the number `cycle_count`).
    cycle_parent.resize(cycle_count + 1);
    checkInterruptAfterPass(cycle_count);
    forEachIndexWithInterrupt(0, cycle_count + 1, [&](size_t i) { cycle_parent[i] = static_cast<UInt32>(i); });
    auto find_face = [&](UInt32 cycle)
    {
        while (cycle_parent[cycle] != cycle)
        {
            cycle_parent[cycle] = cycle_parent[cycle_parent[cycle]];
            cycle = cycle_parent[cycle];
        }
        return cycle;
    };

    size_t component_count = 0;
    for (size_t node = 0; node < node_count; ++node)
    {
        checkInterruptAtStep(node);
        component_count += find(static_cast<UInt32>(node)) == node;
    }

    /// The leftmost point of every part (the lowest of the leftmost ones): to the left of it there is nothing of
    /// the part. It is the least node, or a vertex inside an edge that is to the left of all nodes: a ring that
    /// meets nothing is one edge with one node, its first point.
    assignWithInterrupt(extreme_edge, node_count, none);
    assignWithInterrupt(extreme_position, node_count, none);
    for (size_t edge = 0; edge < edgeCount(); ++edge)
    {
        const UInt32 root = find(node_of[2 * edge]);
        const size_t end = edge_ends[edge];
        checkInterrupt(end - edgeBegin(edge));
        for (size_t i = edgeBegin(edge) + 1; i + 1 < end; ++i)
        {
            checkInterruptAtStep(i);
            const Point & best = extreme_position[root] == none ? origin(node_edge[root]) : points[extreme_position[root]];
            if (points[i].x < best.x || (points[i].x == best.x && points[i].y < best.y))
            {
                extreme_edge[root] = static_cast<UInt32>(edge);
                extreme_position[root] = static_cast<UInt32>(i);
            }
        }
    }

    /// For the index of the segments of all edges: a few consecutive segments in a box.
    constexpr size_t segments_per_box = 8;
    if (component_count > 1)
    {
        ray_boxes.clear();
        ray_box_edge.clear();
        ray_box_segment.clear();
        for (size_t edge = 0; edge < edgeCount(); ++edge)
        {
            checkInterrupt();
            const PointsView edge_points = edgePoints(edge);
            for (size_t i = 0; i + 1 < edge_points.size(); i += segments_per_box)
            {
                checkInterrupt();
                const size_t end = std::min(edge_points.size(), i + segments_per_box + 1);
                ray_boxes.push_back(boxOf(edge_points.subspan(i, end - i)));
                ray_box_edge.push_back(static_cast<UInt32>(edge));
                ray_box_segment.push_back(static_cast<UInt32>(i));
            }
        }
        ray_tree.build(ray_boxes);
    }

    for (size_t node = 0; node < node_count; ++node)
    {
        checkInterruptAtStep(node);
        if (find(static_cast<UInt32>(node)) != node)
            continue;
        checkInterrupt();

        /// The outer cycle of the part has on its right the points on the left of its leftmost point.
        Point center;
        UInt32 outer_cycle = none;
        if (extreme_position[node] == none)
        {
            /// All edges of the node go to the right or straight up; the cycle is the one of the edge with the least angle.
            center = origin(node_edge[node]);
            UInt32 lowest = node_edge[node];
            for (UInt32 e = origin_next[lowest]; e != node_edge[node]; e = origin_next[e])
            {
                const bool e_is_down = directionPoint(e).y < center.y;
                const bool lowest_is_down = directionPoint(lowest).y < center.y;
                if (e_is_down != lowest_is_down ? e_is_down : lessAngle(e, lowest))
                    lowest = e;
            }
            outer_cycle = cycle_of[lowest];
        }
        else
        {
            /// The edge goes around the vertex, which is its leftmost point: the outside is on the right of the edge
            /// if it turns left there, and on the right of the reversed edge otherwise.
            const size_t position = extreme_position[node];
            center = points[position];
            const bool is_left_turn = orientation(points[position - 1], center, points[position + 1]) >= 0;
            outer_cycle = cycle_of[2 * extreme_edge[node] + (is_left_turn ? 0 : 1)];
        }

        UInt32 surrounding = static_cast<UInt32>(cycle_count);
        if (component_count > 1)
        {
            /// A ray from the leftmost point to the left, a little above it: it does not meet the part itself, and
            /// the nearest segment of another part that it meets has the face of this part on its right, if the segment
            /// is read upwards.
            bool has_hit = false;
            Point hit_low;
            Point hit_high;
            UInt32 hit_cycle = none;

            const Float64 infinity = std::numeric_limits<Float64>::infinity();
            ray_tree.query(Box(Point(-infinity, center.y), Point(center.x, center.y)), [&](UInt32 id)
            {
                /// A ray can meet the boxes of many other parts, and there is a ray for every part.
                checkInterrupt(segments_per_box);
                const UInt32 edge = ray_box_edge[id];
                if (find(node_of[2 * edge]) == node)
                    return;
                const PointsView edge_points = edgePoints(edge);
                const size_t begin = ray_box_segment[id];
                const size_t end = std::min(edge_points.size() - 1, begin + segments_per_box);
                for (size_t i = begin; i < end; ++i)
                {
                    const Point & a = edge_points[i];
                    const Point & b = edge_points[i + 1];
                    const bool is_upward = a.y <= center.y && center.y < b.y;
                    const bool is_downward = b.y <= center.y && center.y < a.y;
                    if (!is_upward && !is_downward)
                        continue;
                    const Point & low = is_upward ? a : b;
                    const Point & high = is_upward ? b : a;
                    if (orientation(low, high, center) >= 0)
                        continue;

                    /// Is it nearer than the best one? The segments do not cross, so an end of one of them
                    /// that is in the range of the other one tells on which side it is.
                    bool is_nearer = true;
                    if (has_hit)
                    {
                        int side = 0;
                        if (low.y >= hit_low.y)
                        {
                            side = orientation(hit_low, hit_high, low);
                            if (side == 0)
                                side = orientation(hit_low, hit_high, high);
                        }
                        else
                        {
                            side = -orientation(low, high, hit_low);
                            if (side == 0)
                                side = -orientation(low, high, hit_high);
                        }
                        is_nearer = side < 0;
                    }
                    if (is_nearer)
                    {
                        has_hit = true;
                        hit_low = low;
                        hit_high = high;
                        hit_cycle = cycle_of[2 * edge + (is_upward ? 0 : 1)];
                    }
                }
            });
            if (has_hit)
                surrounding = hit_cycle;
        }

        const UInt32 a = find_face(outer_cycle);
        const UInt32 b = find_face(surrounding);
        if (a != b)
            cycle_parent[a] = b;
    }

    /// The numbers of the faces; the unbounded one is 0.
    assignWithInterrupt(face_number, cycle_count + 1, none);
    face_number[find_face(static_cast<UInt32>(cycle_count))] = 0;
    face_count = 1;
    for (size_t cycle = 0; cycle < cycle_count; ++cycle)
    {
        checkInterruptAtStep(cycle);
        const UInt32 root = find_face(static_cast<UInt32>(cycle));
        if (face_number[root] == none)
        {
            face_number[root] = static_cast<UInt32>(face_count);
            ++face_count;
        }
    }
    resizeWithInterrupt(face_of_cycle, cycle_count);
    for (size_t cycle = 0; cycle < cycle_count; ++cycle)
    {
        checkInterruptAtStep(cycle);
        face_of_cycle[cycle] = face_number[find_face(static_cast<UInt32>(cycle))];
    }

    /// The cycles of every face.
    assignWithInterrupt(face_cycles_begin, face_count + 1, 0);
    forEachIndexWithInterrupt(0, cycle_count, [&](size_t cycle) { ++face_cycles_begin[face_of_cycle[cycle] + 1]; });
    forEachIndexWithInterrupt(0, face_count, [&](size_t face) { face_cycles_begin[face + 1] += face_cycles_begin[face]; });
    resizeWithInterrupt(face_cycles, cycle_count);
    sort_buffer.assign(face_cycles_begin.begin(), face_cycles_begin.end());
    checkInterruptAfterPass(face_count);
    for (size_t cycle = 0; cycle < cycle_count; ++cycle)
    {
        checkInterruptAtStep(cycle);
        face_cycles[sort_buffer[face_of_cycle[cycle]]] = static_cast<UInt32>(cycle);
        ++sort_buffer[face_of_cycle[cycle]];
    }

    return true;
}

bool TopologyGraph::markResultAreaByWinding(WindingRuleCode rule)
{
    if (!computeFaces())
        return false;

    auto satisfies = [rule](Int32 number)
    {
        switch (rule)
        {
            case WindingRuleCode::NonZero: return number != 0;
            case WindingRuleCode::Positive: return number > 0;
            case WindingRuleCode::Negative: return number < 0;
            case WindingRuleCode::EvenOdd: return (number & 1) != 0;
        }
        return false;
    };

    /// The winding numbers of the current face for every group, and the number of groups whose rule holds.
    assignWithInterrupt(winding, group_count, 0);
    size_t satisfied = 0;
    auto cross = [&](UInt32 edge, Int32 sign)
    {
        for (size_t i = passage_begin[edge]; i < passage_begin[edge + 1]; ++i)
        {
            const Passage & passage = sorted_passages[i];
            const Int32 before = winding[passage.group];
            const Int32 after = before + sign * passage.count;
            satisfied += satisfies(after);
            satisfied -= satisfies(before);
            winding[passage.group] = after;
        }
    };

    /// A walk over the faces through the edges, depth first, from the unbounded face where all numbers are zero.
    /// A curve that goes counterclockwise around a face adds one to its number: the face on the left of a half-edge
    /// has the number of the face on the right plus the passages of the curves along the half-edge.
    assignWithInterrupt(face_selected, face_count, 0);
    assignWithInterrupt(face_visited, face_count, 0);
    walk.clear();
    walk.push_back(WalkFrame{0, face_cycles_begin[0], none, none});
    face_visited[0] = 1;

    while (!walk.empty())
    {
        WalkFrame & frame = walk.back();
        checkInterrupt();

        /// The next half-edge of the boundary of the face.
        if (frame.half_edge == none)
        {
            if (frame.cycle_position == face_cycles_begin[frame.face + 1])
            {
                const UInt32 entered = frame.entered;
                walk.pop_back();
                if (entered != none)
                    cross(entered >> 1, isForward(entered) ? -1 : 1);
                continue;
            }
            frame.half_edge = cycle_start[face_cycles[frame.cycle_position]];
        }

        const UInt32 half_edge = frame.half_edge;
        const UInt32 next = cycleNext(half_edge);
        if (next == cycle_start[face_cycles[frame.cycle_position]])
        {
            frame.half_edge = none;
            ++frame.cycle_position;
        }
        else
            frame.half_edge = next;

        const UInt32 neighbour = face_of_cycle[cycle_of[sym(half_edge)]];
        if (face_visited[neighbour])
            continue;

        cross(half_edge >> 1, isForward(half_edge) ? 1 : -1);
        face_visited[neighbour] = 1;
        face_selected[neighbour] = satisfied != 0;
        /// `frame` is not valid after this.
        walk.push_back(WalkFrame{neighbour, face_cycles_begin[neighbour], none, half_edge});
    }

    for (size_t i = 0; i < halfEdgeCount(); ++i)
    {
        checkInterruptAtStep(i);
        const bool right = face_selected[face_of_cycle[cycle_of[i]]];
        const bool left = face_selected[face_of_cycle[cycle_of[i ^ 1]]];
        if (right && !left)
            flags[i] |= flag_result_area;
    }
    return true;
}

}
