/// A port of the topology correction of wagyu 0.5.0 (https://github.com/mapbox/wagyu, topology_correction.hpp, and
/// the parts of ring.hpp and ring_util.hpp that only it uses): it removes collinear edges and self-intersections of the
/// rings produced by the sweep (ClipRings.cpp), splits rings that touch themselves or chains of rings, and rebuilds the
/// tree of exterior rings and holes.

#include <Common/Geometry/ClipRingsTypes.h>

#include <base/extended_types.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

#include <algorithm>
#include <cmath>
#include <iterator>
#include <memory>
#include <utility>

namespace DB::Geo::ClipRingsDetail
{

namespace
{

constexpr const char * sibling_orientation_message = "Trying to assign to be a sibling that is not the same orientation as the sibling";

using PointVectorIterator = PointVector::iterator;


/// The tree of rings (ring.hpp).

/// `new_ring` is a new ring without relations.
void assignAsChild(ClipRing * new_ring, ClipRing * parent, RingManager & manager)
{
    if ((parent == nullptr && new_ring->isHole()) || (parent != nullptr && new_ring->isHole() == parent->isHole()))
        throwClipError("Trying to assign a child that is the same orientation as the parent");
    auto & children = parent == nullptr ? manager.children : parent->children;
    setToChildren(new_ring, children, manager);
    new_ring->parent = parent;
}

/// `ring` already has a parent.
void reassignAsChild(ClipRing * ring, ClipRing * parent, RingManager & manager)
{
    if ((parent == nullptr && ring->isHole()) || (parent != nullptr && ring->isHole() == parent->isHole()))
        throwClipError("Trying to re-assign a child that is the same orientation as the parent");

    auto & old_children = ring->parent == nullptr ? manager.children : ring->parent->children;
    removeFromChildren(ring, old_children, manager);

    auto & children = parent == nullptr ? manager.children : parent->children;
    setToChildren(ring, children, manager);
    ring->parent = parent;
}

/// `new_ring` is a new ring without relations.
void assignAsSibling(ClipRing * new_ring, ClipRing * sibling, RingManager & manager)
{
    if (new_ring->isHole() != sibling->isHole())
        throwClipError(sibling_orientation_message);
    auto & children = sibling->parent == nullptr ? manager.children : sibling->parent->children;
    setToChildren(new_ring, children, manager);
    new_ring->parent = sibling->parent;
}

/// Removes the ring and its points; the children are detached from it, but keep it as their parent.
void removeRingAndPoints(ClipRing * r, RingManager & manager)
{
    for (auto & c : r->children)
        c = nullptr;
    auto & old_children = r->parent == nullptr ? manager.children : r->parent->children;
    removeFromChildren(r, old_children, manager);
    RingPoint * pt = r->points;
    if (pt != nullptr)
    {
        pt->prev->next = nullptr;
        while (pt != nullptr)
        {
            RingPoint * tmp = pt;
            pt = pt->next;
            tmp->next = nullptr;
            tmp->prev = nullptr;
            tmp->ring = nullptr;
        }
    }
    r->points = nullptr;
    r->resetStats();
}

/// Like `removeRingAndPoints`, but the points keep their links.
void removeRing(ClipRing * r, RingManager & manager)
{
    for (auto & c : r->children)
        c = nullptr;
    auto & old_children = r->parent == nullptr ? manager.children : r->parent->children;
    removeFromChildren(r, old_children, manager);
    r->points = nullptr;
    r->resetStats();
}


/// Containment (ring_util.hpp).

enum class PointInPolygonResult : UInt8
{
    OnPolygon,
    InsidePolygon,
    OutsidePolygon,
};

PointInPolygonResult toggled(PointInPolygonResult result)
{
    return result == PointInPolygonResult::OutsidePolygon ? PointInPolygonResult::InsidePolygon : PointInPolygonResult::OutsidePolygon;
}

/// One edge `a` -> `b` of `pointInPolygon` for the point `pt`: true if the point is on the edge, otherwise toggles `result`
/// if the edge crosses the ray from the point. Only edges whose range of `y` contains `pt.y` can do either.
bool pointOnEdgeOrToggle(Int64 ax, Int64 ay, Int64 bx, Int64 by, const RingPoint & pt, PointInPolygonResult & result)
{
    if (by == pt.y)
    {
        if ((bx == pt.x) || (ay == pt.y && ((bx > pt.x) == (ax < pt.x))))
            return true;
    }
    if ((ay < pt.y) != (by < pt.y))
    {
        if (ax >= pt.x)
        {
            if (bx > pt.x)
            {
                result = toggled(result);
            }
            else
            {
                Float64 d = static_cast<Float64>(ax - pt.x) * static_cast<Float64>(by - pt.y)
                    - static_cast<Float64>(bx - pt.x) * static_cast<Float64>(ay - pt.y);
                if (valueIsZero(d))
                    return true;
                if ((d > 0) == (by > ay))
                    result = toggled(result);
            }
        }
        else
        {
            if (bx > pt.x)
            {
                Float64 d = static_cast<Float64>(ax - pt.x) * static_cast<Float64>(by - pt.y)
                    - static_cast<Float64>(bx - pt.x) * static_cast<Float64>(ay - pt.y);
                if (valueIsZero(d))
                    return true;
                if ((d > 0) == (by > ay))
                    result = toggled(result);
            }
        }
    }
    return false;
}

PointInPolygonResult pointInPolygon(const RingPoint & pt, RingPoint * op)
{
    PointInPolygonResult result = PointInPolygonResult::OutsidePolygon;
    RingPoint * start_op = op;
    do
    {
        if (pointOnEdgeOrToggle(op->x, op->y, op->next->x, op->next->y, pt, result))
            return PointInPolygonResult::OnPolygon;
        op = op->next;
    } while (start_op != op);
    return result;
}

/// The edges of a ring that does not change, for many `pointInPolygon` tests against it. The result of `pointInPolygon`
/// depends only on the set of edges whose range of `y` contains the `y` of the point, so the edges are kept in blocks
/// (and blocks of blocks) with the ranges of `y` of their points, and the blocks that do not contain the `y` are skipped.
class RingEdgeIndex
{
public:
    explicit RingEdgeIndex(RingPoint * start)
    {
        RingPoint * op = start;
        do
        {
            points.push_back({op->x, op->y});
            op = op->next;
        } while (op != start);
        points.push_back(points.front());

        const size_t edge_count = points.size() - 1;
        for (size_t begin = 0; begin < edge_count; begin += block_size)
        {
            const size_t end = std::min(begin + block_size, edge_count);
            YRange range{points[begin].y, points[begin].y};
            for (size_t i = begin + 1; i <= end; ++i)
                range.add(points[i].y);
            blocks.push_back(range);
        }
        for (size_t begin = 0; begin < blocks.size(); begin += block_size)
        {
            YRange range = blocks[begin];
            for (size_t i = begin + 1; i < std::min(begin + block_size, blocks.size()); ++i)
                range.add(blocks[i]);
            super_blocks.push_back(range);
        }
    }

    [[nodiscard]] PointInPolygonResult pointInPolygon(const RingPoint & pt) const
    {
        PointInPolygonResult result = PointInPolygonResult::OutsidePolygon;
        const size_t edge_count = points.size() - 1;
        for (size_t super_block = 0; super_block < super_blocks.size(); ++super_block)
        {
            if (!super_blocks[super_block].contains(pt.y))
                continue;
            const size_t blocks_end = std::min((super_block + 1) * block_size, blocks.size());
            for (size_t block = super_block * block_size; block < blocks_end; ++block)
            {
                if (!blocks[block].contains(pt.y))
                    continue;
                const size_t end = std::min((block + 1) * block_size, edge_count);
                for (size_t i = block * block_size; i < end; ++i)
                {
                    if (pointOnEdgeOrToggle(points[i].x, points[i].y, points[i + 1].x, points[i + 1].y, pt, result))
                        return PointInPolygonResult::OnPolygon;
                }
            }
        }
        return result;
    }

private:
    static constexpr size_t block_size = 32;

    struct YRange
    {
        Int64 min;
        Int64 max;

        void add(Int64 y)
        {
            min = std::min(min, y);
            max = std::max(max, y);
        }
        void add(const YRange & other)
        {
            min = std::min(min, other.min);
            max = std::max(max, other.max);
        }
        [[nodiscard]] bool contains(Int64 y) const { return min <= y && y <= max; }
    };

    /// The points in the order of `next`, and the first one again: the edge `i` is from `points[i]` to `points[i + 1]`.
    Vector<IntPoint> points;
    Vector<YRange> blocks;
    Vector<YRange> super_blocks;
};

/// The `RingEdgeIndex` of a ring that does not change while this object is used. It is built at the second test against
/// the ring: a single test is cheaper without it.
class LazyRingEdgeIndex
{
public:
    explicit LazyRingEdgeIndex(ClipRing * ring_) : ring(ring_) {}

    /// The statistics of the ring must be known.
    const RingEdgeIndex * get()
    {
        if (!index && ++tests >= 2 && ring->cached_size >= min_points_to_index)
            index = std::make_unique<RingEdgeIndex>(ring->points->next);
        return index.get();
    }

private:
    /// Rings with fewer points are tested without an index.
    static constexpr size_t min_points_to_index = 64;

    ClipRing * ring;
    size_t tests = 0;
    std::unique_ptr<RingEdgeIndex> index;
};

PointInPolygonResult pointInPolygon(const DoublePoint & pt, RingPoint * op)
{
    PointInPolygonResult result = PointInPolygonResult::OutsidePolygon;
    RingPoint * start_op = op;
    do
    {
        Float64 op_x = static_cast<Float64>(op->x);
        Float64 op_y = static_cast<Float64>(op->y);
        Float64 op_next_x = static_cast<Float64>(op->next->x);
        Float64 op_next_y = static_cast<Float64>(op->next->y);
        if (valuesAreEqual(op_next_y, pt.y))
        {
            if (valuesAreEqual(op_next_x, pt.x) || (valuesAreEqual(op_y, pt.y) && ((op_next_x > pt.x) == (op_x < pt.x))))
                return PointInPolygonResult::OnPolygon;
        }
        if ((op_y < pt.y) != (op_next_y < pt.y))
        {
            if (greaterThanOrEqual(op_x, pt.x))
            {
                if (op_next_x > pt.x)
                {
                    result = toggled(result);
                }
                else
                {
                    Float64 d = (op_x - pt.x) * (op_next_y - pt.y) - (op_next_x - pt.x) * (op_y - pt.y);
                    if (valueIsZero(d))
                        return PointInPolygonResult::OnPolygon;
                    if ((d > 0.0) == (op_next_y > op_y))
                        result = toggled(result);
                }
            }
            else
            {
                if (op_next_x > pt.x)
                {
                    Float64 d = (op_x - pt.x) * (op_next_y - pt.y) - (op_next_x - pt.x) * (op_y - pt.y);
                    if (valueIsZero(d))
                        return PointInPolygonResult::OnPolygon;
                    if ((d > 0.0) == (op_next_y > op_y))
                        result = toggled(result);
                }
            }
        }
        op = op->next;
    } while (start_op != op);
    return result;
}

bool isConvex(RingPoint * edge)
{
    RingPoint * prev = edge->prev;
    RingPoint * next = edge->next;
    Int64 v1x = edge->x - prev->x;
    Int64 v1y = edge->y - prev->y;
    Int64 v2x = next->x - edge->x;
    Int64 v2y = next->y - edge->y;
    /// `Int128`: in `Int64`, as in wagyu, it can overflow.
    Int128 cross = Int128(v1x) * Int128(v2y) - Int128(v2x) * Int128(v1y);
    if (cross < 0 && edge->ring->area() > 0)
        return true;
    if (cross > 0 && edge->ring->area() < 0)
        return true;
    return false;
}

DoublePoint centroidOfPoints(RingPoint * edge)
{
    RingPoint * prev = edge->prev;
    RingPoint * next = edge->next;
    return {static_cast<Float64>(prev->x + edge->x + next->x) / 3.0, static_cast<Float64>(prev->y + edge->y + next->y) / 3.0};
}

/// The centroid of a convex vertex with its neighbours that is inside the first ring, tested against the other ring.
PointInPolygonResult insideOrOutsideSpecial(RingPoint * first_pt, RingPoint * other_poly)
{
    RingPoint * itr = first_pt;
    do
    {
        if (isConvex(itr))
        {
            auto pt = centroidOfPoints(itr);
            if (PointInPolygonResult::InsidePolygon == pointInPolygon(pt, first_pt))
                return pointInPolygon(pt, other_poly);
        }
        itr = itr->next;
    } while (itr != first_pt);

    throwClipError("Could not find a point within the polygon to test");
}

bool box2ContainsBox1(const IntBox & box1, const IntBox & box2)
{
    return box2.max.x >= box1.max.x && box2.max.y >= box1.max.y && box2.min.x <= box1.min.x && box2.min.y <= box1.min.y;
}

/// `lazy_index2`, if not null, is the `LazyRingEdgeIndex` of `ring2`.
bool poly2ContainsPoly1(RingManager & manager, ClipRing * ring1, ClipRing * ring2, LazyRingEdgeIndex * lazy_index2 = nullptr)
{
    if (!box2ContainsBox1(ring1->bbox, ring2->bbox))
        return false;
    if (std::fabs(ring2->area()) < std::fabs(ring1->area()))
        return false;
    const RingEdgeIndex * index2 = lazy_index2 ? lazy_index2->get() : nullptr;
    /// About the cost of a test of a point; `cached_size`, so that no statistics are computed here.
    const size_t test_cost = index2 ? ring2->cached_size / 32 + 1 : ring2->cached_size + 1;
    RingPoint * outpt1 = ring1->points->next;
    RingPoint * outpt2 = ring2->points->next;
    RingPoint * op = outpt1;
    do
    {
        chargeWork(manager, test_cost);
        PointInPolygonResult res = index2 ? index2->pointInPolygon(*op) : pointInPolygon(*op, outpt2);
        if (res != PointInPolygonResult::OnPolygon)
            return res == PointInPolygonResult::InsidePolygon;
        op = op->next;
    } while (op != outpt1);
    /// At most two tests per point of `ring1`.
    chargeWork(manager, 2 * (ring1->cached_size + 1) * (ring2->cached_size + 1));
    PointInPolygonResult res = insideOrOutsideSpecial(outpt1, outpt2);
    return res == PointInPolygonResult::InsidePolygon;
}


/// The topology correction (topology_correction.hpp).

struct PointPtrPair
{
    RingPoint * op1;
    RingPoint * op2;
};

/// The same libc++ container as in wagyu: the order of equal keys, which is the only order used, is the same.
using ConnectionMap = UnorderedMultiMapWithMemoryTracking<ClipRing *, PointPtrPair>;
using IntersectionList = ListWithMemoryTracking<std::pair<ClipRing *, PointPtrPair>>;
using VisitedSet = UnorderedSetWithMemoryTracking<ClipRing *>;

/// A depth-first search for a chain of connections from `ring_search` back to `ring_origin`; on success the chain is
/// prepended to `i_list`. Recursive in wagyu.
bool findIntersectLoop(
    ConnectionMap & dupe_ring,
    IntersectionList & i_list,
    ClipRing * ring_parent,
    ClipRing * ring_origin,
    ClipRing * ring_search,
    VisitedSet & visited,
    RingPoint * orig_pt,
    RingPoint * prev_pt)
{
    struct Frame
    {
        ClipRing * ring_search;
        RingPoint * prev_pt;
        ConnectionMap::iterator it;
    };
    Vector<Frame> frames;

    /// The check for a direct connection; if there is none, starts the search through the chains of other connections.
    auto enter = [&](ClipRing * search, RingPoint * prev) -> bool
    {
        auto range = dupe_ring.equal_range(search);
        for (auto it = range.first; it != range.second;)
        {
            ClipRing * it_ring1 = it->second.op1->ring;
            ClipRing * it_ring2 = it->second.op2->ring;
            if (!it_ring1 || !it_ring2 || it_ring1 != search || (!it_ring1->isHole() && !it_ring2->isHole()))
            {
                it = dupe_ring.erase(it);
                continue;
            }
            if (it_ring2 == ring_origin && (ring_parent == it_ring2 || ring_parent == it_ring2->parent) && *prev != *it->second.op2
                && *orig_pt != *it->second.op2)
            {
                i_list.emplace_front(search, it->second);
                return true;
            }
            ++it;
        }
        auto first = dupe_ring.equal_range(search).first;
        visited.insert(search);
        frames.push_back({search, prev, first});
        return false;
    };

    if (enter(ring_search, prev_pt))
        return true;

    while (!frames.empty())
    {
        Frame & frame = frames.back();
        ClipRing * next_search = nullptr;
        /// Nested searches erase connections of other rings, so the end of the range of equal keys is found anew.
        for (; frame.it != dupe_ring.end() && frame.it->first == frame.ring_search; ++frame.it)
        {
            ClipRing * it_ring = frame.it->second.op2->ring;
            if (visited.contains(it_ring) || it_ring == nullptr || (ring_parent != it_ring && ring_parent != it_ring->parent)
                || valueIsZero(it_ring->area()) || *frame.prev_pt == *frame.it->second.op2)
                continue;
            next_search = it_ring;
            break;
        }
        if (next_search == nullptr)
        {
            frames.pop_back();
            if (!frames.empty())
                ++frames.back().it;
            continue;
        }
        if (enter(next_search, frame.it->second.op2))
        {
            for (auto f = frames.rbegin(); f != frames.rend(); ++f)
                i_list.emplace_front(f->ring_search, f->it->second);
            return true;
        }
    }
    return false;
}

bool pointPtrCmp(RingPoint * op1, RingPoint * op2)
{
    if (op1->y != op2->y)
        return op1->y > op2->y;
    if (op1->x != op2->x)
        return op1->x < op2->x;
    size_t depth_1 = ringDepth(op1->ring);
    size_t depth_2 = ringDepth(op2->ring);
    return depth_1 > depth_2;
}

void correctOrientations(RingManager & manager)
{
    for (auto & r : manager.rings)
    {
        if (!r.points)
            continue;
        r.recalculateStats();
        if (r.size() < 3)
        {
            removeRingAndPoints(&r, manager);
            continue;
        }
        if (ringIsHole(&r) != r.isHole())
        {
            reverseRing(r.points);
            r.recalculateStats();
        }
    }
}

PointVector sortRingPoints(ClipRing * r)
{
    PointVector sorted_points;
    RingPoint * point_itr = r->points;
    RingPoint * last_point = point_itr->prev;
    while (point_itr != last_point)
    {
        sorted_points.push_back(point_itr);
        point_itr = point_itr->next;
    }
    sorted_points.push_back(last_point);
    std::stable_sort(sorted_points.begin(), sorted_points.end(), [](RingPoint * pt1, RingPoint * pt2)
    {
        if (pt1->y != pt2->y)
            return pt1->y > pt2->y;
        return pt1->x < pt2->x;
    });
    return sorted_points;
}

/// Splits the ring at two of its points at the same place; returns the new ring, or nullptr if the points are of different rings.
ClipRing * correctSelfIntersection(RingPoint * pt1, RingPoint * pt2, RingManager & manager)
{
    if (pt1->ring != pt2->ring)
        return nullptr;

    ClipRing * ring = pt1->ring;

    RingPoint * pt3 = pt1->prev;
    RingPoint * pt4 = pt2->prev;
    pt1->prev = pt4;
    pt4->next = pt1;
    pt2->prev = pt3;
    pt3->next = pt2;

    ClipRing * new_ring = createNewRing(manager);
    size_t size_1 = 0;
    size_t size_2 = 0;
    IntBox box1;
    IntBox box2;
    Float64 area_1 = areaFromPoint(pt1, size_1, box1);
    Float64 area_2 = areaFromPoint(pt2, size_2, box2);

    if (std::fabs(area_1) > std::fabs(area_2))
    {
        ring->points = pt1;
        ring->setStats(area_1, size_1, box1);
        new_ring->points = pt2;
        new_ring->setStats(area_2, size_2, box2);
    }
    else
    {
        ring->points = pt2;
        ring->setStats(area_2, size_2, box2);
        new_ring->points = pt1;
        new_ring->setStats(area_1, size_1, box1);
    }
    updatePointsRing(new_ring);
    return new_ring;
}

void correctRepeatedPoints(RingManager & manager, RingVector & new_rings, PointVectorIterator begin, PointVectorIterator end)
{
    for (auto itr1 = begin; itr1 != end; ++itr1)
    {
        if ((*itr1)->ring == nullptr)
            continue;
        for (auto itr2 = std::next(itr1); itr2 != end; ++itr2)
        {
            chargeWork(manager, 1);
            if ((*itr2)->ring == nullptr)
                continue;
            ClipRing * new_ring = correctSelfIntersection(*itr1, *itr2, manager);
            if (new_ring != nullptr)
                new_rings.push_back(new_ring);
        }
    }
}

/// Calls `process(first, last)` for every run of at least two points at the same place in the sorted `points`.
template <typename Process>
void forEachRunOfRepeatedPoints(PointVector & points, Process && process)
{
    size_t count = 0;
    auto prev_itr = points.begin();
    auto itr = std::next(prev_itr);
    while (itr != points.end())
    {
        if (**prev_itr == **itr)
        {
            ++count;
            ++prev_itr;
            ++itr;
            if (itr != points.end())
                continue;
            ++prev_itr;
        }
        else
        {
            ++prev_itr;
            ++itr;
        }
        if (count == 0)
            continue;
        auto first = prev_itr;
        std::advance(first, -(static_cast<ptrdiff_t>(count) + 1));
        process(first, prev_itr);
        count = 0;
    }
}

void findAndCorrectRepeatedPoints(ClipRing * r, RingManager & manager, RingVector & new_rings)
{
    auto sorted_points = sortRingPoints(r);
    forEachRunOfRepeatedPoints(sorted_points, [&](PointVectorIterator first, PointVectorIterator last)
    {
        correctRepeatedPoints(manager, new_rings, first, last);
    });
}

void reassignChildrenIfNecessary(ClipRing * new_ring, ClipRing * sibling_ring, RingManager & manager, RingVector & new_rings)
{
    auto & children = sibling_ring == nullptr ? manager.children : sibling_ring->children;
    LazyRingEdgeIndex new_ring_index(new_ring);
    for (auto * c : children)
    {
        if (c == nullptr)
            continue;
        if (std::find(new_rings.begin(), new_rings.end(), c) != new_rings.end())
            continue;
        if (poly2ContainsPoly1(manager, c, new_ring, &new_ring_index))
            reassignAsChild(c, new_ring, manager);
    }
}

/// `r` and `possible_parent` have areas of opposite signs. The grandchildren are searched first, in post-order.
/// Recursive in wagyu.
bool findParentInTree(ClipRing * r, ClipRing * possible_parent, RingManager & manager)
{
    struct Frame
    {
        ClipRing * possible_parent;
        size_t child_index;
        size_t grandchild_index;
    };
    Vector<Frame> frames;
    frames.push_back({possible_parent, 0, 0});
    while (!frames.empty())
    {
        Frame & frame = frames.back();
        const RingVector & children = frame.possible_parent->children;
        ClipRing * next = nullptr;
        while (frame.child_index < children.size())
        {
            ClipRing * c = children[frame.child_index];
            if (c == nullptr || frame.grandchild_index >= c->children.size())
            {
                ++frame.child_index;
                frame.grandchild_index = 0;
                continue;
            }
            ClipRing * gc = c->children[frame.grandchild_index++];
            if (gc != nullptr)
            {
                next = gc;
                break;
            }
        }
        if (next != nullptr)
        {
            frames.push_back({next, 0, 0});
            continue;
        }
        ClipRing * parent = frame.possible_parent;
        frames.pop_back();
        if (poly2ContainsPoly1(manager, r, parent))
        {
            reassignAsChild(r, parent, manager);
            return true;
        }
    }
    return false;
}

void assignNewRingParents(RingManager & manager, ClipRing * original_ring, RingVector & new_rings)
{
    /// Remove the rings with zero area or without points.
    new_rings.erase(
        std::remove_if(
            new_rings.begin(),
            new_rings.end(),
            [](ClipRing * r)
            {
                if (r->points == nullptr)
                    return true;
                return valueIsZero(r->area());
            }),
        new_rings.end());

    if (new_rings.empty())
        return;

    /// The parent of the original ring stays: it was kept the largest ring when splitting on repeated points.
    Float64 original_ring_area = original_ring->area();
    bool original_positive = original_ring_area > 0.0;

    if (new_rings.size() == 1)
    {
        Float64 new_ring_area = new_rings.front()->area();
        bool new_positive = new_ring_area > 0.0;
        if (original_positive == new_positive)
        {
            /// Siblings.
            assignAsChild(new_rings.front(), original_ring->parent, manager);
            reassignChildrenIfNecessary(new_rings.front(), original_ring, manager, new_rings);
        }
        else
        {
            /// The new ring is a child of the original ring.
            assignAsChild(new_rings.front(), original_ring, manager);
            reassignChildrenIfNecessary(new_rings.front(), original_ring->parent, manager, new_rings);
        }
        return;
    }

    /// The largest rings (by absolute area) are assigned first.
    std::stable_sort(
        new_rings.begin(), new_rings.end(), [](ClipRing * r1, ClipRing * r2) { return std::fabs(r1->area()) > std::fabs(r2->area()); });

    for (auto r_itr = new_rings.begin(); r_itr != new_rings.end(); ++r_itr)
    {
        Float64 new_ring_area = (*r_itr)->area();
        bool new_positive = new_ring_area > 0.0;
        bool same_orientation = new_positive == original_positive;
        bool found = false;
        /// First the trees of the new rings that became siblings of the original ring.
        for (auto s_itr = new_rings.begin(); s_itr != r_itr; ++s_itr)
        {
            if ((*s_itr)->parent != original_ring->parent)
                continue;
            if (same_orientation)
            {
                for (auto * s_child : (*s_itr)->children)
                {
                    if (s_child == nullptr)
                        continue;
                    if (findParentInTree(*r_itr, s_child, manager))
                    {
                        reassignChildrenIfNecessary(*r_itr, original_ring, manager, new_rings);
                        found = true;
                        break;
                    }
                }
            }
            else
            {
                if (findParentInTree(*r_itr, *s_itr, manager))
                {
                    reassignChildrenIfNecessary(*r_itr, original_ring->parent, manager, new_rings);
                    found = true;
                }
            }
            if (found)
                break;
        }

        if (found)
            continue;

        /// Then the tree of the original ring.
        if (same_orientation)
        {
            for (auto * o_child : original_ring->children)
            {
                if (o_child == nullptr)
                    continue;
                if (findParentInTree(*r_itr, o_child, manager))
                {
                    reassignChildrenIfNecessary(*r_itr, original_ring, manager, new_rings);
                    found = true;
                    break;
                }
            }
            if (!found)
            {
                /// No parent and the same orientation: a sibling of the original ring.
                assignAsChild(*r_itr, original_ring->parent, manager);
                reassignChildrenIfNecessary(*r_itr, original_ring, manager, new_rings);
            }
        }
        else
        {
            if (findParentInTree(*r_itr, original_ring, manager))
                reassignChildrenIfNecessary(*r_itr, original_ring->parent, manager, new_rings);
            else
                throwClipError("Unable to find a proper parent ring");
        }
    }
}

bool correctRingSelfIntersections(RingManager & manager, ClipRing * r, bool correct_tree)
{
    if (r->corrected || !r->points)
        return false;
    chargeWork(manager, r->cached_size + 1);

    RingVector new_rings;

    findAndCorrectRepeatedPoints(r, manager, new_rings);

    if (correct_tree)
        assignNewRingParents(manager, r, new_rings);

    r->corrected = true;
    return true;
}

void processSingleIntersection(ConnectionMap & connection_map, RingPoint * op_j, RingPoint * op_k, RingManager & manager)
{
    ClipRing * ring_j = op_j->ring;
    ClipRing * ring_k = op_k->ring;
    if (ring_j == ring_k)
        return;

    /// Neither is a hole: nothing to do.
    if (!ring_j->isHole() && !ring_k->isHole())
        return;

    ClipRing * ring_origin = nullptr;
    ClipRing * ring_search = nullptr;
    ClipRing * ring_parent = nullptr;
    RingPoint * op_origin_1 = nullptr;
    RingPoint * op_origin_2 = nullptr;
    if (!ring_j->isHole())
    {
        ring_origin = ring_j;
        ring_parent = ring_origin;
        ring_search = ring_k;
        op_origin_1 = op_j;
        op_origin_2 = op_k;
    }
    else if (!ring_k->isHole())
    {
        ring_origin = ring_k;
        ring_parent = ring_origin;
        ring_search = ring_j;
        op_origin_1 = op_k;
        op_origin_2 = op_j;
    }
    else
    {
        /// Both are holes, the order does not matter.
        ring_origin = ring_j;
        ring_parent = ring_origin->parent;
        ring_search = ring_k;
        op_origin_1 = op_j;
        op_origin_2 = op_k;
    }
    /// Holes with different parents.
    if (ring_parent != ring_search->parent)
        return;

    bool found = false;
    IntersectionList i_list;
    {
        auto range = connection_map.equal_range(ring_search);
        /// A direct connection.
        for (auto it = range.first; it != range.second;)
        {
            if (!it->second.op1->ring)
            {
                it = connection_map.erase(it);
                continue;
            }
            if (!it->second.op2->ring)
            {
                it = connection_map.erase(it);
                continue;
            }
            ClipRing * it_ring2 = it->second.op2->ring;
            if (it_ring2 == ring_origin)
            {
                found = true;
                if (*op_origin_1 != *it->second.op2)
                {
                    i_list.emplace_back(ring_search, it->second);
                    break;
                }
            }
            ++it;
        }
    }
    if (i_list.empty())
    {
        auto range = connection_map.equal_range(ring_search);
        VisitedSet visited;
        visited.insert(ring_search);
        /// A connection through a chain of other connections.
        for (auto it = range.first; it != connection_map.end() && it->first == ring_search; ++it)
        {
            ClipRing * it_ring = it->second.op2->ring;
            if (it_ring != ring_search && *op_origin_2 != *it->second.op2 && it_ring != nullptr
                && (ring_parent == it_ring || ring_parent == it_ring->parent) && !valueIsZero(it_ring->area())
                && findIntersectLoop(connection_map, i_list, ring_parent, ring_origin, it_ring, visited, op_origin_2, it->second.op2))
            {
                found = true;
                i_list.emplace_front(ring_search, it->second);
                break;
            }
        }
        chargeWork(manager, visited.size());
    }
    if (!found)
    {
        connection_map.emplace(ring_origin, PointPtrPair{op_origin_1, op_origin_2});
        connection_map.emplace(ring_search, PointPtrPair{op_origin_2, op_origin_1});
        return;
    }

    if (i_list.empty())
    {
        /// Both are holes: a pair can be missing.
        bool missing = true;
        auto rng = connection_map.equal_range(ring_origin);
        for (auto it = rng.first; it != rng.second; ++it)
        {
            ClipRing * it_ring2 = it->second.op2->ring;
            if (it_ring2 == ring_search)
                missing = false;
        }
        if (missing)
            connection_map.emplace(ring_origin, PointPtrPair{op_origin_1, op_origin_2});
        return;
    }
    if (ring_origin->isHole())
    {
        for (auto & i_ring : i_list)
        {
            ClipRing * ring_itr = i_ring.first;
            if (!ring_itr->isHole())
            {
                /// Make the hole the origin.
                RingPoint * op1 = op_origin_1;
                op_origin_1 = i_ring.second.op1;
                i_ring.second.op1 = op1;
                RingPoint * op2 = op_origin_2;
                op_origin_2 = i_ring.second.op2;
                i_ring.second.op2 = op2;
                i_ring.first = ring_origin;
                ring_origin = ring_itr;
                ring_parent = ring_origin;
                break;
            }
        }
    }
    bool origin_is_hole = ring_origin->isHole();

    /// Switch.
    RingPoint * op_origin_1_next = op_origin_1->next;
    RingPoint * op_origin_2_next = op_origin_2->next;
    op_origin_1->next = op_origin_2_next;
    op_origin_2->next = op_origin_1_next;
    op_origin_1_next->prev = op_origin_2;
    op_origin_2_next->prev = op_origin_1;

    for (auto & i_ring : i_list)
    {
        RingPoint * op_search_1 = i_ring.second.op1;
        RingPoint * op_search_2 = i_ring.second.op2;
        RingPoint * op_search_1_next = op_search_1->next;
        RingPoint * op_search_2_next = op_search_2->next;
        op_search_1->next = op_search_2_next;
        op_search_2->next = op_search_1_next;
        op_search_1_next->prev = op_search_2;
        op_search_2_next->prev = op_search_1;
    }

    ClipRing * ring_new = createNewRing(manager);
    ring_origin->corrected = false;
    size_t size_1 = 0;
    size_t size_2 = 0;
    IntBox box1;
    IntBox box2;
    Float64 area_1 = areaFromPoint(op_origin_1, size_1, box1);
    Float64 area_2 = areaFromPoint(op_origin_2, size_2, box2);
    if (origin_is_hole && (area_1 < 0.0))
    {
        ring_origin->points = op_origin_1;
        ring_origin->setStats(area_1, size_1, box1);
        ring_new->points = op_origin_2;
        ring_new->setStats(area_2, size_2, box2);
    }
    else
    {
        ring_origin->points = op_origin_2;
        ring_origin->setStats(area_2, size_2, box2);
        ring_new->points = op_origin_1;
        ring_new->setStats(area_1, size_1, box1);
    }

    updatePointsRing(ring_origin);
    updatePointsRing(ring_new);

    ring_origin->bottom_point = nullptr;

    for (auto & i_ring : i_list)
    {
        ClipRing * ring_itr = i_ring.first;
        ring_itr->bottom_point = nullptr;
        if (origin_is_hole)
            ring1ReplacesRing2(ring_origin, ring_itr, manager);
        else
            ring1ReplacesRing2(ring_origin->parent, ring_itr, manager);
    }
    if (origin_is_hole)
    {
        assignAsChild(ring_new, ring_origin, manager);
        /// The parent ring might need to give up children to the new ring.
        LazyRingEdgeIndex ring_new_index(ring_new);
        for (auto * c : ring_parent->children)
        {
            if (c == nullptr)
                continue;
            if (poly2ContainsPoly1(manager, c, ring_new, &ring_new_index))
                reassignAsChild(c, ring_new, manager);
        }
    }
    else
    {
        /// The new ring and the origin ring are siblings, but some children of the origin ring might go to the new ring.
        assignAsSibling(ring_new, ring_origin, manager);
        LazyRingEdgeIndex ring_new_index(ring_new);
        for (auto * c : ring_origin->children)
        {
            if (c == nullptr)
                continue;
            if (poly2ContainsPoly1(manager, c, ring_new, &ring_new_index))
                reassignAsChild(c, ring_new, manager);
        }
    }

    IntersectionList move_list;

    for (auto & i_ring : i_list)
    {
        auto range_itr = connection_map.equal_range(i_ring.first);
        if (range_itr.first != range_itr.second)
        {
            for (auto it = range_itr.first; it != range_itr.second; ++it)
            {
                ClipRing * it_ring = it->second.op1->ring;
                ClipRing * it_ring2 = it->second.op2->ring;
                if (it_ring == nullptr || it_ring2 == nullptr || it_ring == it_ring2)
                    continue;
                if (it_ring->isHole() || it_ring2->isHole())
                    move_list.emplace_back(it_ring, it->second);
            }
            connection_map.erase(i_ring.first);
        }
    }

    auto range_itr = connection_map.equal_range(ring_origin);
    for (auto it = range_itr.first; it != range_itr.second;)
    {
        ClipRing * it_ring = it->second.op1->ring;
        ClipRing * it_ring2 = it->second.op2->ring;
        if (it_ring == nullptr || it_ring2 == nullptr || it_ring == it_ring2)
        {
            it = connection_map.erase(it);
            continue;
        }
        if (it_ring != ring_origin)
        {
            if (it_ring->isHole() || it_ring2->isHole())
                move_list.emplace_back(it_ring, it->second);
            it = connection_map.erase(it);
        }
        else
        {
            if (it_ring->isHole() || it_ring2->isHole())
                ++it;
            else
                it = connection_map.erase(it);
        }
    }

    if (!move_list.empty())
        connection_map.insert(move_list.begin(), move_list.end());
}

void correctChainedRepeats(RingManager & manager, ConnectionMap & connection_map, PointVectorIterator begin, PointVectorIterator end)
{
    for (auto itr1 = begin; itr1 != end; ++itr1)
    {
        if ((*itr1)->ring == nullptr)
            continue;
        for (auto itr2 = std::next(itr1); itr2 != end; ++itr2)
        {
            chargeWork(manager, 1);
            if ((*itr2)->ring == nullptr)
                continue;
            processSingleIntersection(connection_map, *itr1, *itr2, manager);
        }
    }
}

/// The points where different rings touch (the self-intersections are already solved).
void correctChainedRings(RingManager & manager)
{
    if (manager.all_points.size() < 2)
        return;
    /// The rings and their pairs of connection points with other rings.
    ConnectionMap connection_map;
    connection_map.reserve(manager.rings.size());

    forEachRunOfRepeatedPoints(manager.all_points, [&](PointVectorIterator first, PointVectorIterator last)
    {
        correctChainedRepeats(manager, connection_map, first, last);
    });
}

RingVector sortRingsLargestToSmallest(RingManager & manager)
{
    RingVector sorted_rings;
    sorted_rings.reserve(manager.rings.size());
    for (auto & r : manager.rings)
        sorted_rings.push_back(&r);
    std::stable_sort(sorted_rings.begin(), sorted_rings.end(), [](ClipRing * r1, ClipRing * r2)
    {
        if (!r1->points || !r2->points)
            return r1->points != nullptr;
        return std::fabs(r1->area()) > std::fabs(r2->area());
    });
    return sorted_rings;
}

RingVector sortRingsSmallestToLargest(RingManager & manager)
{
    RingVector sorted_rings;
    sorted_rings.reserve(manager.rings.size());
    for (auto & r : manager.rings)
        sorted_rings.push_back(&r);
    std::stable_sort(sorted_rings.begin(), sorted_rings.end(), [](ClipRing * r1, ClipRing * r2)
    {
        if (!r1->points || !r2->points)
            return r1->points != nullptr;
        return std::fabs(r1->area()) < std::fabs(r2->area());
    });
    return sorted_rings;
}

/// Collinear edges in opposite directions: `start_1` is at the position of `end_2` and vice versa;
/// from start to end is forward (`next`).
struct CollinearPath
{
    RingPoint * start_1;
    RingPoint * end_1;
    RingPoint * start_2;
    RingPoint * end_2;
};

struct CollinearResult
{
    RingPoint * pt1;
    RingPoint * pt2;
};

CollinearResult fixCollinearPath(CollinearPath & path)
{
    /// The left end is `start_1` and `end_2`, the right end is `start_2` and `end_1`.
    /// A spike is detected by equal pointers, not positions.
    bool spike_left = (path.start_1 == path.end_2);
    bool spike_right = (path.start_2 == path.end_1);

    if (spike_left && spike_right)
    {
        /// Both ends are spikes: remove all the points (they are in a loop).
        RingPoint * itr = path.start_1;
        while (itr != nullptr)
        {
            itr->prev->next = nullptr;
            itr->prev = nullptr;
            itr->ring = nullptr;
            itr = itr->next;
        }
        return {nullptr, nullptr};
    }
    if (spike_left)
    {
        RingPoint * prev = path.start_2->prev;
        RingPoint * itr = path.start_2;
        while (itr != path.end_1)
        {
            itr->prev->next = nullptr;
            itr->prev = nullptr;
            itr->ring = nullptr;
            itr = itr->next;
        }
        prev->next = path.end_1;
        path.end_1->prev = prev;
        return {path.end_1, nullptr};
    }
    if (spike_right)
    {
        RingPoint * prev = path.start_1->prev;
        RingPoint * itr = path.start_1;
        while (itr != path.end_2)
        {
            itr->prev->next = nullptr;
            itr->prev = nullptr;
            itr->ring = nullptr;
            itr = itr->next;
        }
        prev->next = path.end_2;
        path.end_2->prev = prev;
        return {path.end_2, nullptr};
    }

    RingPoint * prev_1 = path.start_1->prev;
    RingPoint * prev_2 = path.start_2->prev;
    RingPoint * itr = path.start_1;
    do
    {
        itr->prev->next = nullptr;
        itr->prev = nullptr;
        itr->ring = nullptr;
        itr = itr->next;
    } while (itr != path.end_1 && itr != nullptr);
    itr = path.start_2;
    do
    {
        itr->prev->next = nullptr;
        itr->prev = nullptr;
        itr->ring = nullptr;
        itr = itr->next;
    } while (itr != path.end_2 && itr != nullptr);
    if (path.start_1 == path.end_1 && path.start_2 == path.end_2)
        return {nullptr, nullptr};
    if (path.start_1 == path.end_1)
    {
        prev_2->next = path.end_2;
        path.end_2->prev = prev_2;
        return {path.end_2, nullptr};
    }
    if (path.start_2 == path.end_2)
    {
        prev_1->next = path.end_1;
        path.end_1->prev = prev_1;
        return {path.end_1, nullptr};
    }
    prev_1->next = path.end_2;
    path.end_2->prev = prev_1;
    prev_2->next = path.end_1;
    path.end_1->prev = prev_2;
    return {path.end_1, path.end_2};
}

CollinearPath findStartAndEndOfCollinearEdges(RingPoint * pt_a, RingPoint * pt_b)
{
    /// First backward on A and forward on B.
    bool same_ring = pt_a->ring == pt_b->ring;
    RingPoint * back = pt_a;
    RingPoint * forward = pt_b;
    bool first = true;
    do
    {
        while (*back->prev == *back && back != forward)
        {
            back = back->prev;
            if (back == pt_a)
                break;
        }
        if (back == forward)
        {
            back = back->prev;
            forward = forward->next;
            break;
        }
        while (*forward->next == *forward && back != forward)
        {
            forward = forward->next;
            if (forward == pt_b)
                break;
        }
        if (!first && (back == pt_a || forward == pt_b))
            break;
        if (back == forward)
        {
            back = back->prev;
            forward = forward->next;
            break;
        }
        back = back->prev;
        forward = forward->next;
        first = false;
    } while (*back == *forward);
    RingPoint * start_a = back->next;
    /// Of repeated points at the divergence, only the first one.
    while (!same_ring && *start_a == *start_a->next && start_a != pt_a)
        start_a = start_a->next;
    RingPoint * end_b = forward->prev;
    while (!same_ring && *end_b == *end_b->prev && end_b != pt_b)
        end_b = end_b->prev;

    /// Then backward on B and forward on A.
    back = pt_b;
    forward = pt_a;
    first = true;
    do
    {
        while (*back->prev == *back && back != forward)
        {
            back = back->prev;
            if (back == pt_b)
                break;
        }
        if (back == forward)
        {
            back = back->prev;
            forward = forward->next;
            break;
        }
        while (*forward->next == *forward && back != forward)
        {
            forward = forward->next;
            if (forward == pt_a)
                break;
        }
        if (!first && (back == pt_b || forward == pt_a))
            break;
        if (back == forward || (!first && (back == end_b || forward == start_a)))
        {
            back = back->prev;
            forward = forward->next;
            break;
        }
        back = back->prev;
        forward = forward->next;
        first = false;
    } while (*back == *forward);
    RingPoint * start_b = back->next;
    while (!same_ring && *start_b == *start_b->next && start_b != pt_b)
        start_b = start_b->next;
    RingPoint * end_a = forward->prev;
    while (!same_ring && *end_a == *end_a->prev && end_a != pt_a)
        end_a = end_a->prev;
    return {start_a, end_a, start_b, end_b};
}

/// `pt_a` and `pt_b` are at the same place.
bool hasCollinearEdge(RingPoint * pt_a, RingPoint * pt_b)
{
    return *pt_a->next == *pt_b->prev || *pt_b->next == *pt_a->prev;
}

/// Collinear edges of one ring: it splits into two rings.
void processCollinearEdgesSameRing(RingPoint * pt_a, RingPoint * pt_b, RingManager & manager)
{
    ClipRing * original_ring = pt_a->ring;
    auto path = findStartAndEndOfCollinearEdges(pt_a, pt_b);
    auto results = fixCollinearPath(path);
    if (results.pt1 == nullptr)
    {
        /// Both are nullptr: the ring was removed.
        removeRing(original_ring, manager);
    }
    else if (results.pt2 == nullptr)
    {
        /// A spike was removed.
        original_ring->points = results.pt1;
        original_ring->recalculateStats();
    }
    else
    {
        /// The ring is split into two.
        ClipRing * ring_new = createNewRing(manager);
        ring_new->points = results.pt2;
        ring_new->recalculateStats();
        updatePointsRing(ring_new);
        original_ring->points = results.pt1;
        original_ring->recalculateStats();
    }
}

/// Collinear edges of two rings: they merge into one.
void processCollinearEdgesDifferentRings(RingPoint * pt_a, RingPoint * pt_b, RingManager & manager)
{
    ClipRing * ring_a = pt_a->ring;
    ClipRing * ring_b = pt_b->ring;
    bool ring_a_larger = std::fabs(ring_a->area()) > std::fabs(ring_b->area());
    auto path = findStartAndEndOfCollinearEdges(pt_a, pt_b);
    auto results = fixCollinearPath(path);
    if (results.pt1 == nullptr)
    {
        removeRing(ring_a, manager);
        removeRing(ring_b, manager);
        return;
    }
    ClipRing * merged_ring = ring_a_larger ? ring_a : ring_b;
    ClipRing * deleted_ring = ring_a_larger ? ring_b : ring_a;

    merged_ring->points = results.pt1;
    updatePointsRing(merged_ring);
    merged_ring->recalculateStats();
    if (merged_ring->size() < 3)
        removeRingAndPoints(merged_ring, manager);
    removeRing(deleted_ring, manager);
}

bool removeDuplicatePoints(RingPoint * pt_a, RingPoint * pt_b, RingManager & manager)
{
    if (pt_a->ring == pt_b->ring)
    {
        if (pt_a->next == pt_b)
        {
            pt_a->next = pt_b->next;
            pt_a->next->prev = pt_a;
            pt_b->next = nullptr;
            pt_b->prev = nullptr;
            pt_b->ring = nullptr;
            if (pt_a->ring->points == pt_b)
                pt_a->ring->points = pt_a;
            return true;
        }
        if (pt_b->next == pt_a)
        {
            pt_a->prev = pt_b->prev;
            pt_a->prev->next = pt_a;
            pt_b->next = nullptr;
            pt_b->prev = nullptr;
            pt_b->ring = nullptr;
            if (pt_a->ring->points == pt_b)
                pt_a->ring->points = pt_a;
            return true;
        }
    }
    while (*pt_a->next == *pt_a && pt_a->next != pt_a)
    {
        RingPoint * remove = pt_a->next;
        pt_a->next = remove->next;
        pt_a->next->prev = pt_a;
        remove->next = nullptr;
        remove->prev = nullptr;
        remove->ring = nullptr;
        if (pt_a->ring->points == remove)
            pt_a->ring->points = pt_a;
    }
    while (*pt_a->prev == *pt_a && pt_a->prev != pt_a)
    {
        RingPoint * remove = pt_a->prev;
        pt_a->prev = remove->prev;
        pt_a->prev->next = pt_a;
        remove->next = nullptr;
        remove->prev = nullptr;
        remove->ring = nullptr;
        if (pt_a->ring->points == remove)
            pt_a->ring->points = pt_a;
    }
    if (pt_a->next == pt_a)
    {
        removeRingAndPoints(pt_a->ring, manager);
        return true;
    }
    if (pt_b->ring == nullptr)
        return true;
    while (*pt_b->next == *pt_b && pt_b->next != pt_b)
    {
        RingPoint * remove = pt_b->next;
        pt_b->next = remove->next;
        pt_b->next->prev = pt_b;
        remove->next = nullptr;
        remove->prev = nullptr;
        remove->ring = nullptr;
        if (pt_b->ring->points == remove)
            pt_b->ring->points = pt_b;
    }
    while (*pt_b->prev == *pt_b && pt_b->prev != pt_b)
    {
        RingPoint * remove = pt_b->prev;
        pt_b->prev = remove->prev;
        pt_b->prev->next = pt_b;
        remove->next = nullptr;
        remove->prev = nullptr;
        remove->ring = nullptr;
        if (pt_b->ring->points == remove)
            pt_b->ring->points = pt_b;
    }
    if (pt_b->next == pt_b)
    {
        removeRingAndPoints(pt_b->ring, manager);
        return true;
    }
    if (pt_a->ring == nullptr)
        return true;
    return false;
}

bool processCollinearEdges(RingPoint * pt_a, RingPoint * pt_b, RingManager & manager)
{
    /// Removed points.
    if (!pt_a->ring || !pt_b->ring)
        return false;

    if (removeDuplicatePoints(pt_a, pt_b, manager))
        return true;

    if (!hasCollinearEdge(pt_a, pt_b))
    {
        if (pt_a->ring == pt_b->ring)
        {
            correctSelfIntersection(pt_a, pt_b, manager);
            return true;
        }
        return false;
    }

    if (pt_a->ring == pt_b->ring)
        processCollinearEdgesSameRing(pt_a, pt_b, manager);
    else
        processCollinearEdgesDifferentRings(pt_a, pt_b, manager);
    return true;
}

void correctCollinearRepeats(RingManager & manager, PointVectorIterator begin, PointVectorIterator end)
{
    for (auto itr1 = begin; itr1 != end; ++itr1)
    {
        if ((*itr1)->ring == nullptr)
            continue;
        for (auto itr2 = begin; itr2 != end;)
        {
            chargeWork(manager, 1);
            if ((*itr1)->ring == nullptr)
                break;
            if ((*itr2)->ring == nullptr || *itr2 == *itr1)
            {
                ++itr2;
                continue;
            }
            if (processCollinearEdges(*itr1, *itr2, manager))
                itr2 = begin;
            else
                ++itr2;
        }
    }
}

void correctCollinearEdges(RingManager & manager)
{
    if (manager.all_points.size() < 2)
        return;
    forEachRunOfRepeatedPoints(manager.all_points, [&](PointVectorIterator first, PointVectorIterator last)
    {
        correctCollinearRepeats(manager, first, last);
    });
}

/// Rebuilds the tree of rings: from the largest absolute area to the smallest, a ring can only be inside an earlier one.
/// The parent is the nearest earlier ring of the other orientation that contains the ring. The earlier rings do not change
/// any more, so they are kept by orientation with their boxes in flat arrays, and the large ones get a `RingEdgeIndex`.
void correctTree(RingManager & manager)
{
    struct Candidate
    {
        IntBox bbox;
        ClipRing * ring;
        size_t index;
    };
    /// By `isHole`.
    Vector<Candidate> candidates[2];
    Vector<LazyRingEdgeIndex> indexes;

    RingVector sorted_rings = sortRingsLargestToSmallest(manager);
    for (ClipRing * ring : sorted_rings)
    {
        if (ring->points != nullptr)
        {
            if (ring->size() < 3 || valueIsZero(ring->area()))
            {
                removeRingAndPoints(ring, manager);
            }
            else
            {
                ring->corrected = true;
                bool found = false;
                const auto & possible_parents = candidates[!ring->isHole()];
                chargeWork(manager, possible_parents.size());
                for (auto candidate = possible_parents.rbegin(); candidate != possible_parents.rend(); ++candidate)
                {
                    if (!box2ContainsBox1(ring->bbox, candidate->bbox))
                        continue;
                    if (poly2ContainsPoly1(manager, ring, candidate->ring, &indexes[candidate->index]))
                    {
                        reassignAsChild(ring, candidate->ring, manager);
                        found = true;
                        break;
                    }
                }
                if (!found)
                {
                    if (ring->isHole())
                        throwClipError("Could not properly place hole to a parent.");
                    reassignAsChild(ring, nullptr, manager);
                }
            }
        }
        /// Every earlier ring is a possible parent, as in wagyu, even one without points: its box contains no ring that has an area.
        const bool is_hole = ring->isHole();
        candidates[is_hole].push_back({ring->bbox, ring, indexes.size()});
        indexes.emplace_back(ring);
    }
}

bool correctSelfIntersections(RingManager & manager, bool correct_tree)
{
    bool fixed_intersections = false;
    auto sorted_rings = sortRingsSmallestToLargest(manager);
    for (auto * r : sorted_rings)
    {
        if (correctRingSelfIntersections(manager, r, correct_tree))
            fixed_intersections = true;
    }
    return fixed_intersections;
}

}

void correctTopology(RingManager & manager)
{
    /// Sorted once, for the chained rings and the collinear edges.
    std::stable_sort(manager.all_points.begin(), manager.all_points.end(), [](RingPoint * a, RingPoint * b) { return pointPtrCmp(a, b); });

    correctOrientations(manager);

    /// Collinear edges are fixed once; self-intersections are corrected during it too.
    correctCollinearEdges(manager);

    correctSelfIntersections(manager, false);

    correctTree(manager);

    bool fixed_intersections = true;
    while (fixed_intersections)
    {
        correctChainedRings(manager);
        fixed_intersections = correctSelfIntersections(manager, true);
    }
}

}
