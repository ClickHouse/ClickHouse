#pragma once

/// Internal to `clipRingsByBox` (ClipRings.h), do not use elsewhere: the output rings of the port of wagyu 0.5.0
/// (https://github.com/mapbox/wagyu, include/mapbox/geometry/wagyu: point.hpp, ring.hpp, util.hpp),
/// specialized to `Int64` coordinates, and the helpers that the sweep (ClipRings.cpp) and the topology correction
/// (ClipRingsTopology.cpp) share.

#include <base/types.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/Geometry/Types.h>
#include <Interpreters/CancellationBudget.h>

#include <bit>
#include <cmath>
#include <limits>

namespace DB::Geo::ClipRingsDetail
{

/// The error messages of wagyu, which throws `std::runtime_error`; throws `BAD_ARGUMENTS`.
[[noreturn]] void throwClipError(const char * message);

struct IntPoint
{
    Int64 x = 0;
    Int64 y = 0;

    bool operator==(const IntPoint &) const = default;
};

struct DoublePoint
{
    Float64 x = 0.0;
    Float64 y = 0.0;
};

struct IntBox
{
    IntPoint min;
    IntPoint max;
};

/// The place of `value` among the representable numbers: consecutive numbers give consecutive integers, both zeros give 0.
inline Int64 orderedRepresentation(Float64 value)
{
    const Int64 bits = std::bit_cast<Int64>(value);
    return bits >= 0 ? bits : std::numeric_limits<Int64>::min() - bits;
}

/// `x` and `y` are at most 4 representable numbers apart; NaN equals nothing. The tolerance of wagyu.
inline bool valuesAreEqual(Float64 x, Float64 y)
{
    if (std::isnan(x) || std::isnan(y))
        return false;
    const Int64 a = orderedRepresentation(x);
    const Int64 b = orderedRepresentation(y);
    const UInt64 distance = a > b ? static_cast<UInt64>(a) - static_cast<UInt64>(b) : static_cast<UInt64>(b) - static_cast<UInt64>(a);
    return distance <= 4;
}

inline bool valueIsZero(Float64 val)
{
    return valuesAreEqual(val, 0.0);
}

inline bool greaterThanOrEqual(Float64 x, Float64 y)
{
    return x > y || valuesAreEqual(x, y);
}

inline bool greaterThan(Float64 x, Float64 y)
{
    return !valuesAreEqual(x, y) && x > y;
}

inline bool lessThan(Float64 x, Float64 y)
{
    return !valuesAreEqual(x, y) && x < y;
}

struct ClipRing;

/// A point of a ring: rings are circular doubly linked lists of points.
struct RingPoint
{
    ClipRing * ring;
    Int64 x;
    Int64 y;
    RingPoint * next;
    RingPoint * prev;

    RingPoint(ClipRing * ring_, const IntPoint & pt) : ring(ring_), x(pt.x), y(pt.y), next(this), prev(this) {}

    RingPoint(ClipRing * ring_, const IntPoint & pt, RingPoint * before_this_point)
        : ring(ring_), x(pt.x), y(pt.y), next(before_this_point), prev(before_this_point->prev)
    {
        before_this_point->prev = this;
        prev->next = this;
    }
};

inline bool operator==(const RingPoint & lhs, const RingPoint & rhs)
{
    return lhs.x == rhs.x && lhs.y == rhs.y;
}

inline bool operator==(const RingPoint & lhs, const IntPoint & rhs)
{
    return lhs.x == rhs.x && lhs.y == rhs.y;
}

/// Twice the signed area of the ring that starts at `op` (halved on return), its number of points and its bounding box.
inline Float64 areaFromPoint(RingPoint * op, size_t & size, IntBox & bbox)
{
    RingPoint * start_op = op;
    size = 0;
    Float64 a = 0.0;
    Int64 min_x = op->x;
    Int64 max_x = op->x;
    Int64 min_y = op->y;
    Int64 max_y = op->y;
    do
    {
        ++size;
        if (op->x > max_x)
            max_x = op->x;
        else if (op->x < min_x)
            min_x = op->x;
        if (op->y > max_y)
            max_y = op->y;
        else if (op->y < min_y)
            min_y = op->y;
        a += static_cast<Float64>(op->prev->x + op->x) * static_cast<Float64>(op->prev->y - op->y);
        op = op->next;
    } while (op != start_op);
    bbox.min.x = min_x;
    bbox.max.x = max_x;
    bbox.min.y = min_y;
    bbox.max.y = max_y;
    return a * 0.5;
}

using RingVector = Vector<ClipRing *>;
using PointVector = Vector<RingPoint *>;

/// A ring of the result. The statistics are computed lazily: NaN area means they are not known.
struct ClipRing
{
    /// The order of creation.
    size_t ring_index = 0;
    size_t cached_size = 0;
    Float64 cached_area = std::numeric_limits<Float64>::quiet_NaN();
    IntBox bbox;
    ClipRing * parent = nullptr;
    RingVector children;
    RingPoint * points = nullptr;
    RingPoint * bottom_point = nullptr;
    bool cached_is_hole = false;
    bool corrected = false;

    ClipRing() = default;
    ClipRing(const ClipRing &) = delete;
    ClipRing & operator=(const ClipRing &) = delete;

    void resetStats()
    {
        cached_area = std::numeric_limits<Float64>::quiet_NaN();
        cached_is_hole = false;
        bbox = {};
        cached_size = 0;
    }

    void recalculateStats()
    {
        if (points != nullptr)
        {
            cached_area = areaFromPoint(points, cached_size, bbox);
            cached_is_hole = !(cached_area > 0.0);
        }
    }

    void setStats(Float64 a, size_t s, const IntBox & b)
    {
        bbox = b;
        cached_area = a;
        cached_size = s;
        cached_is_hole = !(cached_area > 0.0);
    }

    Float64 area()
    {
        if (std::isnan(cached_area))
            recalculateStats();
        return cached_area;
    }

    bool isHole()
    {
        if (std::isnan(cached_area))
            recalculateStats();
        return cached_is_hole;
    }

    size_t size()
    {
        if (std::isnan(cached_area))
            recalculateStats();
        return cached_size;
    }
};

using HotPixelVector = Vector<IntPoint>;

/// Owns the points and the rings (in containers with stable addresses); `children` are the rings at the top of the tree.
struct RingManager
{
    RingVector children;
    /// All points in the order of creation.
    PointVector all_points;
    HotPixelVector hot_pixels;
    HotPixelVector::iterator current_hp_itr;
    DequeWithMemoryTracking<RingPoint> points;
    DequeWithMemoryTracking<ClipRing> rings;
    size_t index = 0;
    CancellationBudget * cancellation = nullptr;

    RingManager() = default;
    RingManager(const RingManager &) = delete;
    RingManager & operator=(const RingManager &) = delete;
};

/// Charges `units` of work to the cancellation budget, if there is one.
inline void chargeWork(RingManager & manager, size_t units)
{
    if (manager.cancellation)
        manager.cancellation->chargeUnits(units);
}

inline ClipRing * createNewRing(RingManager & manager)
{
    ClipRing * result = &manager.rings.emplace_back();
    result->ring_index = manager.index++;
    return result;
}

inline RingPoint * createNewPoint(ClipRing * r, const IntPoint & pt, RingManager & rings)
{
    RingPoint * point = &rings.points.emplace_back(r, pt);
    rings.all_points.push_back(point);
    return point;
}

inline RingPoint * createNewPoint(ClipRing * r, const IntPoint & pt, RingPoint * before_this_point, RingManager & rings)
{
    RingPoint * point = &rings.points.emplace_back(r, pt, before_this_point);
    rings.all_points.push_back(point);
    return point;
}

/// Puts `r` into the first free place of `children`. The lists are scanned, and can be long: the work is charged.
inline void setToChildren(ClipRing * r, RingVector & children, RingManager & manager)
{
    for (size_t i = 0; i < children.size(); ++i)
    {
        if (children[i] == nullptr)
        {
            chargeWork(manager, i + 1);
            children[i] = r;
            return;
        }
    }
    chargeWork(manager, children.size() + 1);
    children.push_back(r);
}

inline void removeFromChildren(ClipRing * r, RingVector & children, RingManager & manager)
{
    for (size_t i = 0; i < children.size(); ++i)
    {
        if (children[i] == r)
        {
            chargeWork(manager, i + 1);
            children[i] = nullptr;
            return;
        }
    }
    chargeWork(manager, children.size() + 1);
}

/// `ring1` (nullptr is the top of the tree) takes the children of `ring2`, and `ring2` is removed.
inline void ring1ReplacesRing2(ClipRing * ring1, ClipRing * ring2, RingManager & manager)
{
    auto & ring1_children = ring1 == nullptr ? manager.children : ring1->children;
    for (auto & c : ring2->children)
    {
        if (c == nullptr)
            continue;
        c->parent = ring1;
        setToChildren(c, ring1_children, manager);
        c = nullptr;
    }
    auto & old_children = ring2->parent == nullptr ? manager.children : ring2->parent->children;
    removeFromChildren(ring2, old_children, manager);
    ring2->points = nullptr;
    ring2->resetStats();
}

inline size_t ringDepth(ClipRing * r)
{
    size_t depth = 0;
    if (!r)
        return depth;
    while (r->parent)
    {
        ++depth;
        r = r->parent;
    }
    return depth;
}

/// By the depth in the tree, not by the orientation.
inline bool ringIsHole(ClipRing * r)
{
    return (ringDepth(r) & 1) != 0;
}

inline void updatePointsRing(ClipRing * ring)
{
    RingPoint * op = ring->points;
    do
    {
        op->ring = ring;
        op = op->prev;
    } while (op != ring->points);
}

inline void reverseRing(RingPoint * pp)
{
    if (!pp)
        return;
    RingPoint * pp1 = pp;
    do
    {
        RingPoint * pp2 = pp1->next;
        pp1->next = pp1->prev;
        pp1->prev = pp2;
        pp1 = pp2;
    } while (pp1 != pp);
}

/// The topology correction of wagyu (ClipRingsTopology.cpp).
void correctTopology(RingManager & manager);

}
