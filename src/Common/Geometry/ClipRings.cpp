/// A port of wagyu 0.5.0 (https://github.com/mapbox/wagyu), the Vatti clipping of Clipper with snap rounding, specialized
/// to the intersection of `Int64` rings with a box under the even-odd rule for both: the edges and the local minima
/// (build_edges.hpp, local_minimum_util.hpp), the hot pixels (snap_rounding.hpp), the sweep (vatti.hpp,
/// active_bound_list.hpp, intersect_util.hpp, process_horizontal.hpp, process_maxima.hpp, ring_util.hpp) and the result
/// (build_result.hpp). The topology correction is in ClipRingsTopology.cpp.

#include <Common/Geometry/ClipRings.h>
#include <Common/Geometry/ClipRingsTypes.h>

#include <Common/Exception.h>

#include <algorithm>
#include <cmath>
#include <iterator>
#include <limits>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace Geo
{

namespace ClipRingsDetail
{

void throwClipError(const char * message)
{
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot clip polygons: {}", message);
}

namespace
{

constexpr const char * lines_do_not_intersect_message = "Trying to find intersection of lines that do not intersect";

enum class PolygonType : UInt8
{
    Subject,
    Clip,
};

enum class EdgeSide : UInt8
{
    Left,
    Right,
};

/// `std::llround` (halves away from zero), inline: the fractional part `value - trunc(value)` is exact.
Int64 wround(Float64 value)
{
    Float64 truncated = std::trunc(value);
    if (std::fabs(value - truncated) >= 0.5)
        truncated += std::copysign(1.0, value);
    return static_cast<Int64>(truncated);
}

bool slopesEqual(const IntPoint & pt1, const IntPoint & pt2, const IntPoint & pt3)
{
    return (pt1.y - pt2.y) * (pt2.x - pt3.x) == (pt1.x - pt2.x) * (pt2.y - pt3.y);
}

/// 0.5 rounds to 0, -0.5 rounds to -1.
Int64 roundTowardsMin(Float64 val)
{
    Float64 half = std::floor(val) + 0.5;
    if (valuesAreEqual(val, half))
        return static_cast<Int64>(std::floor(val));
    return wround(val);
}

/// 0.5 rounds to 1, -0.5 rounds to 0.
Int64 roundTowardsMax(Float64 val)
{
    Float64 half = std::floor(val) + 0.5;
    if (valuesAreEqual(val, half))
        return static_cast<Int64>(std::ceil(val));
    return wround(val);
}

IntPoint roundPoint(const DoublePoint & pt)
{
    return IntPoint{roundTowardsMax(pt.x), roundTowardsMax(pt.y)};
}


/// Edges, bounds and local minima (edge.hpp, bound.hpp, local_minimum.hpp).

struct Edge
{
    IntPoint bot;
    IntPoint top;
    Float64 dx = 0.0;

    Edge(const IntPoint & current, const IntPoint & next_pt) : bot(current), top(current)
    {
        if (current.y >= next_pt.y)
            top = next_pt;
        else
            bot = next_pt;
        Float64 dy = static_cast<Float64>(top.y - bot.y);
        if (valueIsZero(dy))
            dx = std::numeric_limits<Float64>::infinity();
        else
            dx = static_cast<Float64>(top.x - bot.x) / dy;
    }
};

using EdgeList = Vector<Edge>;
using EdgeIterator = EdgeList::iterator;

bool slopesEqual(const Edge & e1, const Edge & e2)
{
    return (e1.top.y - e1.bot.y) * (e2.top.x - e2.bot.x) == (e1.top.x - e1.bot.x) * (e2.top.y - e2.bot.y);
}

bool isHorizontal(const Edge & e)
{
    return std::isinf(e.dx);
}

Float64 getCurrentX(const Edge & edge, Int64 current_y)
{
    if (current_y == edge.top.y)
        return static_cast<Float64>(edge.top.x);
    return static_cast<Float64>(edge.bot.x) + edge.dx * static_cast<Float64>(current_y - edge.bot.y);
}

struct Bound
{
    EdgeList edges;
    EdgeIterator current_edge{};
    EdgeIterator next_edge{};
    IntPoint last_point;
    ClipRing * ring = nullptr;
    /// The bound whose maximum connects with this bound.
    Bound * maximum_bound = nullptr;
    Float64 current_x = 0.0;
    size_t pos = 0;
    /// The winding count of the other polygon type; 0 or 1 under the even-odd rule.
    Int32 winding_count2 = 0;
    PolygonType poly_type = PolygonType::Subject;
    /// The current side of the ring.
    EdgeSide side = EdgeSide::Left;

    Bound() = default;
    Bound(Bound &&) noexcept = default;
    Bound(const Bound &) = delete;
    Bound & operator=(const Bound &) = delete;
};

struct LocalMinimum
{
    Bound left_bound;
    Bound right_bound;
    Int64 y;
    bool minimum_has_horizontal;

    LocalMinimum(Bound && left_bound_, Bound && right_bound_, Int64 y_, bool has_horz_)
        : left_bound(std::move(left_bound_)), right_bound(std::move(right_bound_)), y(y_), minimum_has_horizontal(has_horz_)
    {
    }
};

using LocalMinimumList = DequeWithMemoryTracking<LocalMinimum>;
using LocalMinimumPtrList = Vector<LocalMinimum *>;
using LocalMinimumPtrIterator = LocalMinimumPtrList::iterator;

bool localMinimumSorter(const LocalMinimum * loc_min1, const LocalMinimum * loc_min2)
{
    if (loc_min2->y == loc_min1->y)
        return loc_min2->minimum_has_horizontal != loc_min1->minimum_has_horizontal && loc_min1->minimum_has_horizontal;
    return loc_min2->y < loc_min1->y;
}

using ActiveBoundList = Vector<Bound *>;
using ActiveBoundIterator = ActiveBoundList::iterator;
using ActiveBoundReverseIterator = ActiveBoundList::reverse_iterator;

using ScanbeamList = Vector<Int64>;

using HotPixelIterator = HotPixelVector::iterator;
using HotPixelReverseIterator = HotPixelVector::reverse_iterator;

template <typename It, typename Compare, typename MethodOnSwap>
void bubbleSort(It begin, It end, Compare c, MethodOnSwap m, RingManager & manager)
{
    if (begin == end)
        return;
    bool modified = false;
    auto last = end - 1;
    do
    {
        chargeWork(manager, static_cast<size_t>(end - begin));
        modified = false;
        for (auto itr = begin; itr != last; ++itr)
        {
            auto next = std::next(itr);
            if (!c(*itr, *next))
            {
                m(*itr, *next);
                std::iter_swap(itr, next);
                modified = true;
            }
        }
    } while (modified);
}


/// The edges of a ring (build_edges.hpp).

bool point2IsBetweenPoint1AndPoint3(const IntPoint & pt1, const IntPoint & pt2, const IntPoint & pt3)
{
    if ((pt1 == pt3) || (pt1 == pt2) || (pt3 == pt2))
        return false;
    if (pt1.x != pt3.x)
        return (pt2.x > pt1.x) == (pt2.x < pt3.x);
    return (pt2.y > pt1.y) == (pt2.y < pt3.y);
}

bool buildEdgeList(const Vector<IntPoint> & path_geometry, EdgeList & edges)
{
    if (path_geometry.size() < 3)
        return false;

    /// As this is a loop, first go backwards from the end to find the proper starting point before the beginning.
    auto itr_rev = path_geometry.rbegin();
    auto itr = path_geometry.begin();
    IntPoint pt1 = *itr_rev;
    IntPoint pt2 = *itr;

    while (pt1 == pt2)
    {
        ++itr_rev;
        if (itr_rev == path_geometry.rend())
            return false;
        pt1 = *itr_rev;
    }
    ++itr;
    IntPoint pt3 = *itr;
    auto itr_last = itr_rev.base();
    IntPoint front_pt;
    IntPoint back_pt;
    while (true)
    {
        if (pt3 == pt2)
        {
            /// A duplicate point: advance `itr`, but not the other points.
            if (itr == itr_last)
                break;
            ++itr;
            if (itr == itr_last)
            {
                if (edges.empty())
                    break;
                pt3 = front_pt;
            }
            else
            {
                pt3 = *itr;
            }
            continue;
        }

        /// A spike or a collinear point: drop point 2 and reconsider the previous points.
        if (slopesEqual(pt1, pt2, pt3))
        {
            pt2 = pt1;
            if (!edges.empty())
                edges.pop_back();
            if (!edges.empty())
            {
                const auto & back_top = edges.back().top;
                if (back_pt.x == back_top.x && back_pt.y == back_top.y)
                    pt1 = edges.back().bot;
                else
                    pt1 = back_top;
                back_pt = pt1;
            }
            else
            {
                while (*itr_rev == pt2)
                {
                    ++itr_rev;
                    if ((itr + 1) == itr_rev.base())
                        return false;
                }
                pt1 = *itr_rev;
                itr_last = itr_rev.base();
            }
            continue;
        }

        if (edges.empty())
            front_pt = pt2;
        edges.emplace_back(pt2, pt3);
        back_pt = pt2;
        if (itr == itr_last)
            break;
        pt1 = pt2;
        pt2 = pt3;
        ++itr;
        if (itr == itr_last)
        {
            if (edges.empty())
                break;
            pt3 = front_pt;
        }
        else
        {
            pt3 = *itr;
        }
    }

    /// The edges removed from the front, erased at once at the end to keep this linear.
    size_t first = 0;
    bool modified = false;
    do
    {
        modified = false;
        if (edges.size() - first < 3)
            return false;
        auto & f = edges[first];
        auto & b = edges.back();
        if (slopesEqual(f, b))
        {
            if (f.bot == b.top)
            {
                if (f.top == b.bot)
                {
                    edges.pop_back();
                    ++first;
                }
                else
                {
                    f.bot = b.bot;
                    edges.pop_back();
                }
                modified = true;
            }
            else if (f.top == b.bot)
            {
                f.top = b.top;
                edges.pop_back();
                modified = true;
            }
            else if (f.top == b.top && f.bot == b.bot)
            {
                edges.pop_back();
                ++first;
                modified = true;
            }
            else if (f.top == b.top)
            {
                if (point2IsBetweenPoint1AndPoint3(f.top, f.bot, b.bot))
                {
                    b.top = f.bot;
                    ++first;
                }
                else
                {
                    f.top = b.bot;
                    edges.pop_back();
                }
                modified = true;
            }
            else if (f.bot == b.bot)
            {
                if (point2IsBetweenPoint1AndPoint3(f.bot, f.top, b.top))
                {
                    b.bot = f.top;
                    ++first;
                }
                else
                {
                    f.bot = b.top;
                    edges.pop_back();
                }
                modified = true;
            }
        }
    } while (modified);
    edges.erase(edges.begin(), edges.begin() + first);

    return true;
}


/// The local minima (local_minimum_util.hpp, build_local_minima_list.hpp).

/// Swaps the x of the ends of a horizontal edge so that its bottom aligns with the adjoining lower edge.
void reverseHorizontal(Edge & e)
{
    std::swap(e.top.x, e.bot.x);
}

void startListOnLocalMaximum(EdgeList & edges)
{
    if (edges.size() <= 2)
        return;
    auto prev_edge = edges.end();
    --prev_edge;
    bool prev_edge_is_horizontal = isHorizontal(*prev_edge);
    auto edge = edges.begin();
    bool y_decreasing_before_last_horizontal = false;

    while (edge != edges.end())
    {
        bool edge_is_horizontal = isHorizontal(*edge);
        if (!prev_edge_is_horizontal && !edge_is_horizontal && edge->top == prev_edge->top)
            break;
        if (!edge_is_horizontal && prev_edge_is_horizontal)
        {
            if (y_decreasing_before_last_horizontal && (edge->top == prev_edge->bot || edge->top == prev_edge->top))
                break;
        }
        else if (!y_decreasing_before_last_horizontal && !prev_edge_is_horizontal && edge_is_horizontal
                 && (prev_edge->top == edge->top || prev_edge->top == edge->bot))
        {
            y_decreasing_before_last_horizontal = true;
        }
        prev_edge_is_horizontal = edge_is_horizontal;
        prev_edge = edge;
        ++edge;
    }
    std::rotate(edges.begin(), edge, edges.end());
}

/// The bound is taken from the edges from `start`, and `start` is moved past it (wagyu erases the edges, which is quadratic).
Bound createBoundTowardsMinimum(EdgeList & edges, size_t & start)
{
    const auto first = edges.begin() + start;
    if (edges.size() - start == 1)
    {
        if (isHorizontal(*first))
            reverseHorizontal(*first);
        Bound bnd;
        bnd.edges.assign(first, edges.end());
        start = edges.size();
        return bnd;
    }
    auto next_edge = first;
    auto edge = next_edge;
    ++next_edge;
    bool edge_is_horizontal = isHorizontal(*edge);
    if (edge_is_horizontal)
        reverseHorizontal(*edge);
    bool y_increasing_before_last_horizontal = false;

    while (next_edge != edges.end())
    {
        bool next_edge_is_horizontal = isHorizontal(*next_edge);
        if (!next_edge_is_horizontal && !edge_is_horizontal && edge->bot == next_edge->bot)
            break;
        if (!next_edge_is_horizontal && edge_is_horizontal)
        {
            if (y_increasing_before_last_horizontal && (next_edge->bot == edge->bot || next_edge->bot == edge->top))
                break;
        }
        else if (!y_increasing_before_last_horizontal && !edge_is_horizontal && next_edge_is_horizontal
                 && (edge->bot == next_edge->top || edge->bot == next_edge->bot))
        {
            y_increasing_before_last_horizontal = true;
        }
        edge_is_horizontal = next_edge_is_horizontal;
        edge = next_edge;
        if (edge_is_horizontal)
            reverseHorizontal(*edge);
        ++next_edge;
    }
    Bound bnd;
    bnd.edges.assign(first, next_edge);
    start = static_cast<size_t>(next_edge - edges.begin());
    std::reverse(bnd.edges.begin(), bnd.edges.end());
    return bnd;
}

/// Like `createBoundTowardsMinimum`.
Bound createBoundTowardsMaximum(EdgeList & edges, size_t & start)
{
    const auto first = edges.begin() + start;
    if (edges.size() - start == 1)
    {
        Bound bnd;
        bnd.edges.assign(first, edges.end());
        start = edges.size();
        return bnd;
    }
    auto next_edge = first;
    auto edge = next_edge;
    ++next_edge;
    bool edge_is_horizontal = isHorizontal(*edge);
    bool y_decreasing_before_last_horizontal = false;

    while (next_edge != edges.end())
    {
        bool next_edge_is_horizontal = isHorizontal(*next_edge);
        if (!next_edge_is_horizontal && !edge_is_horizontal && edge->top == next_edge->top)
            break;
        if (!next_edge_is_horizontal && edge_is_horizontal)
        {
            if (y_decreasing_before_last_horizontal && (next_edge->top == edge->bot || next_edge->top == edge->top))
                break;
        }
        else if (!y_decreasing_before_last_horizontal && !edge_is_horizontal && next_edge_is_horizontal
                 && (edge->top == next_edge->top || edge->top == next_edge->bot))
        {
            y_decreasing_before_last_horizontal = true;
        }
        edge_is_horizontal = next_edge_is_horizontal;
        edge = next_edge;
        ++next_edge;
    }
    Bound bnd;
    bnd.edges.assign(first, next_edge);
    start = static_cast<size_t>(next_edge - edges.begin());
    return bnd;
}

void fixHorizontals(Bound & bnd)
{
    auto edge_itr = bnd.edges.begin();
    auto next_itr = std::next(edge_itr);
    if (next_itr == bnd.edges.end())
        return;
    if (isHorizontal(*edge_itr) && next_itr->bot != edge_itr->top)
        reverseHorizontal(*edge_itr);
    auto prev_itr = edge_itr++;
    while (edge_itr != bnd.edges.end())
    {
        if (isHorizontal(*edge_itr) && prev_itr->top != edge_itr->bot)
            reverseHorizontal(*edge_itr);
        prev_itr = edge_itr;
        ++edge_itr;
    }
}

/// The horizontal edges at the y of the minimum go to the right bound.
void moveHorizontalsOnLeftToRight(Bound & left_bound, Bound & right_bound)
{
    auto edge_itr = left_bound.edges.begin();
    while (edge_itr != left_bound.edges.end())
    {
        if (!isHorizontal(*edge_itr))
            break;
        reverseHorizontal(*edge_itr);
        ++edge_itr;
    }
    if (edge_itr == left_bound.edges.begin())
        return;
    std::reverse(left_bound.edges.begin(), edge_itr);
    auto dist = std::distance(left_bound.edges.begin(), edge_itr);
    std::move(left_bound.edges.begin(), edge_itr, std::back_inserter(right_bound.edges));
    left_bound.edges.erase(left_bound.edges.begin(), edge_itr);
    std::rotate(right_bound.edges.begin(), std::prev(right_bound.edges.end(), dist), right_bound.edges.end());
}

void addRingToLocalMinimaList(EdgeList & edges, LocalMinimumList & minima_list, PolygonType poly_type)
{
    if (edges.empty())
        return;
    /// Start on a local maximum, so that the list starts right away on a bound.
    startListOnLocalMaximum(edges);

    Bound * first_minimum = nullptr;
    Bound * last_maximum = nullptr;
    /// The edges before `start` are taken by the bounds already made.
    size_t start = 0;
    while (start != edges.size())
    {
        bool lm_minimum_has_horizontal = false;
        auto to_minimum = createBoundTowardsMinimum(edges, start);
        if (start == edges.size())
            throwClipError("Edges is empty after only creating a single bound.");
        auto to_maximum = createBoundTowardsMaximum(edges, start);
        fixHorizontals(to_minimum);
        fixHorizontals(to_maximum);
        auto to_max_first_non_horizontal = to_maximum.edges.begin();
        auto to_min_first_non_horizontal = to_minimum.edges.begin();
        bool minimum_is_left = true;
        while (to_max_first_non_horizontal != to_maximum.edges.end() && isHorizontal(*to_max_first_non_horizontal))
        {
            lm_minimum_has_horizontal = true;
            ++to_max_first_non_horizontal;
        }
        while (to_min_first_non_horizontal != to_minimum.edges.end() && isHorizontal(*to_min_first_non_horizontal))
        {
            lm_minimum_has_horizontal = true;
            ++to_min_first_non_horizontal;
        }

        if (to_max_first_non_horizontal == to_maximum.edges.end() || to_min_first_non_horizontal == to_minimum.edges.end())
            throwClipError("should not have a horizontal only bound for a ring");

        if (lm_minimum_has_horizontal)
        {
            if (to_max_first_non_horizontal->bot.x > to_min_first_non_horizontal->bot.x)
            {
                minimum_is_left = true;
                moveHorizontalsOnLeftToRight(to_minimum, to_maximum);
            }
            else
            {
                minimum_is_left = false;
                moveHorizontalsOnLeftToRight(to_maximum, to_minimum);
            }
        }
        else
        {
            minimum_is_left = !(to_max_first_non_horizontal->dx > to_min_first_non_horizontal->dx);
        }
        const Int64 min_front_y = to_minimum.edges.front().bot.y;
        if (last_maximum)
            to_minimum.maximum_bound = last_maximum;
        to_minimum.poly_type = poly_type;
        to_maximum.poly_type = poly_type;
        if (!minimum_is_left)
        {
            to_minimum.side = EdgeSide::Right;
            to_maximum.side = EdgeSide::Left;
            LocalMinimum & lm
                = minima_list.emplace_back(std::move(to_maximum), std::move(to_minimum), min_front_y, lm_minimum_has_horizontal);
            if (!last_maximum)
                first_minimum = &lm.right_bound;
            else
                last_maximum->maximum_bound = &lm.right_bound;
            last_maximum = &lm.left_bound;
        }
        else
        {
            to_minimum.side = EdgeSide::Left;
            to_maximum.side = EdgeSide::Right;
            LocalMinimum & lm
                = minima_list.emplace_back(std::move(to_minimum), std::move(to_maximum), min_front_y, lm_minimum_has_horizontal);
            if (!last_maximum)
                first_minimum = &lm.left_bound;
            else
                last_maximum->maximum_bound = &lm.left_bound;
            last_maximum = &lm.right_bound;
        }
    }
    last_maximum->maximum_bound = first_minimum;
    first_minimum->maximum_bound = last_maximum;
}

bool addLinearRing(const Vector<IntPoint> & path_geometry, LocalMinimumList & minima_list, PolygonType p_type)
{
    EdgeList new_edges;
    new_edges.reserve(path_geometry.size());
    if (!buildEdgeList(path_geometry, new_edges) || new_edges.empty())
        return false;
    addRingToLocalMinimaList(new_edges, minima_list, p_type);
    return true;
}

void initializeBound(Bound & bnd, EdgeSide side)
{
    if (bnd.edges.empty())
        return;
    bnd.current_edge = bnd.edges.begin();
    bnd.next_edge = std::next(bnd.current_edge);
    bnd.current_x = static_cast<Float64>(bnd.current_edge->bot.x);
    bnd.winding_count2 = 0;
    bnd.side = side;
    bnd.ring = nullptr;
}

void initializeLm(LocalMinimum * lm)
{
    initializeBound(lm->left_bound, EdgeSide::Left);
    initializeBound(lm->right_bound, EdgeSide::Right);
}


/// The scanbeam (scanbeam.hpp).

void insertSortedScanbeam(ScanbeamList & scanbeam, Int64 t)
{
    auto i = std::lower_bound(scanbeam.begin(), scanbeam.end(), t);
    if (i == scanbeam.end() || t < *i)
        scanbeam.insert(i, t);
}

bool popFromScanbeam(Int64 & y, ScanbeamList & scanbeam)
{
    if (scanbeam.empty())
        return false;
    y = scanbeam.back();
    scanbeam.pop_back();
    return true;
}

void setupScanbeam(LocalMinimumList & minima_list, ScanbeamList & scanbeam)
{
    scanbeam.reserve(minima_list.size());
    for (auto & lm : minima_list)
        scanbeam.push_back(lm.y);
    std::sort(scanbeam.begin(), scanbeam.end());
}


/// The active bound list (active_bound_list.hpp), specialized to the even-odd rule and the intersection.

ActiveBoundIterator insertBoundIntoABL(Bound & left, Bound & right, ActiveBoundList & active_bounds)
{
    const Bound & bound2 = left;
    auto itr = std::find_if(active_bounds.begin(), active_bounds.end(), [&bound2](Bound * b)
    {
        const Bound & bound1 = *b;
        if (valuesAreEqual(bound2.current_x, bound1.current_x))
        {
            if (bound2.current_edge->top.y > bound1.current_edge->top.y)
                return lessThan(
                    static_cast<Float64>(bound2.current_edge->top.x), getCurrentX(*bound1.current_edge, bound2.current_edge->top.y));
            return greaterThan(
                static_cast<Float64>(bound1.current_edge->top.x), getCurrentX(*bound2.current_edge, bound1.current_edge->top.y));
        }
        return bound2.current_x < bound1.current_x;
    });
    return active_bounds.insert(itr, {&left, &right});
}

bool isMaxima(const Bound & bnd, Int64 y)
{
    return bnd.next_edge == bnd.edges.end() && bnd.current_edge->top.y == y;
}

bool isIntermediate(const Bound & bnd, Int64 y)
{
    return bnd.next_edge != bnd.edges.end() && bnd.current_edge->top.y == y;
}

void nextEdgeInBound(Bound & bnd, ScanbeamList & scanbeam)
{
    auto & current_edge = bnd.current_edge;
    ++current_edge;
    if (current_edge != bnd.edges.end())
    {
        ++bnd.next_edge;
        bnd.current_x = static_cast<Float64>(current_edge->bot.x);
        if (!isHorizontal(*current_edge))
            insertSortedScanbeam(scanbeam, current_edge->top.y);
    }
}

ActiveBoundIterator getMaximaPair(ActiveBoundIterator bnd, ActiveBoundList & active_bounds)
{
    return std::find(active_bounds.begin(), active_bounds.end(), (*bnd)->maximum_bound);
}

/// `winding_count2` is that of the closest earlier bound of the same polygon type (0 if there is none), toggled once
/// for every bound between them.
void setWindingCount(ActiveBoundIterator bnd_itr, ActiveBoundList & active_bounds)
{
    auto rev_bnd_itr = ActiveBoundReverseIterator(bnd_itr);
    if (rev_bnd_itr == active_bounds.rend())
    {
        (*bnd_itr)->winding_count2 = 0;
        return;
    }

    while (rev_bnd_itr != active_bounds.rend() && (*rev_bnd_itr)->poly_type != (*bnd_itr)->poly_type)
        ++rev_bnd_itr;
    if (rev_bnd_itr == active_bounds.rend())
        (*bnd_itr)->winding_count2 = 0;
    else
        (*bnd_itr)->winding_count2 = (*rev_bnd_itr)->winding_count2;

    for (auto bnd_itr_forward = rev_bnd_itr.base(); bnd_itr_forward != bnd_itr; ++bnd_itr_forward)
        (*bnd_itr)->winding_count2 = ((*bnd_itr)->winding_count2 == 0 ? 1 : 0);
}

bool isContributing(const Bound & bnd)
{
    return bnd.winding_count2 != 0;
}


/// Building of the rings (ring_util.hpp).

void setHoleState(Bound & bnd, const ActiveBoundList & active_bounds, RingManager & rings)
{
    chargeWork(rings, active_bounds.size());
    auto bnd_itr = std::find(active_bounds.rbegin(), active_bounds.rend(), &bnd);
    ++bnd_itr;
    Bound * bnd_tmp = nullptr;
    /// The first ring to the left of the bound.
    while (bnd_itr != active_bounds.rend())
    {
        if (*bnd_itr == nullptr)
        {
            ++bnd_itr;
            continue;
        }
        if ((*bnd_itr)->ring)
        {
            if (!bnd_tmp)
                bnd_tmp = *bnd_itr;
            else if (bnd_tmp->ring == (*bnd_itr)->ring)
                bnd_tmp = nullptr;
        }
        ++bnd_itr;
    }
    if (!bnd_tmp)
    {
        bnd.ring->parent = nullptr;
        rings.children.push_back(bnd.ring);
    }
    else
    {
        bnd.ring->parent = bnd_tmp->ring;
        bnd_tmp->ring->children.push_back(bnd.ring);
    }
}

void updateCurrentHpItr(Int64 scanline_y, RingManager & rings)
{
    while (rings.current_hp_itr->y > scanline_y)
        ++rings.current_hp_itr;
}

bool hotPixelSorter(const IntPoint & pt1, const IntPoint & pt2)
{
    if (pt1.y == pt2.y)
        return pt1.x < pt2.x;
    return pt1.y > pt2.y;
}

Int64 getEdgeMinX(const Edge & edge, Int64 current_y)
{
    if (isHorizontal(edge))
    {
        if (edge.bot.x < edge.top.x)
            return edge.bot.x;
        return edge.top.x;
    }
    if (edge.dx > 0.0)
    {
        if (current_y == edge.top.y)
            return edge.top.x;
        Float64 lower_range_y = static_cast<Float64>(current_y - edge.bot.y) - 0.5;
        Float64 return_val = static_cast<Float64>(edge.bot.x) + edge.dx * lower_range_y;
        return roundTowardsMin(return_val);
    }
    if (current_y == edge.bot.y)
        return edge.bot.x;
    Float64 return_val = static_cast<Float64>(edge.bot.x) + edge.dx * (static_cast<Float64>(current_y - edge.bot.y) + 0.5);
    return roundTowardsMin(return_val);
}

Int64 getEdgeMaxX(const Edge & edge, Int64 current_y)
{
    if (isHorizontal(edge))
    {
        if (edge.bot.x > edge.top.x)
            return edge.bot.x;
        return edge.top.x;
    }
    if (edge.dx < 0.0)
    {
        if (current_y == edge.top.y)
            return edge.top.x;
        Float64 lower_range_y = static_cast<Float64>(current_y - edge.bot.y) - 0.5;
        Float64 return_val = static_cast<Float64>(edge.bot.x) + edge.dx * lower_range_y;
        return roundTowardsMax(return_val);
    }
    if (current_y == edge.bot.y)
        return edge.bot.x;
    Float64 return_val = static_cast<Float64>(edge.bot.x) + edge.dx * (static_cast<Float64>(current_y - edge.bot.y) + 0.5);
    return roundTowardsMax(return_val);
}

void hotPixelSetLeftToRight(
    Int64 y, Int64 start_x, Int64 end_x, Bound & bnd, RingManager & rings, HotPixelIterator itr, HotPixelIterator end, bool add_end_point)
{
    Int64 x_min = getEdgeMinX(*bnd.current_edge, y);
    x_min = std::max(x_min, start_x);
    Int64 x_max = getEdgeMaxX(*bnd.current_edge, y);
    x_max = std::min(x_max, end_x);
    for (; itr != end; ++itr)
    {
        if (itr->x < x_min)
            continue;
        if (itr->x > x_max)
            break;
        if (!add_end_point && itr->x == end_x)
            continue;
        RingPoint * op = bnd.ring->points;
        bool to_front = (bnd.side == EdgeSide::Left);
        if (to_front && (*itr == *op))
            continue;
        if (!to_front && (*itr == *op->prev))
            continue;
        RingPoint * new_point = createNewPoint(bnd.ring, *itr, op, rings);
        if (to_front)
            bnd.ring->points = new_point;
    }
}

void hotPixelSetRightToLeft(
    Int64 y,
    Int64 start_x,
    Int64 end_x,
    Bound & bnd,
    RingManager & rings,
    HotPixelReverseIterator itr,
    HotPixelReverseIterator end,
    bool add_end_point)
{
    Int64 x_min = getEdgeMinX(*bnd.current_edge, y);
    x_min = std::max(x_min, end_x);
    Int64 x_max = getEdgeMaxX(*bnd.current_edge, y);
    x_max = std::min(x_max, start_x);
    for (; itr != end; ++itr)
    {
        if (itr->x > x_max)
            continue;
        if (itr->x < x_min)
            break;
        if (!add_end_point && itr->x == end_x)
            continue;
        RingPoint * op = bnd.ring->points;
        bool to_front = (bnd.side == EdgeSide::Left);
        if (to_front && (*itr == *op))
            continue;
        if (!to_front && (*itr == *op->prev))
            continue;
        RingPoint * new_point = createNewPoint(bnd.ring, *itr, op, rings);
        if (to_front)
            bnd.ring->points = new_point;
    }
}

void sortHotPixels(RingManager & rings)
{
    std::sort(rings.hot_pixels.begin(), rings.hot_pixels.end(), [](const IntPoint & a, const IntPoint & b) { return hotPixelSorter(a, b); });
    auto last = std::unique(rings.hot_pixels.begin(), rings.hot_pixels.end());
    rings.hot_pixels.erase(last, rings.hot_pixels.end());
}

void insertHotPixelsInPath(Bound & bnd, const IntPoint & end_pt, RingManager & rings, bool add_end_point)
{
    if (end_pt == bnd.last_point)
        return;

    Int64 start_y = bnd.last_point.y;
    Int64 start_x = bnd.last_point.x;
    Int64 end_y = end_pt.y;
    Int64 end_x = end_pt.x;

    auto itr = rings.current_hp_itr;
    while (itr->y <= start_y && itr != rings.hot_pixels.begin())
        --itr;
    const auto scan_begin = itr;
    if (start_x > end_x)
    {
        while (itr != rings.hot_pixels.end())
        {
            if (itr->y > start_y)
            {
                ++itr;
                continue;
            }
            if (itr->y < end_y)
                break;
            Int64 y = itr->y;
            auto last_itr = HotPixelReverseIterator(itr);
            while (itr != rings.hot_pixels.end() && itr->y == y)
                ++itr;
            auto first_itr = HotPixelReverseIterator(itr);
            bool add_end_point_itr = (y != end_pt.y || add_end_point);
            hotPixelSetRightToLeft(y, start_x, end_x, bnd, rings, first_itr, last_itr, add_end_point_itr);
        }
    }
    else
    {
        while (itr != rings.hot_pixels.end())
        {
            if (itr->y > start_y)
            {
                ++itr;
                continue;
            }
            if (itr->y < end_y)
                break;
            Int64 y = itr->y;
            auto first_itr = itr;
            while (itr != rings.hot_pixels.end() && itr->y == y)
                ++itr;
            auto last_itr = itr;
            bool add_end_point_itr = (y != end_pt.y || add_end_point);
            hotPixelSetLeftToRight(y, start_x, end_x, bnd, rings, first_itr, last_itr, add_end_point_itr);
        }
    }
    bnd.last_point = end_pt;
    chargeWork(rings, static_cast<size_t>((rings.current_hp_itr - scan_begin) + (itr - scan_begin)) + 1);
}

void addToHotPixels(const IntPoint & pt, RingManager & rings)
{
    rings.hot_pixels.push_back(pt);
}

void addFirstPoint(Bound & bnd, ActiveBoundList & active_bounds, const IntPoint & pt, RingManager & rings)
{
    ClipRing * r = createNewRing(rings);
    bnd.ring = r;
    r->points = createNewPoint(r, pt, rings);
    setHoleState(bnd, active_bounds, rings);
    bnd.last_point = pt;
}

void addPointToRing(Bound & bnd, const IntPoint & pt, RingManager & rings)
{
    insertHotPixelsInPath(bnd, pt, rings, false);

    /// `points` is the leftmost point and `points->prev` is the rightmost.
    RingPoint * op = bnd.ring->points;
    bool to_front = (bnd.side == EdgeSide::Left);
    if (to_front && (*op == pt))
        return;
    if (!to_front && (*op->prev == pt))
        return;
    RingPoint * new_point = createNewPoint(bnd.ring, pt, bnd.ring->points, rings);
    if (to_front)
        bnd.ring->points = new_point;
}

void addPoint(Bound & bnd, ActiveBoundList & active_bounds, const IntPoint & pt, RingManager & rings)
{
    if (bnd.ring == nullptr)
        addFirstPoint(bnd, active_bounds, pt, rings);
    else
        addPointToRing(bnd, pt, rings);
}

void addLocalMinimumPoint(Bound & b1, Bound & b2, ActiveBoundList & active_bounds, const IntPoint & pt, RingManager & rings)
{
    if (isHorizontal(*b2.current_edge) || (b1.current_edge->dx > b2.current_edge->dx))
    {
        addPoint(b1, active_bounds, pt, rings);
        b2.last_point = pt;
        b2.ring = b1.ring;
        b1.side = EdgeSide::Left;
        b2.side = EdgeSide::Right;
    }
    else
    {
        addPoint(b2, active_bounds, pt, rings);
        b1.last_point = pt;
        b1.ring = b2.ring;
        b1.side = EdgeSide::Right;
        b2.side = EdgeSide::Left;
    }
}

Float64 getDx(const RingPoint & pt1, const RingPoint & pt2)
{
    if (pt1.y == pt2.y)
        return std::numeric_limits<Float64>::infinity();
    return static_cast<Float64>(pt2.x - pt1.x) / static_cast<Float64>(pt2.y - pt1.y);
}

bool firstIsBottomPoint(RingPoint * btm_pt1, RingPoint * btm_pt2)
{
    RingPoint * p = btm_pt1->prev;
    while ((*p == *btm_pt1) && (p != btm_pt1))
        p = p->prev;
    Float64 dx1p = std::fabs(getDx(*btm_pt1, *p));

    p = btm_pt1->next;
    while ((*p == *btm_pt1) && (p != btm_pt1))
        p = p->next;
    Float64 dx1n = std::fabs(getDx(*btm_pt1, *p));

    p = btm_pt2->prev;
    while ((*p == *btm_pt2) && (p != btm_pt2))
        p = p->prev;
    Float64 dx2p = std::fabs(getDx(*btm_pt2, *p));

    p = btm_pt2->next;
    while ((*p == *btm_pt2) && (p != btm_pt2))
        p = p->next;
    Float64 dx2n = std::fabs(getDx(*btm_pt2, *p));

    if (valuesAreEqual(std::max(dx1p, dx1n), std::max(dx2p, dx2n)) && valuesAreEqual(std::min(dx1p, dx1n), std::min(dx2p, dx2n)))
    {
        /// Otherwise identical: use the orientation.
        size_t s = 0;
        IntBox bbox;
        return areaFromPoint(btm_pt1, s, bbox) > 0.0;
    }
    return (greaterThanOrEqual(dx1p, dx2p) && greaterThanOrEqual(dx1p, dx2n))
        || (greaterThanOrEqual(dx1n, dx2p) && greaterThanOrEqual(dx1n, dx2n));
}

RingPoint * getBottomPoint(RingPoint * pp)
{
    RingPoint * dups = nullptr;
    RingPoint * p = pp->next;
    while (p != pp)
    {
        if (p->y > pp->y)
        {
            pp = p;
            dups = nullptr;
        }
        else if (p->y == pp->y && p->x <= pp->x)
        {
            if (p->x < pp->x)
            {
                dups = nullptr;
                pp = p;
            }
            else if (p->next != pp && p->prev != pp)
            {
                dups = p;
            }
        }
        p = p->next;
    }
    if (dups)
    {
        /// There are at least 2 vertices at the bottom point.
        while (dups != p)
        {
            if (!firstIsBottomPoint(p, dups))
                pp = dups;
            dups = dups->next;
            while (*dups != *pp)
                dups = dups->next;
        }
    }
    return pp;
}

/// Which ring has the correct hole state.
ClipRing * getLowerMostRing(ClipRing * ring1, ClipRing * ring2)
{
    if (!ring1->bottom_point)
        ring1->bottom_point = getBottomPoint(ring1->points);
    if (!ring2->bottom_point)
        ring2->bottom_point = getBottomPoint(ring2->points);
    RingPoint * pt1 = ring1->bottom_point;
    RingPoint * pt2 = ring2->bottom_point;
    if (pt1->y > pt2->y)
        return ring1;
    if (pt1->y < pt2->y)
        return ring2;
    if (pt1->x < pt2->x)
        return ring1;
    if (pt1->x > pt2->x)
        return ring2;
    if (pt1->next == pt1)
        return ring2;
    if (pt2->next == pt2)
        return ring1;
    if (firstIsBottomPoint(pt1, pt2))
        return ring1;
    return ring2;
}

bool ring1ChildBelowRing2(ClipRing * ring1, ClipRing * ring2)
{
    do
    {
        ring1 = ring1->parent;
        if (ring1 == ring2)
            return true;
    } while (ring1);
    return false;
}

void appendRing(Bound & b1, Bound & b2, ActiveBoundList & active_bounds, RingManager & manager)
{
    chargeWork(manager, active_bounds.size());
    ClipRing * out_rec1 = b1.ring;
    ClipRing * out_rec2 = b2.ring;

    ClipRing * keep_ring = nullptr;
    Bound * keep_bound = nullptr;
    ClipRing * remove_ring = nullptr;
    Bound * remove_bound = nullptr;
    if (ring1ChildBelowRing2(out_rec1, out_rec2))
    {
        keep_ring = out_rec2;
        keep_bound = &b2;
        remove_ring = out_rec1;
        remove_bound = &b1;
    }
    else if (ring1ChildBelowRing2(out_rec2, out_rec1))
    {
        keep_ring = out_rec1;
        keep_bound = &b1;
        remove_ring = out_rec2;
        remove_bound = &b2;
    }
    else if (out_rec1 == getLowerMostRing(out_rec1, out_rec2))
    {
        keep_ring = out_rec1;
        keep_bound = &b1;
        remove_ring = out_rec2;
        remove_bound = &b2;
    }
    else
    {
        keep_ring = out_rec2;
        keep_bound = &b2;
        remove_ring = out_rec1;
        remove_bound = &b1;
    }

    /// Join the removed ring onto the kept one.
    RingPoint * p1_lft = keep_ring->points;
    RingPoint * p1_rt = p1_lft->prev;
    RingPoint * p2_lft = remove_ring->points;
    RingPoint * p2_rt = p2_lft->prev;

    if (keep_bound->side == EdgeSide::Left)
    {
        if (remove_bound->side == EdgeSide::Left)
        {
            /// z y x a b c
            reverseRing(p2_lft);
            p2_lft->next = p1_lft;
            p1_lft->prev = p2_lft;
            p1_rt->next = p2_rt;
            p2_rt->prev = p1_rt;
            keep_ring->points = p2_rt;
        }
        else
        {
            /// x y z a b c
            p2_rt->next = p1_lft;
            p1_lft->prev = p2_rt;
            p2_lft->prev = p1_rt;
            p1_rt->next = p2_lft;
            keep_ring->points = p2_lft;
        }
    }
    else
    {
        if (remove_bound->side == EdgeSide::Right)
        {
            /// a b c z y x
            reverseRing(p2_lft);
            p1_rt->next = p2_rt;
            p2_rt->prev = p1_rt;
            p2_lft->next = p1_lft;
            p1_lft->prev = p2_lft;
        }
        else
        {
            /// a b c x y z
            p1_rt->next = p2_lft;
            p2_lft->prev = p1_rt;
            p1_lft->prev = p2_rt;
            p2_rt->next = p1_lft;
        }
    }

    keep_ring->bottom_point = nullptr;
    bool keep_is_hole = ringIsHole(keep_ring);
    bool remove_is_hole = ringIsHole(remove_ring);

    remove_ring->points = nullptr;
    remove_ring->bottom_point = nullptr;
    if (keep_is_hole != remove_is_hole)
        ring1ReplacesRing2(keep_ring->parent, remove_ring, manager);
    else
        ring1ReplacesRing2(keep_ring, remove_ring, manager);

    updatePointsRing(keep_ring);

    keep_bound->ring = nullptr;
    remove_bound->ring = nullptr;

    for (auto & b : active_bounds)
    {
        if (b == nullptr)
            continue;
        if (b->ring == remove_ring)
        {
            b->ring = keep_ring;
            b->side = keep_bound->side;
            break;
        }
    }
}

void addLocalMaximumPoint(Bound & b1, Bound & b2, const IntPoint & pt, RingManager & rings, ActiveBoundList & active_bounds)
{
    insertHotPixelsInPath(b2, pt, rings, false);
    addPoint(b1, active_bounds, pt, rings);
    if (b1.ring == b2.ring)
    {
        b1.ring = nullptr;
        b2.ring = nullptr;
    }
    else if (b1.ring->ring_index < b2.ring->ring_index)
    {
        appendRing(b1, b2, active_bounds, rings);
    }
    else
    {
        appendRing(b2, b1, active_bounds, rings);
    }
}

void insertLmLeftAndRightBound(
    Bound & left_bound, Bound & right_bound, ActiveBoundList & active_bounds, RingManager & rings, ScanbeamList & scanbeam)
{
    /// The insertion and the winding count go through the active bounds.
    chargeWork(rings, active_bounds.size() + 1);
    auto lb_abl_itr = insertBoundIntoABL(left_bound, right_bound, active_bounds);
    auto rb_abl_itr = std::next(lb_abl_itr);
    setWindingCount(lb_abl_itr, active_bounds);
    (*rb_abl_itr)->winding_count2 = (*lb_abl_itr)->winding_count2;
    if (isContributing(left_bound))
        addLocalMinimumPoint(**lb_abl_itr, **rb_abl_itr, active_bounds, (*lb_abl_itr)->current_edge->bot, rings);

    insertSortedScanbeam(scanbeam, (*lb_abl_itr)->current_edge->top.y);

    if (!isHorizontal(*(*rb_abl_itr)->current_edge))
        insertSortedScanbeam(scanbeam, (*rb_abl_itr)->current_edge->top.y);
}

void insertLocalMinimaIntoABL(
    Int64 bot_y,
    const LocalMinimumPtrList & minima_sorted,
    LocalMinimumPtrIterator & current_lm,
    ActiveBoundList & active_bounds,
    RingManager & rings,
    ScanbeamList & scanbeam)
{
    while (current_lm != minima_sorted.end() && bot_y == (*current_lm)->y)
    {
        initializeLm(*current_lm);
        insertLmLeftAndRightBound((*current_lm)->left_bound, (*current_lm)->right_bound, active_bounds, rings, scanbeam);
        ++current_lm;
    }
}

void insertHorizontalLocalMinimaIntoABL(
    Int64 top_y,
    const LocalMinimumPtrList & minima_sorted,
    LocalMinimumPtrIterator & current_lm,
    ActiveBoundList & active_bounds,
    RingManager & rings,
    ScanbeamList & scanbeam)
{
    while (current_lm != minima_sorted.end() && top_y == (*current_lm)->y && (*current_lm)->minimum_has_horizontal)
    {
        initializeLm(*current_lm);
        insertLmLeftAndRightBound((*current_lm)->left_bound, (*current_lm)->right_bound, active_bounds, rings, scanbeam);
        ++current_lm;
    }
}


/// Intersections (intersect.hpp, intersect_util.hpp), specialized to the even-odd rule and the intersection.

struct IntersectNode
{
    Bound * bound1;
    Bound * bound2;
    DoublePoint pt;

    IntersectNode(Bound * bound1_, Bound * bound2_, const DoublePoint & pt_) : bound1(bound1_), bound2(bound2_), pt(pt_) {}
};

using IntersectList = Vector<IntersectNode>;

bool intersectListSorter(const IntersectNode & node1, const IntersectNode & node2)
{
    if (!valuesAreEqual(node2.pt.y, node1.pt.y))
        return node2.pt.y < node1.pt.y;
    return (node2.bound1->winding_count2 + node2.bound2->winding_count2) > (node1.bound1->winding_count2 + node1.bound2->winding_count2);
}

void swapRings(Bound & b1, Bound & b2)
{
    std::swap(b1.ring, b2.ring);
}

void swapSides(Bound & b1, Bound & b2)
{
    std::swap(b1.side, b2.side);
}

bool getEdgeIntersection(const Edge & e1, const Edge & e2, DoublePoint & pt)
{
    Float64 p0_x = static_cast<Float64>(e1.bot.x);
    Float64 p0_y = static_cast<Float64>(e1.bot.y);
    Float64 p1_x = static_cast<Float64>(e1.top.x);
    Float64 p1_y = static_cast<Float64>(e1.top.y);
    Float64 p2_x = static_cast<Float64>(e2.bot.x);
    Float64 p2_y = static_cast<Float64>(e2.bot.y);
    Float64 p3_x = static_cast<Float64>(e2.top.x);
    Float64 p3_y = static_cast<Float64>(e2.top.y);
    Float64 s1_x = p1_x - p0_x;
    Float64 s1_y = p1_y - p0_y;
    Float64 s2_x = p3_x - p2_x;
    Float64 s2_y = p3_y - p2_y;

    Float64 s = (-s1_y * (p0_x - p2_x) + s1_x * (p0_y - p2_y)) / (-s2_x * s1_y + s1_x * s2_y);
    Float64 t = (s2_x * (p0_y - p2_y) - s2_y * (p0_x - p2_x)) / (-s2_x * s1_y + s1_x * s2_y);

    if (s >= 0.0 && s <= 1.0 && t >= 0.0 && t <= 1.0)
    {
        pt.x = p0_x + (t * s1_x);
        pt.y = p0_y + (t * s1_y);
        return true;
    }
    return false;
}

bool intersectionCompare(Bound * b1, Bound * b2)
{
    return !(b1->current_x > b2->current_x && !slopesEqual(*b1->current_edge, *b2->current_edge));
}

void buildIntersectList(ActiveBoundList & active_bounds, IntersectList & intersects, RingManager & manager)
{
    bubbleSort(active_bounds.begin(), active_bounds.end(), intersectionCompare, [&intersects](Bound * b1, Bound * b2)
    {
        DoublePoint pt;
        if (!getEdgeIntersection(*b1->current_edge, *b2->current_edge, pt))
            throwClipError(lines_do_not_intersect_message);
        intersects.emplace_back(b1, b2, pt);
    }, manager);
}

/// `b1` is assumed to be to the right of `b2` above the intersection.
void intersectBounds(Bound & b1, Bound & b2, const IntPoint & pt, RingManager & rings, ActiveBoundList & active_bounds)
{
    bool b1_contributing = (b1.ring != nullptr);
    bool b2_contributing = (b2.ring != nullptr);

    if (b1.poly_type != b2.poly_type)
    {
        b1.winding_count2 = (b1.winding_count2 == 0) ? 1 : 0;
        b2.winding_count2 = (b2.winding_count2 == 0) ? 1 : 0;
    }

    if (b1_contributing && b2_contributing)
    {
        if (b1.poly_type != b2.poly_type)
        {
            addLocalMaximumPoint(b1, b2, pt, rings, active_bounds);
        }
        else
        {
            addPoint(b1, active_bounds, pt, rings);
            addPoint(b2, active_bounds, pt, rings);
            swapSides(b1, b2);
            swapRings(b1, b2);
        }
    }
    else if (b1_contributing)
    {
        addPoint(b1, active_bounds, pt, rings);
        b2.last_point = pt;
        swapSides(b1, b2);
        swapRings(b1, b2);
    }
    else if (b2_contributing)
    {
        b1.last_point = pt;
        addPoint(b2, active_bounds, pt, rings);
        swapSides(b1, b2);
        swapRings(b1, b2);
    }
    else if (b1.poly_type != b2.poly_type)
    {
        addLocalMinimumPoint(b1, b2, active_bounds, pt, rings);
    }
    else if (b1.winding_count2 > 0 && b2.winding_count2 > 0)
    {
        addLocalMinimumPoint(b1, b2, active_bounds, pt, rings);
    }
}

bool boundsAdjacent(const IntersectNode & inode, Bound * next)
{
    return (next == inode.bound2) || (next == inode.bound1);
}

ActiveBoundIterator findFirstBound(ActiveBoundList & active_bounds, const IntersectNode & inode)
{
    return std::find_if(active_bounds.begin(), active_bounds.end(), [&inode](Bound * b) { return b == inode.bound1 || b == inode.bound2; });
}

void processIntersectList(IntersectList & intersects, RingManager & rings, ActiveBoundList & active_bounds)
{
    for (auto node_itr = intersects.begin(); node_itr != intersects.end(); ++node_itr)
    {
        auto b1 = findFirstBound(active_bounds, *node_itr);
        auto b2 = std::next(b1);
        if (!boundsAdjacent(*node_itr, *b2))
        {
            auto next_itr = std::next(node_itr);
            while (next_itr != intersects.end())
            {
                chargeWork(rings, active_bounds.size());
                auto n1 = findFirstBound(active_bounds, *next_itr);
                auto n2 = std::next(n1);
                if (boundsAdjacent(*next_itr, *n2))
                {
                    b1 = n1;
                    b2 = n2;
                    break;
                }
                ++next_itr;
            }
            if (next_itr == intersects.end())
                throwClipError("Could not properly correct intersection order.");
            std::iter_swap(node_itr, next_itr);
        }
        IntPoint pt = roundPoint(node_itr->pt);
        intersectBounds(*node_itr->bound1, *node_itr->bound2, pt, rings, active_bounds);
        std::iter_swap(b1, b2);
    }
}

void updateCurrentX(ActiveBoundList & active_bounds, Int64 top_y)
{
    size_t pos = 0;
    for (auto & bnd : active_bounds)
    {
        bnd->pos = pos++;
        bnd->current_x = getCurrentX(*bnd->current_edge, top_y);
    }
}

void processIntersections(Int64 top_y, ActiveBoundList & active_bounds, RingManager & rings)
{
    if (active_bounds.empty())
        return;
    updateCurrentX(active_bounds, top_y);
    IntersectList intersects;
    buildIntersectList(active_bounds, intersects, rings);

    /// Every intersection is looked up in the active bounds.
    chargeWork(rings, intersects.size() * active_bounds.size());
    if (intersects.empty())
        return;

    /// Restore the order of the active bounds.
    std::stable_sort(active_bounds.begin(), active_bounds.end(), [](Bound * b1, Bound * b2) { return b1->pos < b2->pos; });

    std::stable_sort(intersects.begin(), intersects.end(), [](const IntersectNode & a, const IntersectNode & b) { return intersectListSorter(a, b); });

    processIntersectList(intersects, rings, active_bounds);
}


/// Horizontal edges (process_horizontal.hpp).

ActiveBoundIterator processHorizontalLeftToRight(
    Int64 scanline_y, ActiveBoundIterator horz_bound, ActiveBoundList & active_bounds, RingManager & rings, ScanbeamList & scanbeam)
{
    auto horizontal_itr_behind = horz_bound;
    bool shifted = false;
    bool is_maxima_edge = isMaxima(**horz_bound, scanline_y);
    auto bound_max_pair = active_bounds.end();
    if (is_maxima_edge)
        bound_max_pair = getMaximaPair(horz_bound, active_bounds);

    auto hp_itr = rings.current_hp_itr;
    while (hp_itr != rings.hot_pixels.end()
           && (hp_itr->y > scanline_y || (hp_itr->y == scanline_y && hp_itr->x < (*horz_bound)->current_edge->bot.x)))
        ++hp_itr;
    chargeWork(rings, static_cast<size_t>(hp_itr - rings.current_hp_itr));

    auto bnd = std::next(horz_bound);

    while (bnd != active_bounds.end())
    {
        if (*bnd == nullptr)
        {
            ++bnd;
            continue;
        }
        /// Extra points in the horizontal edges wherever hot pixels touch them.
        while (hp_itr != rings.hot_pixels.end() && hp_itr->y == scanline_y && hp_itr->x < wround((*bnd)->current_x)
               && hp_itr->x < (*horz_bound)->current_edge->top.x)
        {
            if ((*horz_bound)->ring)
                addPointToRing(**horz_bound, *hp_itr, rings);
            ++hp_itr;
        }

        if (greaterThan((*bnd)->current_x, static_cast<Float64>((*horz_bound)->current_edge->top.x)))
            break;

        /// The end of an intermediate horizontal edge. Smaller dx are to the right of larger dx above the horizontal.
        if (wround((*bnd)->current_x) == (*horz_bound)->current_edge->top.x && (*horz_bound)->next_edge != (*horz_bound)->edges.end()
            && (*horz_bound)->current_edge->dx < (*horz_bound)->next_edge->dx)
            break;

        if ((*horz_bound)->ring)
            addPointToRing(**horz_bound, IntPoint{wround((*bnd)->current_x), scanline_y}, rings);

        if (is_maxima_edge && bnd == bound_max_pair)
        {
            if ((*horz_bound)->ring && (*bound_max_pair)->ring)
                addLocalMaximumPoint(**horz_bound, **bound_max_pair, (*horz_bound)->current_edge->top, rings, active_bounds);
            *bound_max_pair = nullptr;
            *horz_bound = nullptr;
            if (!shifted)
                ++horizontal_itr_behind;
            return horizontal_itr_behind;
        }

        intersectBounds(**horz_bound, **bnd, IntPoint{wround((*bnd)->current_x), scanline_y}, rings, active_bounds);
        std::iter_swap(horz_bound, bnd);
        horz_bound = bnd;
        ++bnd;
        shifted = true;
    }

    if ((*horz_bound)->ring)
    {
        while (hp_itr != rings.hot_pixels.end() && hp_itr->y == scanline_y && hp_itr->x < (*horz_bound)->current_edge->top.x)
        {
            addPointToRing(**horz_bound, *hp_itr, rings);
            ++hp_itr;
        }
    }

    if ((*horz_bound)->ring)
        addPointToRing(**horz_bound, (*horz_bound)->current_edge->top, rings);

    if ((*horz_bound)->next_edge != (*horz_bound)->edges.end())
        nextEdgeInBound(**horz_bound, scanbeam);
    else
        *horz_bound = nullptr;
    if (!shifted)
        ++horizontal_itr_behind;
    return horizontal_itr_behind;
}

ActiveBoundIterator processHorizontalRightToLeft(
    Int64 scanline_y, ActiveBoundIterator horz_bound_fwd, ActiveBoundList & active_bounds, RingManager & rings, ScanbeamList & scanbeam)
{
    auto next_bnd_itr = std::next(horz_bound_fwd);
    bool is_maxima_edge = isMaxima(**horz_bound_fwd, scanline_y);
    /// The reverse iterator to the maxima pair; `rend` (never reached in the loop) when there is none.
    auto bound_max_pair = active_bounds.rend();
    if (is_maxima_edge)
    {
        auto max_pair_fwd = getMaximaPair(horz_bound_fwd, active_bounds);
        if (max_pair_fwd != active_bounds.end())
            bound_max_pair = ActiveBoundReverseIterator(std::next(max_pair_fwd));
    }
    auto hp_itr_fwd = rings.current_hp_itr;
    while (hp_itr_fwd != rings.hot_pixels.end()
           && (hp_itr_fwd->y < scanline_y || (hp_itr_fwd->y == scanline_y && hp_itr_fwd->x < (*horz_bound_fwd)->current_edge->top.x)))
        ++hp_itr_fwd;
    chargeWork(rings, static_cast<size_t>(hp_itr_fwd - rings.current_hp_itr));
    auto hp_itr = HotPixelReverseIterator(hp_itr_fwd);

    auto bnd = ActiveBoundReverseIterator(horz_bound_fwd);
    auto horz_bound = std::prev(bnd);
    while (bnd != active_bounds.rend())
    {
        if (*bnd == nullptr)
        {
            ++bnd;
            continue;
        }
        /// Extra points in the horizontal edges wherever hot pixels touch them.
        while (hp_itr != rings.hot_pixels.rend() && hp_itr->y == scanline_y && hp_itr->x > wround((*bnd)->current_x)
               && hp_itr->x > (*horz_bound)->current_edge->top.x)
        {
            if ((*horz_bound)->ring)
                addPointToRing(**horz_bound, *hp_itr, rings);
            ++hp_itr;
        }

        if (lessThan((*bnd)->current_x, static_cast<Float64>((*horz_bound)->current_edge->top.x)))
            break;

        /// The end of an intermediate horizontal edge. Smaller dx are to the right of larger dx above the horizontal.
        if (wround((*bnd)->current_x) == (*horz_bound)->current_edge->top.x && (*horz_bound)->next_edge != (*horz_bound)->edges.end()
            && (*horz_bound)->current_edge->dx < (*horz_bound)->next_edge->dx)
            break;

        if ((*horz_bound)->ring)
            addPointToRing(**horz_bound, IntPoint{wround((*bnd)->current_x), scanline_y}, rings);

        if (is_maxima_edge && bnd == bound_max_pair)
        {
            if ((*horz_bound)->ring && (*bound_max_pair)->ring)
                addLocalMaximumPoint(**horz_bound, **bound_max_pair, (*horz_bound)->current_edge->top, rings, active_bounds);
            *bound_max_pair = nullptr;
            *horz_bound = nullptr;
            return next_bnd_itr;
        }

        intersectBounds(**bnd, **horz_bound, IntPoint{wround((*bnd)->current_x), scanline_y}, rings, active_bounds);
        std::iter_swap(horz_bound, bnd);
        horz_bound = bnd;
        ++bnd;
    }

    if ((*horz_bound)->ring)
    {
        while (hp_itr != rings.hot_pixels.rend() && hp_itr->y == scanline_y && hp_itr->x > (*horz_bound)->current_edge->top.x)
        {
            addPointToRing(**horz_bound, *hp_itr, rings);
            ++hp_itr;
        }
    }
    if ((*horz_bound)->ring)
        addPointToRing(**horz_bound, (*horz_bound)->current_edge->top, rings);

    if ((*horz_bound)->next_edge != (*horz_bound)->edges.end())
        nextEdgeInBound(**horz_bound, scanbeam);
    else
        *horz_bound = nullptr;
    return next_bnd_itr;
}

ActiveBoundIterator processHorizontal(
    Int64 scanline_y, ActiveBoundIterator horz_bound, ActiveBoundList & active_bounds, RingManager & rings, ScanbeamList & scanbeam)
{
    if ((*horz_bound)->current_edge->bot.x < (*horz_bound)->current_edge->top.x)
        return processHorizontalLeftToRight(scanline_y, horz_bound, active_bounds, rings, scanbeam);
    return processHorizontalRightToLeft(scanline_y, horz_bound, active_bounds, rings, scanbeam);
}

void processHorizontals(Int64 scanline_y, ActiveBoundList & active_bounds, RingManager & rings, ScanbeamList & scanbeam)
{
    for (auto bnd_itr = active_bounds.begin(); bnd_itr != active_bounds.end();)
    {
        if (*bnd_itr != nullptr && isHorizontal(*(*bnd_itr)->current_edge))
        {
            /// A horizontal edge goes through the active bounds.
            chargeWork(rings, active_bounds.size());
            bnd_itr = processHorizontal(scanline_y, bnd_itr, active_bounds, rings, scanbeam);
        }
        else
        {
            ++bnd_itr;
        }
    }
    active_bounds.erase(std::remove(active_bounds.begin(), active_bounds.end(), nullptr), active_bounds.end());
}


/// Maxima (process_maxima.hpp).

ActiveBoundIterator doMaxima(
    ActiveBoundIterator bnd, ActiveBoundIterator bnd_max_pair, RingManager & manager, ActiveBoundList & active_bounds)
{
    auto bnd_next = std::next(bnd);
    auto return_bnd = bnd;
    bool skipped = false;
    while (bnd_next != active_bounds.end() && bnd_next != bnd_max_pair)
    {
        if (*bnd_next == nullptr)
        {
            ++bnd_next;
            continue;
        }
        skipped = true;
        intersectBounds(**bnd, **bnd_next, (*bnd)->current_edge->top, manager, active_bounds);
        std::iter_swap(bnd, bnd_next);
        bnd = bnd_next;
        ++bnd_next;
    }

    if ((*bnd)->ring && (*bnd_max_pair)->ring)
        addLocalMaximumPoint(**bnd, **bnd_max_pair, (*bnd)->current_edge->top, manager, active_bounds);
    else if ((*bnd)->ring || (*bnd_max_pair)->ring)
        throwClipError("DoMaxima error");
    *bnd_max_pair = nullptr;
    *bnd = nullptr;
    if (!skipped)
        ++return_bnd;
    return return_bnd;
}

void processEdgesAtTopOfScanbeam(
    Int64 top_y,
    ActiveBoundList & active_bounds,
    ScanbeamList & scanbeam,
    const LocalMinimumPtrList & minima_sorted,
    LocalMinimumPtrIterator & current_lm,
    RingManager & manager)
{
    for (auto bnd = active_bounds.begin(); bnd != active_bounds.end();)
    {
        if (*bnd == nullptr)
        {
            ++bnd;
            continue;
        }
        /// 1. Maxima, as if they were bent horizontal edges, except maxima with horizontal edges.
        bool is_maxima_edge = isMaxima(**bnd, top_y);

        if (is_maxima_edge)
        {
            /// The pair is searched in the active bounds.
            chargeWork(manager, active_bounds.size());
            auto bnd_max_pair = getMaximaPair(bnd, active_bounds);
            /// wagyu dereferences the end when the pair is not found; it is always found.
            is_maxima_edge = bnd_max_pair != active_bounds.end() && !isHorizontal(*(*bnd_max_pair)->current_edge)
                && isMaxima(**bnd_max_pair, top_y);
            if (is_maxima_edge)
            {
                bnd = doMaxima(bnd, bnd_max_pair, manager, active_bounds);
                continue;
            }
        }

        /// 2. Promote horizontal edges.
        if (isIntermediate(**bnd, top_y) && isHorizontal(*(*bnd)->next_edge))
        {
            if ((*bnd)->ring)
                insertHotPixelsInPath(**bnd, (*bnd)->current_edge->top, manager, false);
            nextEdgeInBound(**bnd, scanbeam);
            if ((*bnd)->ring)
                addPointToRing(**bnd, (*bnd)->current_edge->bot, manager);
        }
        else
        {
            (*bnd)->current_x = getCurrentX(*(*bnd)->current_edge, top_y);
        }
        ++bnd;
    }
    active_bounds.erase(std::remove(active_bounds.begin(), active_bounds.end(), nullptr), active_bounds.end());

    insertHorizontalLocalMinimaIntoABL(top_y, minima_sorted, current_lm, active_bounds, manager, scanbeam);

    processHorizontals(top_y, active_bounds, manager, scanbeam);

    /// 4. Promote intermediate vertices.
    for (auto & bnd : active_bounds)
    {
        if (isIntermediate(*bnd, top_y))
        {
            if (bnd->ring)
                addPointToRing(*bnd, bnd->current_edge->top, manager);
            nextEdgeInBound(*bnd, scanbeam);
        }
    }
}

LocalMinimumPtrList sortMinima(LocalMinimumList & minima_list)
{
    LocalMinimumPtrList minima_sorted;
    minima_sorted.reserve(minima_list.size());
    for (auto & lm : minima_list)
        minima_sorted.push_back(&lm);
    std::stable_sort(minima_sorted.begin(), minima_sorted.end(), [](const LocalMinimum * a, const LocalMinimum * b) { return localMinimumSorter(a, b); });
    return minima_sorted;
}

void executeVatti(LocalMinimumList & minima_list, RingManager & manager)
{
    ActiveBoundList active_bounds;
    ScanbeamList scanbeam;
    Int64 scanline_y = std::numeric_limits<Int64>::max();

    LocalMinimumPtrList minima_sorted = sortMinima(minima_list);
    auto current_lm = minima_sorted.begin();

    setupScanbeam(minima_list, scanbeam);
    manager.current_hp_itr = manager.hot_pixels.begin();

    while (popFromScanbeam(scanline_y, scanbeam) || current_lm != minima_sorted.end())
    {
        chargeWork(manager, active_bounds.size() + 1);
        processIntersections(scanline_y, active_bounds, manager);

        updateCurrentHpItr(scanline_y, manager);

        /// First the bounds already in the active bound list; if it is empty, the local minima at this y that have
        /// a horizontal edge at the minimum.
        processEdgesAtTopOfScanbeam(scanline_y, active_bounds, scanbeam, minima_sorted, current_lm, manager);

        /// Then the local minima at this y.
        insertLocalMinimaIntoABL(scanline_y, minima_sorted, current_lm, active_bounds, manager, scanbeam);
    }
}


/// Hot pixels: the points where the result can have vertices (snap_rounding.hpp).

void processHotPixelIntersections(Int64 top_y, ActiveBoundList & active_bounds, RingManager & manager)
{
    if (active_bounds.empty())
        return;
    updateCurrentX(active_bounds, top_y);
    bubbleSort(active_bounds.begin(), active_bounds.end(), intersectionCompare, [&manager](Bound * b1, Bound * b2)
    {
        DoublePoint pt;
        if (!getEdgeIntersection(*b1->current_edge, *b2->current_edge, pt))
            throwClipError(lines_do_not_intersect_message);
        addToHotPixels(roundPoint(pt), manager);
    }, manager);
}

bool horizontalsAtTopScanbeam(Int64 top_y, ActiveBoundIterator & bnd_curr, ActiveBoundList & active_bounds, RingManager & manager)
{
    bool shifted = false;
    size_t steps = 0;
    auto & current_edge = (*bnd_curr)->current_edge;
    (*bnd_curr)->current_x = static_cast<Float64>(current_edge->top.x);
    if (current_edge->bot.x < current_edge->top.x)
    {
        /// Left to right.
        auto bnd_next = std::next(bnd_curr);
        while (bnd_next != active_bounds.end() && (*bnd_next == nullptr || (*bnd_next)->current_x < (*bnd_curr)->current_x))
        {
            if (*bnd_next != nullptr && (*bnd_next)->current_edge->top.y != top_y && (*bnd_next)->current_edge->bot.y != top_y)
                addToHotPixels(IntPoint{wround((*bnd_next)->current_x), top_y}, manager);
            std::iter_swap(bnd_curr, bnd_next);
            ++bnd_curr;
            ++bnd_next;
            ++steps;
            shifted = true;
        }
    }
    else
    {
        /// Right to left.
        if (bnd_curr != active_bounds.begin())
        {
            auto bnd_prev = std::prev(bnd_curr);
            while (bnd_curr != active_bounds.begin() && (*bnd_prev == nullptr || (*bnd_prev)->current_x > (*bnd_curr)->current_x))
            {
                if (*bnd_prev != nullptr && (*bnd_prev)->current_edge->top.y != top_y && (*bnd_prev)->current_edge->bot.y != top_y)
                    addToHotPixels(IntPoint{wround((*bnd_prev)->current_x), top_y}, manager);
                std::iter_swap(bnd_curr, bnd_prev);
                --bnd_curr;
                if (bnd_curr != active_bounds.begin())
                    --bnd_prev;
                ++steps;
            }
        }
    }
    chargeWork(manager, steps + 1);
    return shifted;
}

void processHotPixelEdgesAtTopOfScanbeam(Int64 top_y, ScanbeamList & scanbeam, ActiveBoundList & active_bounds, RingManager & manager)
{
    for (auto bnd = active_bounds.begin(); bnd != active_bounds.end();)
    {
        if (*bnd == nullptr)
        {
            ++bnd;
            continue;
        }
        Bound & current_bound = **bnd;
        auto bnd_curr = bnd;
        bool shifted = false;
        auto & current_edge = current_bound.current_edge;
        while (current_edge != current_bound.edges.end() && current_edge->top.y == top_y)
        {
            addToHotPixels(current_edge->top, manager);
            if (isHorizontal(*current_edge))
            {
                if (horizontalsAtTopScanbeam(top_y, bnd_curr, active_bounds, manager))
                    shifted = true;
            }
            nextEdgeInBound(current_bound, scanbeam);
        }
        if (current_edge == current_bound.edges.end())
            *bnd_curr = nullptr;
        if (!shifted)
            ++bnd;
    }
    active_bounds.erase(std::remove(active_bounds.begin(), active_bounds.end(), nullptr), active_bounds.end());
}

void insertLocalMinimaIntoABLHotPixel(
    Int64 top_y,
    LocalMinimumPtrList & minima_sorted,
    LocalMinimumPtrIterator & lm,
    ActiveBoundList & active_bounds,
    RingManager & manager,
    ScanbeamList & scanbeam)
{
    while (lm != minima_sorted.end() && (*lm)->y == top_y)
    {
        addToHotPixels((*lm)->left_bound.edges.front().bot, manager);
        auto & left_bound = (*lm)->left_bound;
        auto & right_bound = (*lm)->right_bound;
        left_bound.current_edge = left_bound.edges.begin();
        left_bound.next_edge = std::next(left_bound.current_edge);
        left_bound.current_x = static_cast<Float64>(left_bound.current_edge->bot.x);
        right_bound.current_edge = right_bound.edges.begin();
        right_bound.next_edge = std::next(right_bound.current_edge);
        right_bound.current_x = static_cast<Float64>(right_bound.current_edge->bot.x);
        chargeWork(manager, active_bounds.size() + 1);
        auto lb_abl_itr = insertBoundIntoABL(left_bound, right_bound, active_bounds);
        if (!isHorizontal(*(*lb_abl_itr)->current_edge))
            insertSortedScanbeam(scanbeam, (*lb_abl_itr)->current_edge->top.y);
        auto rb_abl_itr = std::next(lb_abl_itr);
        if (!isHorizontal(*(*rb_abl_itr)->current_edge))
            insertSortedScanbeam(scanbeam, (*rb_abl_itr)->current_edge->top.y);
        ++lm;
    }
}

void buildHotPixels(LocalMinimumList & minima_list, RingManager & manager)
{
    ActiveBoundList active_bounds;
    ScanbeamList scanbeam;
    Int64 scanline_y = std::numeric_limits<Int64>::max();

    LocalMinimumPtrList minima_sorted = sortMinima(minima_list);
    auto current_lm = minima_sorted.begin();

    setupScanbeam(minima_list, scanbeam);

    size_t reserve = 0;
    for (auto & lm : minima_list)
    {
        reserve += lm.left_bound.edges.size() + 2;
        reserve += lm.right_bound.edges.size() + 2;
    }
    manager.hot_pixels.reserve(reserve);

    while (popFromScanbeam(scanline_y, scanbeam) || current_lm != minima_sorted.end())
    {
        /// The bubble sort of the intersections makes a pass over the active bounds per intersection.
        const size_t hot_pixels_before = manager.hot_pixels.size();
        processHotPixelIntersections(scanline_y, active_bounds, manager);
        chargeWork(manager, (manager.hot_pixels.size() - hot_pixels_before + 1) * (active_bounds.size() + 1));

        insertLocalMinimaIntoABLHotPixel(scanline_y, minima_sorted, current_lm, active_bounds, manager, scanbeam);

        processHotPixelEdgesAtTopOfScanbeam(scanline_y, scanbeam, active_bounds, manager);
    }
    sortHotPixels(manager);
}


/// The result (build_result.hpp), with `reverse_output = false`.

void pushRingToPolygon(ClipRing * r, Ring & ring)
{
    ring.reserve(r->size() + 1);
    RingPoint * first_pt = r->points;
    RingPoint * pt_it = r->points;
    do
    {
        ring.emplace_back(static_cast<Float64>(pt_it->x), static_cast<Float64>(pt_it->y));
        pt_it = pt_it->prev;
    } while (pt_it != first_pt);
    ring.emplace_back(static_cast<Float64>(first_pt->x), static_cast<Float64>(first_pt->y));
}

/// For each ring of the list: a polygon with its children as holes, then the lists of children of each child, before the next ring.
void buildResult(MultiPolygon & solution, RingManager & manager)
{
    struct Frame
    {
        const RingVector * rings;
        size_t index;
        /// The rings of the list are exterior rings; otherwise they are holes and their children lists are processed.
        bool emit;
    };
    Vector<Frame> stack;
    stack.push_back({&manager.children, 0, true});
    while (!stack.empty())
    {
        Frame & frame = stack.back();
        if (frame.index == frame.rings->size())
        {
            stack.pop_back();
            continue;
        }
        ClipRing * r = (*frame.rings)[frame.index++];
        if (r == nullptr)
            continue;
        if (frame.emit)
        {
            Polygon & polygon = solution.emplace_back();
            pushRingToPolygon(r, polygon.outer);
            for (ClipRing * c : r->children)
            {
                if (c != nullptr)
                    pushRingToPolygon(c, polygon.inners.emplace_back());
            }
            stack.push_back({&r->children, 0, false});
        }
        else if (!r->children.empty())
        {
            stack.push_back({&r->children, 0, true});
        }
    }
}

}

}

void clipRingsByBox(Vector<Ring> rings, const Box & box, MultiPolygon & result, CancellationBudget * cancellation)
{
    using namespace ClipRingsDetail;

    result.clear();

    constexpr Float64 max_coordinate = 2147483648.0; /// 2^31
    constexpr Float64 max_span = 2147483648.0; /// 2^31

    Float64 min_x = box.min_corner.x;
    Float64 max_x = box.min_corner.x;
    Float64 min_y = box.min_corner.y;
    Float64 max_y = box.min_corner.y;
    auto check_point = [&](const Point & point)
    {
        for (Float64 value : {point.x, point.y})
        {
            if (!std::isfinite(value) || value != std::trunc(value) || std::fabs(value) > max_coordinate)
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Cannot clip polygons: the coordinate {} is not an integer of absolute value at most 2^31",
                    value);
        }
        min_x = std::min(min_x, point.x);
        max_x = std::max(max_x, point.x);
        min_y = std::min(min_y, point.y);
        max_y = std::max(max_y, point.y);
    };
    check_point(box.min_corner);
    check_point(box.max_corner);
    for (const Ring & ring : rings)
    {
        for (const Point & point : ring)
            check_point(point);
    }
    if (max_x - min_x > max_span || max_y - min_y > max_span)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot clip polygons: the coordinates span more than 2^31");

    LocalMinimumList minima_list;
    Vector<IntPoint> path;
    for (Ring & ring : rings)
    {
        if (cancellation)
            cancellation->chargeUnits(ring.size() + 1);
        path.clear();
        path.reserve(ring.size());
        for (const Point & point : ring)
            path.push_back(IntPoint{static_cast<Int64>(point.x), static_cast<Int64>(point.y)});
        addLinearRing(path, minima_list, PolygonType::Subject);
        /// The memory of the input is not kept during the clipping.
        ring = Ring();
    }
    rings = Vector<Ring>();

    const IntPoint lo{static_cast<Int64>(box.min_corner.x), static_cast<Int64>(box.min_corner.y)};
    const IntPoint hi{static_cast<Int64>(box.max_corner.x), static_cast<Int64>(box.max_corner.y)};
    path.assign({lo, IntPoint{hi.x, lo.y}, hi, IntPoint{lo.x, hi.y}, lo});
    addLinearRing(path, minima_list, PolygonType::Clip);
    path = Vector<IntPoint>();

    if (minima_list.empty())
        return;

    RingManager manager;
    manager.cancellation = cancellation;
    buildHotPixels(minima_list, manager);
    executeVatti(minima_list, manager);
    correctTopology(manager);
    buildResult(result, manager);
}

}

}
