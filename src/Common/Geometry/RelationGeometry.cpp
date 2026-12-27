#include <Common/Geometry/RelationGeometry.h>

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>

#include <algorithm>
#include <cmath>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace Geo::Relation::Detail
{

namespace
{

/// Counts how many times the segments of a ring cross the ray from a point in the direction of the positive `x`,
/// and notices if the point is on a segment (`RayCrossingCounter` of JTS, with the exact orientation).
struct RayCrossing
{
    Point point;
    UInt32 count = 0;
    bool on_segment = false;

    explicit RayCrossing(const Point & point_) : point(point_) {}

    void reset()
    {
        count = 0;
        on_segment = false;
    }

    void add(const Point & start, const Point & end)
    {
        /// The segment is to the left of the point.
        if (end.x < point.x && start.x < point.x)
            return;

        if (point == start)
        {
            on_segment = true;
            return;
        }

        /// A horizontal segment on the ray counts for nothing, unless the point is on it.
        if (end.y == point.y && start.y == point.y)
        {
            if (point.x >= std::min(start.x, end.x) && point.x <= std::max(start.x, end.x))
                on_segment = true;
            return;
        }

        /// The segment crosses the horizontal line of the point: a segment counts with its upper end excluded,
        /// so that a vertex on the ray is counted once.
        if ((end.y > point.y && start.y <= point.y) || (start.y > point.y && end.y <= point.y))
        {
            int side = sideExact(end, start, point);
            if (side == 0)
            {
                on_segment = true;
                return;
            }
            if (start.y < end.y)
                side = -side;
            if (side > 0)
                ++count;
        }
    }

    [[nodiscard]] int location() const
    {
        if (on_segment)
            return location_boundary;
        return (count & 1) ? location_interior : location_exterior;
    }
};

/// A geometry of so many points is scanned rather than searched in the index of its segments: it is faster.
constexpr size_t scan_limit = 32;

/// So many bounding boxes of polygons are compared with a point one by one rather than searched in an index.
constexpr size_t linear_polygons_limit = 8;

/// The location of a point relative to a ring as it is stored: it can have repeated points and can be not closed.
/// A ring of one point is that point.
int locateInRing(const Point & point, const Part & ring)
{
    const Point * data = ring.data;
    const size_t size = ring.size;
    if (size == 1)
        return point == data[0] ? location_boundary : location_exterior;

    RayCrossing crossing(point);
    for (size_t i = 1; i < size; ++i)
    {
        checkInterruptAtStep(i);
        crossing.add(data[i - 1], data[i]);
        if (crossing.on_segment)
            return location_boundary;
    }
    if (!(data[0] == data[size - 1]))
        crossing.add(data[size - 1], data[0]);
    return crossing.location();
}

/// The orientation of a ring, decided as `Orientation.isCCW` of JTS does: by the turn in the highest vertex
/// of the ring. For a ring that does not cross itself it is the sign of the area; for other rings it is whatever
/// this procedure gives, and the relation of an invalid polygon in PostGIS depends on it.
/// `ring` has `size` points, the last one equal to the first one, given by the accessor `at`.
template <typename At>
bool isCounterclockwise(size_t size, At && at)
{
    /// The number of points without the closing one.
    if (size < 4)
        return false;
    const size_t count = size - 1;

    /// The upper end of the highest segment that goes up.
    Point up_high = at(0);
    Float64 previous_y = up_high.y;
    Point up_low;
    size_t i_up_high = 0;
    for (size_t i = 1; i <= count; ++i)
    {
        checkInterruptAtStep(i);
        const Float64 y = at(i).y;
        if (y > previous_y && y >= up_high.y)
        {
            up_high = at(i);
            i_up_high = i;
            up_low = at(i - 1);
        }
        previous_y = y;
    }
    /// The ring is flat.
    if (i_up_high == 0)
        return false;

    /// The first point after it that is lower: the lower end of the segment that goes down.
    size_t i_down_low = i_up_high;
    for (size_t step = 0; step <= count; ++step)
    {
        checkInterruptAtStep(step);
        i_down_low = (i_down_low + 1) % count;
        if (i_down_low == i_up_high || at(i_down_low).y != up_high.y)
            break;
    }

    const Point down_low = at(i_down_low);
    const size_t i_down_high = i_down_low > 0 ? i_down_low - 1 : count - 1;
    const Point down_high = at(i_down_high);

    if (up_high == down_high)
    {
        /// The top is a single vertex: the turn in it decides, unless the ring goes back along itself.
        if (up_low == up_high || down_low == up_high || up_low == down_low)
            return false;
        return sideExact(up_low, up_high, down_low) > 0;
    }

    /// The top is a horizontal segment: its direction decides.
    return down_high.x - up_high.x < 0;
}

}


void RelationGeometry::init(const GeometryView & view, BoundaryNodeRule rule_, bool prepared_)
{
    rule = rule_;
    prepared = prepared_;
    type = view.type;
    dim = view.dimension == Dimension::Pointlike ? 0 : (view.dimension == Dimension::Linear ? 1 : 2);
    parts = view.parts;

    /// The extent of a polygon is the extent of its exterior ring. It is the same thing unless a hole sticks out
    /// of the exterior ring (the polygon is not valid): then PostGIS does not see what is outside, and neither do we.
    extent = Extent();
    point_count = 0;
    for (size_t part_index = 0; part_index < parts.size(); ++part_index)
    {
        checkInterrupt();
        const Part & part = parts[part_index];
        point_count += part.size;
        if (dim != 2 || part.starts_polygon || part_index == 0)
            forEachWithInterrupt(part.points(), [&](const Point & point) { extent.add(point); });
    }
    is_empty = point_count == 0;

    has_boundary = false;
    endpoints.clear();
    endpoint_degrees.clear();
    unique_points.clear();
    unique_points_ready.store(false, std::memory_order_relaxed);
    normalized_points.clear();
    strings.clear();
    strings_ready.store(false, std::memory_order_relaxed);
    tree.clear();
    tree_ready.store(false, std::memory_order_relaxed);
    index_requests.store(0, std::memory_order_relaxed);
    if (grid_decided.load(std::memory_order_relaxed))
    {
        grid_cells.clear();
        grid_polygons.clear();
        grid_polygon_corners.clear();
        grid_polygon_tree.clear();
        grid_ready.store(false, std::memory_order_relaxed);
        grid_decided.store(false, std::memory_order_relaxed);
    }
    grid_requests.store(0, std::memory_order_relaxed);

    dim_real = is_empty ? -1 : dim;
    if (dim == 1 && !is_empty)
    {
        /// Lines whose points all coincide are points for the relation.
        bool zero_length = true;
        for (const Part & part : parts)
        {
            checkInterrupt();
            for (size_t i = 1; i < part.size && zero_length; ++i)
            {
                checkInterruptAtStep(i);
                zero_length = part.data[i] == part.data[0];
            }
            if (!zero_length)
                break;
        }
        if (zero_length)
            dim_real = 0;

        buildEndpoints();
    }
}

template <typename Build>
void RelationGeometry::buildOnce(std::atomic<bool> & ready, Build && build) const
{
    if (ready.load(std::memory_order_acquire))
        return;

    /// Only a prepared geometry is used from several threads.
    if (!prepared)
    {
        build();
        ready.store(true, std::memory_order_relaxed);
        return;
    }

    std::lock_guard lock(build_mutex);
    if (ready.load(std::memory_order_relaxed))
        return;
    build();
    ready.store(true, std::memory_order_release);
}

bool RelationGeometry::inBoundary(UInt32 degree) const
{
    switch (rule)
    {
        case BoundaryNodeRule::Mod2: return degree % 2 == 1;
        case BoundaryNodeRule::Endpoint: return degree > 0;
        case BoundaryNodeRule::MultivalentEndpoint: return degree > 1;
        case BoundaryNodeRule::MonovalentEndpoint: return degree == 1;
    }
    return false;
}

void RelationGeometry::buildEndpoints()
{
    for (const Part & part : parts)
    {
        checkInterrupt();
        if (part.size == 0)
            continue;
        endpoints.push_back(part.data[0]);
        endpoints.push_back(part.data[part.size - 1]);
    }
    mergeSort(endpoints.data(), endpoints.data() + endpoints.size(), sort_buffer, lessXY);

    size_t count = 0;
    for (size_t i = 0; i < endpoints.size();)
    {
        checkInterrupt();
        size_t j = i + 1;
        while (j < endpoints.size() && endpoints[j] == endpoints[i])
            ++j;
        checkInterruptAfterPass(j - i);
        const UInt32 degree = static_cast<UInt32>(j - i);
        endpoints[count] = endpoints[i];
        endpoint_degrees.push_back(degree);
        has_boundary |= inBoundary(degree);
        ++count;
        i = j;
    }
    endpoints.resize(count);
}

bool RelationGeometry::isBoundaryPoint(const Point & point) const
{
    if (!has_boundary)
        return false;
    const auto it = std::lower_bound(endpoints.begin(), endpoints.end(), point, lessXY);
    if (it == endpoints.end() || !(*it == point))
        return false;
    return inBoundary(endpoint_degrees[static_cast<size_t>(it - endpoints.begin())]);
}

int RelationGeometry::locateCrossing(const Point & s0, const Point & s1, const Point & t0, const Point & t1) const
{
    if (dim == 2)
        return location_boundary;
    if (!has_boundary)
        return location_interior;

    /// The ends of lines that are inside the boxes of both segments.
    const Float64 low = std::max(std::min(s0.x, s1.x), std::min(t0.x, t1.x));
    const Float64 high = std::min(std::max(s0.x, s1.x), std::max(t0.x, t1.x));
    auto it = std::lower_bound(endpoints.begin(), endpoints.end(), low, [](const Point & endpoint, Float64 x) { return endpoint.x < x; });
    for (; it != endpoints.end() && it->x <= high; ++it)
    {
        checkInterrupt();
        if (!inBoundary(endpoint_degrees[static_cast<size_t>(it - endpoints.begin())]))
            continue;
        if (inSegmentBox(*it, s0, s1) && inSegmentBox(*it, t0, t1) && sideExact(s0, s1, *it) == 0 && sideExact(t0, t1, *it) == 0)
            return location_boundary;
    }
    return location_interior;
}

void RelationGeometry::buildUniquePoints() const
{
    unique_points.clear();
    if (dim == 0)
    {
        unique_points.reserve(point_count);
        for (const Part & part : parts)
        {
            checkInterrupt();
            appendWithInterrupt(unique_points, part.data, part.data + part.size);
        }
    }
    else
    {
        /// Lines of zero length: each is one point.
        for (const Part & part : parts)
        {
            checkInterrupt();
            if (part.size != 0)
                unique_points.push_back(part.data[0]);
        }
    }
    mergeSort(unique_points.data(), unique_points.data() + unique_points.size(), sort_buffer, lessXY);
    /// `std::unique` in blocks: tens of millions of points are a pass of tenths of a second.
    Point * const sorted = unique_points.data();
    size_t kept = 0;
    forEachIndexWithInterrupt(0, unique_points.size(), [&](size_t i)
    {
        if (kept == 0 || !(sorted[kept - 1] == sorted[i]))
        {
            sorted[kept] = sorted[i];
            ++kept;
        }
    });
    unique_points.resize(kept);
}

const Vector<Point> & RelationGeometry::uniquePoints() const
{
    buildOnce(unique_points_ready, [this] { buildUniquePoints(); });
    return unique_points;
}

void RelationGeometry::ensureStrings() const
{
    buildOnce(strings_ready, [this] { buildStrings(); });
}

void RelationGeometry::buildStrings() const
{
    normalized_points.clear();
    strings.clear();
    if (dim == 0)
        return;

    if (point_count + 2 * parts.size() >= std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many points in a geometry: {}", point_count);

    normalized_points.reserve(point_count + 2 * parts.size());
    const bool is_areal = dim == 2;

    UInt32 element = 0;
    Int32 ring = 0;
    for (size_t part_index = 0; part_index < parts.size(); ++part_index)
    {
        checkInterrupt();
        const Part & part = parts[part_index];
        if (!is_areal || part.starts_polygon || part_index == 0)
        {
            ++element;
            ring = 0;
        }
        else
            ++ring;

        if (part.size == 0)
            continue;

        const size_t begin = normalized_points.size();
        auto add = [&](const Point & point)
        {
            if (normalized_points.size() == begin || !(normalized_points.back() == point))
                normalized_points.push_back(point);
        };

        if (is_areal)
        {
            /// A ring that is not closed gets its closing point.
            const size_t size = part.size + (part.data[0] == part.data[part.size - 1] ? 0 : 1);
            auto at = [&](size_t i) -> const Point & { return i < part.size ? part.data[i] : part.data[0]; };

            /// Exterior rings are made clockwise, holes counterclockwise.
            const bool flip = (ring == 0) == isCounterclockwise(size, at);
            forEachIndexWithInterrupt(0, size, [&](size_t i) { add(at(flip ? size - 1 - i : i)); });
        }
        else
        {
            forEachWithInterrupt(part.points(), [&](const Point & point) { add(point); });
        }

        /// All points coincide: it is kept as a segment of zero length, which a point can be located on.
        if (normalized_points.size() - begin == 1)
            normalized_points.push_back(normalized_points.back());

        SegmentString string;
        string.begin = static_cast<UInt32>(begin);
        string.end = static_cast<UInt32>(normalized_points.size());
        string.element = element;
        string.ring = is_areal ? ring : -1;
        string.closed = normalized_points[begin] == normalized_points.back();
        strings.push_back(string);
    }
}

const SegmentTree & RelationGeometry::fullTree() const
{
    ensureStrings();
    buildOnce(tree_ready, [this]
    {
        tree.clear();
        tree.segments.reserve(normalized_points.size());
        for (const SegmentString & string : strings)
        {
            checkInterrupt();
            for (UInt32 i = string.begin; i + 1 < string.end; ++i)
            {
                checkInterruptAtStep(i);
                tree.segments.push_back(i);
            }
        }
        tree.build(normalized_points.data());
    });
    return tree;
}

bool RelationGeometry::isIndexWorthwhile(UInt32 weight) const
{
    /// Building the index takes about as long as six scans of all segments, and it is built when the scans made
    /// without it have taken as long: then a geometry that is asked a few times never pays for an index it does
    /// not need, and the one that is asked many times has lost the time of one build at most.
    /// The count need not be exact: if two threads count at once, the index is built one request later.
    static constexpr UInt32 scans_worth_the_index = 6;
    const UInt32 count = index_requests.load(std::memory_order_relaxed) + weight;
    index_requests.store(count, std::memory_order_relaxed);
    return count > scans_worth_the_index;
}

const SegmentTree & RelationGeometry::edgeTree(const Box & interaction, SegmentTree & storage) const
{
    ensureStrings();

    /// A geometry that is used for one evaluation is asked once, so only the segments that matter are indexed.
    /// A prepared geometry does the same the first few times it is asked, and then builds the index of all segments.
    if (tree_ready.load(std::memory_order_acquire) || (prepared && isIndexWorthwhile(2)))
        return fullTree();

    storage.clear();
    const Point * data = normalized_points.data();
    for (const SegmentString & string : strings)
    {
        checkInterrupt();
        for (UInt32 i = string.begin; i + 1 < string.end; ++i)
        {
            checkInterruptAtStep(i);
            if (boxesIntersect(segmentBox(data[i], data[i + 1]), interaction))
                storage.segments.push_back(i);
        }
    }
    storage.build(data);
    return storage;
}

bool RelationGeometry::useTree() const
{
    /// A scan of a few segments is faster than a search in the index.
    if (point_count <= scan_limit)
        return false;
    if (tree_ready.load(std::memory_order_acquire))
        return true;
    /// The index is not worth building for a few points: it takes as long as a few scans.
    return isIndexWorthwhile(1);
}

int RelationGeometry::locateWithoutGrid(const Point & point) const
{
    if (dim == 2)
    {
        /// A prepared area that has located many points builds its grid, and this point is the first one to use it.
        if (prepared && useGrid())
        {
            const int cell = gridCell(point);
            return cell != grid_mixed ? cell : locateInMixedCell(point);
        }
        return useTree() ? locateInAreaByTree(point) : locateInAreaByScan(point);
    }

    if (dim == 1)
    {
        if (isBoundaryPoint(point))
            return location_boundary;
        const bool on_lines = useTree() ? isOnLinesByTree(point) : isOnLinesByScan(point);
        return on_lines ? location_interior : location_exterior;
    }

    return isOneOfPoints(point) ? location_interior : location_exterior;
}

/// The polygons are taken in their order: the first one that has the point inside or on its boundary decides.
/// In a polygon, the exterior ring is asked first, then the holes in their order: a hole that has the point
/// on its boundary puts the point on the boundary, a hole that has it inside puts it outside the polygon.
/// (`SimplePointInAreaLocator` of JTS; for valid geometries the order does not matter.)
int RelationGeometry::locateInAreaByScan(const Point & point) const
{
    const size_t count = parts.size();
    size_t begin = 0;
    while (begin < count)
    {
        checkInterrupt();
        size_t end = begin + 1;
        while (end < count && !parts[end].starts_polygon)
            ++end;
        checkInterruptAfterPass(end - begin);

        const int location = locateInPolygonByScan(begin, end, point);
        if (location != location_exterior)
            return location;
        begin = end;
    }
    return location_exterior;
}

/// One polygon: the parts `[begin, end)`. If the point is outside it, the next polygons are to be asked.
int RelationGeometry::locateInPolygonByScan(size_t begin, size_t end, const Point & point) const
{
    if (parts[begin].size == 0)
        return location_exterior;

    const int location = locateInRing(point, parts[begin]);
    if (location != location_interior)
        return location;

    for (size_t i = begin + 1; i < end; ++i)
    {
        checkInterrupt();
        if (parts[i].size == 0)
            continue;
        const int hole_location = locateInRing(point, parts[i]);
        if (hole_location == location_boundary)
            return location_boundary;
        if (hole_location == location_interior)
            return location_exterior;
    }
    return location_interior;
}

bool RelationGeometry::useGrid() const
{
    if (grid_decided.load(std::memory_order_acquire))
        return grid_ready.load(std::memory_order_acquire);

    /// The count need not be exact: if two threads count at once, the grid is built a few points later.
    const UInt32 count = grid_requests.load(std::memory_order_relaxed) + 1;
    grid_requests.store(count, std::memory_order_relaxed);
    if (count <= locations_worth_the_grid)
        return false;

    /// What the grid is made of, and what is asked while it is made, is built under the same mutex, so before it.
    ensureStrings();
    if (point_count > scan_limit)
    {
        [[maybe_unused]] const SegmentTree & index = fullTree();
    }
    buildOnce(grid_decided, [this] { buildGrid(); });
    return grid_ready.load(std::memory_order_acquire);
}

/** The grid of a prepared area: see `grid_cells`.
  *
  * Every cell that has a point of a segment of a ring is marked as mixed. The location of a point that is not
  * on a ring depends only on which rings have the point inside, and it is the same for two points that can be
  * connected without crossing a ring, so it is the same in all points of a cell that is not mixed, and in all points
  * of the cells that are not mixed and share a side with it. It is asked once for a group of such cells, in the centre
  * of a cell, by the scan or by the index of segments: so it is what they would answer in every point of the cells,
  * for a valid area and for an invalid one alike. A point in a mixed cell is located by them when it comes.
  *
  * The number of cells is chosen by the total length of the segments, so that a few hundredths of the cells are mixed
  * unless the rings are very long. There is no grid if the bounding box is degenerate, or if a cell would be so small
  * that the rounding errors of the coordinates matter.
  */
void RelationGeometry::buildGrid() const
{
    const Point & low = extent.box.min_corner;
    const Point & high = extent.box.max_corner;
    const Float64 width = high.x - low.x;
    const Float64 height = high.y - low.y;
    if (extent.empty || !(width > 0 && height > 0) || !std::isfinite(width) || !std::isfinite(height))
        return;

    /// The lengths of the segments along the axes, in the sides of the bounding box: about `length * size` cells
    /// of the `size * size` ones have a segment. The points of the holes can be outside the bounding box (in a polygon
    /// that is not valid), so the largest coordinate is found among all points.
    const Point * data = normalized_points.data();
    Float64 length = 0;
    Float64 magnitude = 0;
    bool all_finite = true;
    for (const SegmentString & string : strings)
    {
        checkInterrupt();
        for (UInt32 i = string.begin; i < string.end; ++i)
        {
            checkInterruptAtStep(i);
            all_finite = all_finite && std::isfinite(data[i].x) && std::isfinite(data[i].y);
            magnitude = std::max({magnitude, std::abs(data[i].x), std::abs(data[i].y)});
            if (i + 1 < string.end)
                length += std::abs(data[i + 1].x - data[i].x) / width + std::abs(data[i + 1].y - data[i].y) / height;
        }
    }

    /// A coordinate that is not a number has no cell, and the bounding box can be finite with such points: it skips them.
    /// (The SQL functions do not pass such coordinates.)
    if (!all_finite)
        return;

    /// A point in a mixed cell costs a scan of a few segments, or a search in the index, which takes several times
    /// longer; a larger grid takes longer to build and more of the cache. By the measurements, a grid of 256 is enough
    /// for a small polygon, and an area with an index is better off with more cells. (The length is at least 4.)
    const bool is_scanned = point_count <= scan_limit;
    size_t size = 1024;
    if (is_scanned && length <= 8)
        size = 256;
    else if (length <= (is_scanned ? 20 : 5))
        size = 512;

    /// The cell of a point is found by a multiplication, and a long segment is cut in halves, whose ends are rounded,
    /// when its cells are marked: a cell must be much larger than the rounding errors of the coordinates.
    const Float64 smallest_cell = std::max(magnitude * 0x1p-40, 0x1p-1000);
    while (size >= 16 && !(width / static_cast<Float64>(size) > smallest_cell && height / static_cast<Float64>(size) > smallest_cell))
        size /= 2;
    if (size < 16)
        return;

    grid_size = size;
    grid_scale_x = static_cast<Float64>(size) / width;
    grid_scale_y = static_cast<Float64>(size) / height;

    /// A half of a segment is not farther than a rounding error of a coordinate from the points of the segment
    /// for every time that it was cut. The margin is larger than the errors of all cuts, and is much less than a cell.
    const Float64 margin_of_halves = magnitude * 0x1p-45;

    Vector<UInt8> cells(size * size, grid_unknown);
    for (const SegmentString & string : strings)
        for (UInt32 i = string.begin; i + 1 < string.end; ++i)
            markSegment(cells, data[i], data[i + 1], 0, margin_of_halves, 32);

    for (size_t row = 0; row < size; ++row)
    {
        checkInterrupt();
        UInt8 * row_cells = cells.data() + row * size;
        for (size_t column = 0; column < size;)
        {
            if (row_cells[column] != grid_unknown)
            {
                ++column;
                continue;
            }
            size_t end = column + 1;
            while (end < size && row_cells[end] == grid_unknown)
                ++end;

            /// The cells of the run have the location of a cell that is not mixed and is below one of them.
            UInt8 value = grid_unknown;
            if (row > 0)
            {
                for (size_t below = column; below < end && value == grid_unknown; ++below)
                {
                    const UInt8 neighbour = cells[(row - 1) * size + below];
                    if (neighbour != grid_mixed)
                        value = neighbour;
                }
            }

            if (value == grid_unknown)
            {
                /// Otherwise the centre of the first cell is asked. If the rounding has put it into another cell,
                /// the run is left to be mixed, which is always correct.
                const Point centre(
                    low.x + (static_cast<Float64>(column) + 0.5) / grid_scale_x, low.y + (static_cast<Float64>(row) + 0.5) / grid_scale_y);
                value = static_cast<UInt8>(grid_mixed);
                if (extent.contains(centre) && gridColumn(centre.x) == column && gridRow(centre.y) == row)
                    value = static_cast<UInt8>(point_count <= scan_limit ? locateInAreaByScan(centre) : locateInAreaByTree(centre));
            }

            for (size_t i = column; i < end; ++i)
                row_cells[i] = value;
            column = end;
        }
    }

    grid_cells.assign((size * size + 3) / 4, 0);
    for (size_t i = 0; i < size * size; ++i)
        grid_cells[i >> 2] |= static_cast<UInt8>(cells[i] << ((i & 3) * 2));

    /// The polygons, for the points in the mixed cells.
    grid_polygons.clear();
    grid_polygon_corners.clear();
    grid_polygon_tree.clear();
    for (size_t begin = 0; begin < parts.size();)
    {
        checkInterrupt();
        size_t end = begin + 1;
        while (end < parts.size() && !parts[end].starts_polygon)
            ++end;
        checkInterruptAfterPass(end - begin);

        if (parts[begin].size != 0)
        {
            AreaPolygon polygon;
            polygon.part_begin = begin;
            polygon.part_end = end;
            for (size_t i = begin; i < end; ++i)
                polygon.point_count += parts[i].size;

            Extent ring_extent;
            forEachWithInterrupt(parts[begin].points(), [&](const Point & point) { ring_extent.add(point); });

            grid_polygon_tree.segments.push_back(static_cast<UInt32>(grid_polygon_corners.size()));
            grid_polygon_corners.push_back(ring_extent.box.min_corner);
            grid_polygon_corners.push_back(ring_extent.box.max_corner);
            grid_polygons.push_back(polygon);
        }
        begin = end;
    }
    if (grid_polygons.size() > linear_polygons_limit)
        grid_polygon_tree.build(grid_polygon_corners.data());

    grid_ready.store(true, std::memory_order_release);
}

/// Marks the cells that the segment has points in. The cell of a coordinate does not decrease when the coordinate
/// grows, so the cells of the two ends bound the cells of all points of the segment. If they are a rectangle of several
/// rows and columns, the segment is cut in the middle, until a piece is in one row or in one column.
/// The middle point is rounded, so the pieces are taken with a margin.
void RelationGeometry::markSegment(
    Vector<UInt8> & cells, const Point & from, const Point & to, Float64 margin, Float64 margin_of_halves, size_t depth) const
{
    checkInterrupt();
    const Point & low = extent.box.min_corner;
    const Point & high = extent.box.max_corner;
    const Float64 min_x = std::min(from.x, to.x) - margin;
    const Float64 max_x = std::max(from.x, to.x) + margin;
    const Float64 min_y = std::min(from.y, to.y) - margin;
    const Float64 max_y = std::max(from.y, to.y) + margin;

    /// A segment of a hole that is outside the bounding box of the exterior rings: no point is located there.
    if (max_x < low.x || min_x > high.x || max_y < low.y || min_y > high.y)
        return;

    const size_t column_begin = min_x <= low.x ? 0 : gridColumn(min_x);
    const size_t column_end = max_x >= high.x ? grid_size - 1 : gridColumn(max_x);
    const size_t row_begin = min_y <= low.y ? 0 : gridRow(min_y);
    const size_t row_end = max_y >= high.y ? grid_size - 1 : gridRow(max_y);

    if (depth != 0 && column_begin != column_end && row_begin != row_end)
    {
        const Point middle(from.x / 2 + to.x / 2, from.y / 2 + to.y / 2);
        markSegment(cells, from, middle, margin_of_halves, margin_of_halves, depth - 1);
        markSegment(cells, middle, to, margin_of_halves, margin_of_halves, depth - 1);
        return;
    }

    for (size_t row = row_begin; row <= row_end; ++row)
        for (size_t column = column_begin; column <= column_end; ++column)
            cells[row * grid_size + column] = static_cast<UInt8>(grid_mixed);
}

/// A point in a cell that has segments: what the scan or the index of segments answers. If the polygons are many,
/// only the ones whose exterior rings have the point in their bounding boxes are asked, in their order: the other
/// ones have the point outside.
int RelationGeometry::locateInMixedCell(const Point & point) const
{
    if (point_count <= scan_limit)
        return locateInAreaByScan(point);
    if (grid_polygons.size() == 1)
        return locateInAreaByTree(point);

    int result = location_exterior;
    bool ask_index = false;
    auto ask = [&](size_t number)
    {
        const AreaPolygon & polygon = grid_polygons[number];
        if (polygon.point_count > scan_limit)
        {
            ask_index = true;
            return true;
        }
        const int location = locateInPolygonByScan(polygon.part_begin, polygon.part_end, point);
        if (location == location_exterior)
            return false;
        result = location;
        return true;
    };

    if (grid_polygons.size() <= linear_polygons_limit)
    {
        for (size_t number = 0; number < grid_polygons.size(); ++number)
        {
            const Point & low = grid_polygon_corners[2 * number];
            const Point & high = grid_polygon_corners[2 * number + 1];
            if (point.x >= low.x && point.x <= high.x && point.y >= low.y && point.y <= high.y && ask(number))
                break;
        }
    }
    else
        grid_polygon_tree.query(Box(point, point), [&](UInt32 corner) { return ask(corner / 2); });

    /// A large polygon can have the point: the index of the segments answers for all polygons at once.
    return ask_index ? locateInAreaByTree(point) : result;
}

/// The same answer from the index: the segments that the ray from the point can cross come in the order
/// of the rings, so the rings are finished one by one, and the rings that the ray does not reach have the point outside.
int RelationGeometry::locateInAreaByTree(const Point & point) const
{
    const SegmentTree & index = fullTree();
    const Point * data = normalized_points.data();
    const size_t no_string = strings.size();
    const Box ray(point, Point(std::numeric_limits<Float64>::infinity(), point.y));

    RayCrossing crossing(point);
    size_t current = no_string;
    /// The polygon whose exterior ring has the point inside, while no hole of it is known to have the point.
    UInt32 active = 0;
    int result = -1;

    /// Returns true if the answer is known.
    auto finish_ring = [&]
    {
        if (current == no_string)
            return false;
        const SegmentString & string = strings[current];
        const int location = crossing.location();
        if (string.ring == 0)
        {
            if (location == location_boundary)
            {
                result = location_boundary;
                return true;
            }
            if (location == location_interior)
                active = string.element;
        }
        else if (string.element == active)
        {
            if (location == location_boundary)
            {
                result = location_boundary;
                return true;
            }
            if (location == location_interior)
                active = 0;
        }
        return false;
    };

    index.query(ray, [&](UInt32 segment)
    {
        if (current == no_string || segment >= strings[current].end)
        {
            if (finish_ring())
                return true;

            const auto first = strings.begin() + (current == no_string ? 0 : current + 1);
            const auto it = std::upper_bound(
                first, strings.end(), segment, [](UInt32 value, const SegmentString & string) { return value < string.end; });
            const size_t next = static_cast<size_t>(it - strings.begin());

            /// All rings of the active polygon are behind: no hole has the point.
            if (active != 0 && strings[next].element != active)
            {
                result = location_interior;
                return true;
            }
            current = next;
            crossing.reset();
        }
        crossing.add(data[segment], data[segment + 1]);
        return false;
    });

    if (result >= 0)
        return result;
    if (finish_ring())
        return result;
    return active != 0 ? location_interior : location_exterior;
}

bool RelationGeometry::isOnLinesByScan(const Point & point) const
{
    for (const Part & part : parts)
    {
        checkInterrupt();
        if (part.size == 1 && part.data[0] == point)
            return true;
        for (size_t i = 1; i < part.size; ++i)
        {
            checkInterruptAtStep(i);
            if (isOnSegment(point, part.data[i - 1], part.data[i]))
                return true;
        }
    }
    return false;
}

bool RelationGeometry::isOnLinesByTree(const Point & point) const
{
    const SegmentTree & index = fullTree();
    const Point * data = normalized_points.data();
    return index.query(Box(point, point), [&](UInt32 segment) { return isOnSegment(point, data[segment], data[segment + 1]); });
}

bool RelationGeometry::isOneOfPoints(const Point & point) const
{
    if (point_count <= 16)
    {
        for (const Part & part : parts)
        {
            checkInterrupt();
            for (size_t i = 0; i < part.size; ++i)
                if (part.data[i] == point)
                    return true;
        }
        return false;
    }
    const Vector<Point> & sorted = uniquePoints();
    return std::binary_search(sorted.begin(), sorted.end(), point, lessXY);
}

const SegmentString & RelationGeometry::stringOf(UInt32 segment) const
{
    const auto it = std::upper_bound(
        strings.begin(), strings.end(), segment, [](UInt32 value, const SegmentString & string) { return value < string.end; });
    return *it;
}

bool RelationGeometry::isContainingSegment(UInt32 segment, const Point & node) const
{
    const Point * data = normalized_points.data();
    if (node == data[segment])
        return true;
    if (node == data[segment + 1])
    {
        const SegmentString & string = stringOf(segment);
        return !string.closed && segment + 2 == string.end;
    }
    return true;
}

NodeSection RelationGeometry::sectionAt(UInt32 segment, const Point & node, bool is_a) const
{
    const Point * data = normalized_points.data();
    const SegmentString & string = stringOf(segment);

    NodeSection section;
    section.element = string.element;
    section.ring = string.ring;
    section.is_a = is_a;
    section.is_area = dim == 2;
    section.in.from = node;
    section.out.from = node;

    /// The previous vertex: the start of the segment, or, if the node is the start, the vertex before it.
    if (!(data[segment] == node))
    {
        section.has_in = true;
        section.in.to = data[segment];
    }
    else if (segment > string.begin)
    {
        section.has_in = true;
        section.in.to = data[segment - 1];
    }
    else if (string.closed)
    {
        section.has_in = true;
        section.in.to = data[string.end - 2];
    }

    if (!(data[segment + 1] == node))
    {
        section.has_out = true;
        section.out.to = data[segment + 1];
    }
    else if (segment + 2 < string.end)
    {
        section.has_out = true;
        section.out.to = data[segment + 2];
    }
    else if (string.closed)
    {
        section.has_out = true;
        section.out.to = data[string.begin + 1];
    }

    return section;
}

NodeSection RelationGeometry::sectionThrough(UInt32 segment, bool is_a) const
{
    const Point * data = normalized_points.data();
    const SegmentString & string = stringOf(segment);

    NodeSection section;
    section.element = string.element;
    section.ring = string.ring;
    section.is_a = is_a;
    section.is_area = dim == 2;
    section.has_in = true;
    section.in.to = data[segment];
    section.in.from = data[segment + 1];
    section.has_out = true;
    section.out.to = data[segment + 1];
    section.out.from = data[segment];
    return section;
}

size_t RelationGeometry::allocatedBytes() const
{
    return sort_buffer.capacity() * sizeof(Point)
        + endpoints.capacity() * sizeof(Point) + endpoint_degrees.capacity() * sizeof(UInt32)
        + unique_points.capacity() * sizeof(Point) + normalized_points.capacity() * sizeof(Point)
        + strings.capacity() * sizeof(SegmentString) + tree.allocatedBytes()
        + grid_cells.capacity() + grid_polygons.capacity() * sizeof(AreaPolygon) + grid_polygon_corners.capacity() * sizeof(Point)
        + grid_polygon_tree.allocatedBytes();
}

}

}
