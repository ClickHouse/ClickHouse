#include <Common/Geometry/TopologyOverlay.h>

#include <Common/Exception.h>
#include <Common/Geometry/Collections.h>
#include <Common/Geometry/Editors.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/NodingIntersection.h>
#include <Common/Geometry/TopologyGraph.h>
#include <Common/Geometry/TopologyScaling.h>

#include <algorithm>
#include <cmath>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
}

namespace Geo
{

using namespace TopologyDetail;

namespace
{

constexpr Float64 infinity = std::numeric_limits<Float64>::infinity();

/// An envelope that can be empty (`Envelope` of JTS).
struct Extent
{
    Float64 min_x = infinity;
    Float64 min_y = infinity;
    Float64 max_x = -infinity;
    Float64 max_y = -infinity;

    [[nodiscard]] bool isNull() const { return !(min_x <= max_x); }

    void add(const Point & point)
    {
        min_x = std::min(min_x, point.x);
        min_y = std::min(min_y, point.y);
        max_x = std::max(max_x, point.x);
        max_y = std::max(max_y, point.y);
    }

    void add(PointsView points)
    {
        forEachWithInterrupt(points, [&](const Point & point) { add(point); });
    }

    [[nodiscard]] bool disjoint(const Extent & other) const
    {
        if (isNull() || other.isNull())
            return true;
        return other.min_x > max_x || other.max_x < min_x || other.min_y > max_y || other.max_y < min_y;
    }

    [[nodiscard]] bool covers(const Extent & other) const
    {
        if (isNull() || other.isNull())
            return false;
        return other.min_x >= min_x && other.max_x <= max_x && other.min_y >= min_y && other.max_y <= max_y;
    }

    [[nodiscard]] bool contains(const Point & point) const
    {
        return point.x >= min_x && point.x <= max_x && point.y >= min_y && point.y <= max_y;
    }

    /// The envelope of the segment intersects this one.
    [[nodiscard]] bool intersectsSegment(const Point & a, const Point & b) const
    {
        if (isNull())
            return false;
        return !(std::min(a.x, b.x) > max_x || std::max(a.x, b.x) < min_x || std::min(a.y, b.y) > max_y || std::max(a.y, b.y) < min_y);
    }

    void expandBy(Float64 distance)
    {
        if (isNull())
            return;
        min_x -= distance;
        min_y -= distance;
        max_x += distance;
        max_y += distance;
    }

    [[nodiscard]] Float64 width() const { return isNull() ? 0 : max_x - min_x; }
    [[nodiscard]] Float64 height() const { return isNull() ? 0 : max_y - min_y; }

    [[nodiscard]] Extent intersection(const Extent & other) const
    {
        Extent result;
        if (disjoint(other))
            return result;
        result.min_x = std::max(min_x, other.min_x);
        result.min_y = std::max(min_y, other.min_y);
        result.max_x = std::min(max_x, other.max_x);
        result.max_y = std::min(max_y, other.max_y);
        return result;
    }

    /// The largest absolute value of a coordinate.
    [[nodiscard]] Float64 magnitude() const
    {
        if (isNull())
            return 0;
        return std::max({std::abs(min_x), std::abs(max_x), std::abs(min_y), std::abs(max_y)});
    }
};

int dimensionNumber(const GeometryView & geometry)
{
    switch (geometry.dimension)
    {
        case Dimension::Pointlike: return 0;
        case Dimension::Linear: return 1;
        case Dimension::Areal: return 2;
    }
    return 2;
}

Extent extentOf(const GeometryView & geometry)
{
    Extent extent;
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        extent.add(part.points());
    }
    return extent;
}

/// Checks that the coordinates are finite numbers; returns the largest absolute value of them.
Float64 checkCoordinates(const GeometryView & geometry)
{
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        /// Without a branch at a point and with the bits of the two answers combined, not their truth:
        /// the pass is compiled with vector instructions then, and it is done for both arguments of every operation.
        UInt8 is_finite = 1;
        forEachWithInterrupt(part.points(), [&](const Point & point)
        {
            is_finite &= static_cast<UInt8>(std::isfinite(point.x)) & static_cast<UInt8>(std::isfinite(point.y));
        });
        if (!is_finite)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The coordinates of a geometry must be finite numbers");
    }
    return magnitudeOf(geometry);
}

/// The precision grid (see `NodingDetail::gridOfScale`) for a grid size as PostGIS takes it; zero if there is no grid.
Float64 scaleOfGrid(Float64 grid_size)
{
    if (std::isnan(grid_size))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The size of the precision grid must be a number");
    if (!(grid_size > 0))
        return 0;
    /// PostGIS makes the grid from the reciprocal of the size.
    const Float64 scale = 1.0 / grid_size;
    /// A grid finer than any number, or coarser than any number.
    if (!std::isfinite(scale))
        return 0;
    if (scale == 0 || !std::isfinite(1.0 / scale))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The size of the precision grid is too large: {}", grid_size);
    return NodingDetail::gridOfScale(scale);
}

bool lessPoint(const Point & a, const Point & b)
{
    return a.x < b.x || (a.x == b.x && a.y < b.y);
}

void sortAndDeduplicate(Vector<Point> & points)
{
    /// Equivalent points are equal.
    interruptibleSort(points.begin(), points.end(), lessPoint);
    points.erase(std::unique(points.begin(), points.end()), points.end());
    checkInterruptAfterPass(points.size());
}

void setEmpty(Geometry & result, int dimension)
{
    result.clear(dimension == 2 ? GeometryType::Polygon : (dimension == 1 ? GeometryType::LineString : GeometryType::Point));
}

/// A geometry as it is; only a ring becomes a polygon.
void assignAsIs(const GeometryView & geometry, Geometry & result)
{
    result.assign(geometry);
    result.ringToPolygon();
}

/// The same for an argument that can be a collection: the collection with its members.
void assignAsIs(const CollectionView & collection, GeometryOrCollection & result)
{
    if (!collection.is_collection)
    {
        assignAsIs(collection.members[0], result.startGeometry());
        return;
    }
    result.startCollection();
    for (const GeometryView & member : collection.members)
    {
        checkInterrupt();
        Geometry & copy = result.addMember(member.type);
        copy.assign(member);
        copy.ringToPolygon();
    }
}

/// The points, the lines or the polygons of a geometry as members of a collection, one by one.
void addElements(const GeometryView & geometry, GeometryOrCollection & result)
{
    switch (geometry.dimension)
    {
        case Dimension::Pointlike:
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                for (size_t i = 0; i < part.size; ++i)
                {
                    checkInterruptAtStep(i);
                    result.addMember(GeometryType::Point).add(part.data[i]);
                }
            }
            break;
        case Dimension::Linear:
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                if (part.size != 0)
                    result.addMember(GeometryType::LineString).add(part.points());
            }
            break;
        case Dimension::Areal:
        {
            /// The polygon that the rings are added to: it is in its place until the next member is added.
            Geometry * polygon = nullptr;
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                if (part.starts_polygon)
                    polygon = nullptr;
                if (part.size == 0)
                    continue;
                if (!polygon)
                    polygon = &result.addMember(GeometryType::Polygon);
                polygon->addPart(part.points());
            }
            break;
        }
    }
}

/// A collection that is not the multi-geometry of its members: it has a polygon, or members of different dimensions.
/// The operations take it as the union of its polygons, the union of its lines and its points.
bool isStructured(const CollectionView & collection)
{
    if (!collection.is_collection)
        return false;
    int dimension = -1;
    for (const GeometryView & member : collection.members)
    {
        checkInterrupt();
        if (isEmpty(member))
            continue;
        const int member_dimension = dimensionNumber(member);
        if (member_dimension == 2 || (dimension >= 0 && member_dimension != dimension))
            return true;
        dimension = member_dimension;
    }
    return false;
}

/// Sets a flag for the time of a call.
struct FlagScope
{
    bool & flag;
    bool previous;

    FlagScope(bool & flag_, bool value) : flag(flag_), previous(flag_) { flag = value; }
    ~FlagScope() { flag = previous; }

    FlagScope(const FlagScope &) = delete;
    FlagScope & operator=(const FlagScope &) = delete;
};

/// A collection as the three geometries that the operations on collections work with, by the dimension:
/// its distinct points, the union of its lines, the union of its polygons.
struct Classes
{
    Geometry geometries[3];
    Vector<Part> parts[3];
    GeometryView views[3];
    bool has[3] = {false, false, false};
    /// The highest dimension that it has.
    int dimension = -1;
};

/// A `MultiPoint` becomes a `Point` if it has one point and an empty `Point` if it has none.
void finishPoints(Geometry & result)
{
    if (result.points.size() <= 1)
        result.type = GeometryType::Point;
}

/// Appends the elements of a geometry to a multi-geometry of the same dimension.
void appendElements(const GeometryView & geometry, Geometry & result)
{
    switch (geometry.dimension)
    {
        case Dimension::Pointlike:
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                result.add(part.points());
            }
            break;
        case Dimension::Linear:
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                if (part.size != 0)
                    result.addPart(part.points());
            }
            break;
        case Dimension::Areal:
        {
            bool polygon_is_open = false;
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                if (part.starts_polygon && polygon_is_open)
                {
                    result.endPolygon();
                    polygon_is_open = false;
                }
                if (part.size == 0)
                    continue;
                result.addPart(part.points());
                polygon_is_open = true;
            }
            if (polygon_is_open)
                result.endPolygon();
            break;
        }
    }
}

int resultDimension(OperationCode operation, int dimension0, int dimension1)
{
    switch (operation)
    {
        case OperationIntersection: return std::min(dimension0, dimension1);
        case OperationUnion: return std::max(dimension0, dimension1);
        case OperationDifference: return dimension0;
        case OperationSymDifference: return std::max(dimension0, dimension1);
    }
    return -1;
}

/// Whether the first argument (otherwise the second one) is the result of an operation if one of the arguments is empty.
bool isFirstTheResultWithEmptyArgument(OperationCode operation, bool is_empty_a, bool is_empty_b)
{
    switch (operation)
    {
        case OperationIntersection: return !is_empty_b;
        case OperationUnion: return !is_empty_a;
        case OperationDifference: return true;
        case OperationSymDifference: return is_empty_b;
    }
    return true;
}

const char * operationName(OperationCode operation)
{
    switch (operation)
    {
        case OperationIntersection: return "intersection";
        case OperationUnion: return "union";
        case OperationDifference: return "difference";
        case OperationSymDifference: return "symmetric difference";
    }
    return "overlay";
}

/// The area of a ring by the shoelace formula; the sign is not used. The areas are computed exactly as JTS does it
/// (`Area.ofRing`, and the sums of `Polygon.getArea` and `GeometryCollection.getArea`): the check of the area
/// of a result compares numbers that can differ in the last bits (two nearly equal polygons), and it must decide
/// as the one of PostGIS does.
Float64 ringArea(PointsView ring)
{
    /// The closing point of a ring that is not closed is implied.
    const size_t size = ring.size();
    const size_t count = size != 0 && !(ring.front() == ring.back()) ? size + 1 : size;
    if (count < 3)
        return 0;
    auto point = [&](size_t i) -> const Point & { return ring[i == size ? 0 : i]; };
    const Float64 x0 = ring[0].x;
    /// The products are added in the order of the points.
    Float64 sum = 0;
    forEachIndexWithInterrupt(1, count - 1, [&](size_t i)
    {
        sum += (point(i).x - x0) * (point(i - 1).y - point(i + 1).y);
    });
    return std::abs(sum / 2);
}

/// The area of an areal geometry: the sum of the areas of the polygons, each the exterior ring minus the holes.
Float64 areaOf(const GeometryView & geometry)
{
    if (geometry.dimension != Dimension::Areal)
        return 0;
    Float64 area = 0;
    Float64 polygon_area = 0;
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        const Float64 ring_area = ringArea(part.points());
        if (part.starts_polygon)
        {
            area += polygon_area;
            polygon_area = ring_area;
        }
        else
            polygon_area -= ring_area;
    }
    return area + polygon_area;
}

Float64 areaOf(const Geometry & geometry)
{
    if (geometry.type != GeometryType::Polygon && geometry.type != GeometryType::MultiPolygon)
        return 0;
    Float64 area = 0;
    for (size_t polygon = 0; polygon < geometry.polygonCount(); ++polygon)
    {
        const size_t begin = geometry.polygonBegin(polygon);
        const size_t end = geometry.polygonEnd(polygon);
        Float64 polygon_area = 0;
        for (size_t ring = begin; ring < end; ++ring)
        {
            checkInterrupt();
            const Float64 ring_area = ringArea(geometry.part(ring));
            polygon_area += ring == begin ? ring_area : -ring_area;
        }
        area += polygon_area;
    }
    return area;
}

/// The heuristic of OverlayNG that finds a wrong result of a non-robust noding: the area of the result must be
/// in the bounds that follow from the areas of the arguments, with a wide tolerance.
/// The bound for the difference is the one of PostGIS (found by experiments with it): it is tighter than the one of
/// `OverlayUtil.isResultAreaConsistent` of JTS, and refuses a correct sliver of the difference of two nearly equal
/// polygons when the difference of their areas is below the precision of the areas; the snapping then removes the sliver.
bool isResultAreaConsistent(Float64 area_a, Float64 area_b, OperationCode operation, Float64 area_result)
{
    constexpr Float64 tolerance = 0.1;
    auto is_less = [](Float64 v1, Float64 v2) { return v1 <= v2 * (1 + tolerance); };
    auto is_greater = [](Float64 v1, Float64 v2) { return v1 >= v2 * (1 - tolerance); };
    switch (operation)
    {
        case OperationIntersection:
            return is_less(area_result, area_a) && is_less(area_result, area_b);
        case OperationDifference:
            return is_less(area_result, area_a) && is_greater(area_result, area_a - area_b);
        case OperationSymDifference:
            return is_less(area_result, area_a + area_b);
        case OperationUnion:
            return is_less(area_a, area_result) && is_less(area_b, area_result) && is_greater(area_result, area_a - area_b);
    }
    return true;
}

/// How an attempt of an overlay nodes the lines and what it checks.
struct Attempt
{
    NodingOptions noding;
    /// The precision model is the grid of `noding.scale`: the envelopes are compared on the grid,
    /// and the area of the result is not checked.
    bool is_fixed = false;
    /// Check the noding.
    bool validate = true;
};

Attempt floatingAttempt()
{
    return Attempt{};
}

Attempt snappingAttempt(Float64 tolerance, bool validate)
{
    Attempt attempt;
    attempt.noding.method = NodingMethod::Snapping;
    attempt.noding.tolerance = tolerance;
    attempt.validate = validate;
    return attempt;
}

Attempt fixedAttempt(Float64 scale)
{
    Attempt attempt;
    attempt.noding.method = NodingMethod::SnapRounding;
    attempt.noding.scale = scale;
    attempt.is_fixed = true;
    attempt.validate = false;
    return attempt;
}

/// A polygon for the cascaded union: a range of rings and its envelope.
struct PolygonItem
{
    size_t parts_begin = 0;
    size_t parts_end = 0;
    Extent extent;
};

}

struct OverlayEngine::Impl
{
    Noder noder;
    SegmentStrings strings;
    SegmentStrings noded;
    TopologyGraph graph;

    SegmentLocator locators[2];
    Vector<Point> closing_points[2];

    Vector<Point> ring_buffer;
    Vector<Point> clip_buffer;
    Vector<Point> clip_buffer_next;
    Vector<Point> section;

    Geometry result_lines;
    Geometry result_points;
    /// The result of the last attempt has parts of different dimensions.
    bool is_mixed = false;
    const char * failure = nullptr;

    /// The operations on collections ask for all parts of a result. Then the parts of the dimensions below the one
    /// of the result are left in `result_lines` and in `result_points`, and `is_mixed` tells that there are such.
    bool keep_mixed = false;
    /// The result is the arguments as they are, the first one and then the second one: the union of two geometries
    /// of different dimensions that are apart. It happens only with `keep_mixed`.
    bool is_in_argument_order = false;
    /// Geometries that are apart are processed as all the other ones.
    bool without_apart_shortcut = false;

    /// For the operations on collections.
    Classes classes[2];
    Vector<GeometryView> class_members;
    Vector<GeometryView> flat_views;
    Geometry merged[2];
    Vector<Part> merged_parts[2];
    Geometry stage;
    Geometry stage_next;
    Vector<Part> stage_parts;
    Vector<Part> other_parts;
    Vector<Part> element_parts;
    Geometry candidate_lines;
    Vector<Point> candidate_points;
    Geometry structured_areas;
    Geometry structured_lines;
    Geometry structured_points;

    /// What an argument of an operation on collections covers, for its points and the points of the other one:
    /// the lines and the rings of its members as they were given, the area of the union of its polygons, its points.
    SegmentLocator cover_lines[2];
    SegmentLocator cover_areas[2];
    Vector<Point> cover_closing_points[2];
    Vector<Point> cover_area_closing_points[2];
    Vector<Point> cover_points[2];
    Vector<Point> cover_line_points[2];
    bool cover_has_area[2] = {false, false};
    Vector<Point> final_points;

    Geometry snapped[2];
    Vector<Part> snapped_parts[2];

    Geometry prepared;
    Vector<Part> prepared_parts;
    Vector<Point> point_set[2];

    /// For the union of many geometries.
    Vector<Part> line_parts;
    Vector<Part> polygon_parts;
    Vector<PolygonItem> polygon_items;
    Vector<UInt32> tree_order;
    Vector<Box> tree_boxes;
    Geometry union_lines;
    Geometry union_polygons;
    Geometry union_both;
    Vector<Part> union_parts[2];

    SegmentStrings curves;

    /// The arguments with coordinates of extreme magnitudes, moved to the usual ones (`TopologyScaling.h`).
    ShiftedGeometries shifted;
    SegmentStrings shifted_curves;

    /// Reading of the geometries (`EdgeNodingBuilder`, `RingClipper`, `LineLimiter` of JTS).
    void addEdges(const GeometryView & geometry, int index, const Extent * clip);
    void addRing(PointsView ring, bool is_hole, int index, const Extent * clip);
    void addLine(PointsView line, int index, const Extent * clip);
    void clipRing(PointsView ring, const Extent & box);
    void limitLine(PointsView line, const Extent & box, UInt32 tag);
    void setLocator(int index, const GeometryView & geometry);
    static void fillLocator(SegmentLocator & locator, Vector<Point> & closing, const GeometryView & geometry);
    void setCoverage(int index, const CollectionView & collection, const Classes & classes_of_collection);
    bool isCovered(int index, const Point & point, bool with_points);

    bool edgeOverlay(
        const GeometryView & a, const GeometryView * b, OperationCode operation, const Attempt & attempt, bool area_only,
        Geometry & result);
    bool extractResult(OperationCode operation, const OverlayInput & input, bool area_only, Geometry & result);
    void edgeOverlayRobust(const GeometryView & a, const GeometryView * b, OperationCode operation, Geometry & result);
    void edgeOverlayWithPrecision(
        const GeometryView & a, const GeometryView * b, OperationCode operation, Float64 scale, bool area_only, Geometry & result);

    void overlayPoints(const GeometryView & a, const GeometryView & b, OperationCode operation, Float64 scale, Geometry & result);
    void overlayMixedPoints(const GeometryView & a, const GeometryView & b, OperationCode operation, Float64 scale, Geometry & result);
    void overlay(const GeometryView & a, const GeometryView & b, OperationCode operation, Float64 scale, Geometry & result);

    void unionAll(std::span<const GeometryView> geometries, Float64 scale, bool allow_mixed, Geometry & result);
    void unionAllOfAnyMagnitude(std::span<const GeometryView> geometries, Float64 grid_size, Geometry & result);

    void classify(const CollectionView & collection, Float64 scale, Classes & result);
    void takeParts(Geometry & highest);
    void addCandidatePoints(const GeometryView & points, Float64 scale);
    void subtractOther(const Classes & from, const Classes & other, Float64 scale, bool with_points);
    void overlayStructured(
        const CollectionView & a, const CollectionView & b, OperationCode operation, Float64 scale, GeometryOrCollection & result);
    void overlayOfCollections(
        const CollectionView & a, const CollectionView & b, OperationCode operation, Float64 scale, GeometryOrCollection & result);
    void unionAllOfCollections(std::span<const GeometryView> members, Float64 scale, GeometryOrCollection & result);
    void assemble(std::initializer_list<Geometry *> parts, int empty_dimension, GeometryOrCollection & result);
    void cascadedUnion(Float64 scale, Geometry & result);
    void unionRange(size_t begin, size_t end, Float64 scale, Geometry & result);

    bool windingAttempt(const SegmentStrings & input, WindingRuleCode rule, const Attempt & attempt, Geometry & result);
    void polygonsByWinding(const SegmentStrings & input, WindingRuleCode rule, Geometry & result);
};

void OverlayEngine::Impl::clipRing(PointsView ring, const Extent & box)
{
    /// The ring is cut by the four sides of the box in turn (the algorithm of Sutherland and Hodgman).
    /// The result is in `clip_buffer`; the parts of the ring outside of the box become pieces of the border of the box.
    clip_buffer.clear();
    clip_buffer.reserve(ring.size());
    appendWithInterrupt(clip_buffer, ring.data(), ring.data() + ring.size());
    for (int side = 0; side < 4; ++side)
    {
        auto is_inside = [&](const Point & point)
        {
            switch (side)
            {
                case 0: return point.y > box.min_y;
                case 1: return point.x < box.max_x;
                case 2: return point.y < box.max_y;
                default: return point.x > box.min_x;
            }
        };
        auto intersection = [&](const Point & a, const Point & b)
        {
            auto at_y = [&](Float64 y)
            {
                const Float64 slope = (b.x - a.x) / (b.y - a.y);
                return a.x + (y - a.y) * slope;
            };
            auto at_x = [&](Float64 x)
            {
                const Float64 slope = (b.y - a.y) / (b.x - a.x);
                return a.y + (x - a.x) * slope;
            };
            switch (side)
            {
                case 0: return Point(at_y(box.min_y), box.min_y);
                case 1: return Point(box.max_x, at_x(box.max_x));
                case 2: return Point(at_y(box.max_y), box.max_y);
                default: return Point(box.min_x, at_x(box.min_x));
            }
        };
        auto add = [&](const Point & point)
        {
            if (clip_buffer_next.empty() || !(clip_buffer_next.back() == point))
                clip_buffer_next.push_back(point);
        };

        clip_buffer_next.clear();
        Point previous = clip_buffer.back();
        for (size_t i = 0; i < clip_buffer.size(); ++i)
        {
            checkInterruptAtStep(i);
            const Point & point = clip_buffer[i];
            if (is_inside(point))
            {
                if (!is_inside(previous))
                    add(intersection(previous, point));
                add(point);
            }
            else if (is_inside(previous))
                add(intersection(previous, point));
            previous = point;
        }
        if (side == 3 && !clip_buffer_next.empty() && !(clip_buffer_next.front() == clip_buffer_next.back()))
            clip_buffer_next.push_back(clip_buffer_next.front());

        clip_buffer.swap(clip_buffer_next);
        if (clip_buffer.empty())
            return;
    }
}

void OverlayEngine::Impl::limitLine(PointsView line, const Extent & box, UInt32 tag)
{
    /// The parts of the line that are far from the box are dropped: what is kept is the points in the box,
    /// one point before and after them, and the segments whose envelopes meet the box.
    bool is_section_open = false;
    bool has_last_outside = false;
    Point last_outside;
    section.clear();

    auto add = [&](const Point & point)
    {
        if (section.empty() || !(section.back() == point))
            section.push_back(point);
    };
    auto start_section = [&]()
    {
        is_section_open = true;
        if (has_last_outside)
        {
            add(last_outside);
            has_last_outside = false;
        }
    };
    auto finish_section = [&]()
    {
        if (!is_section_open)
            return;
        if (has_last_outside)
        {
            add(last_outside);
            has_last_outside = false;
        }
        strings.add(section, tag);
        section.clear();
        is_section_open = false;
    };

    for (size_t i = 0; i < line.size(); ++i)
    {
        checkInterruptAtStep(i);
        const Point & point = line[i];
        if (box.contains(point))
        {
            start_section();
            add(point);
            continue;
        }

        const bool segment_intersects = has_last_outside ? box.intersectsSegment(last_outside, point) : is_section_open;
        if (!segment_intersects)
            finish_section();
        else
        {
            start_section();
            add(point);
        }
        last_outside = point;
        has_last_outside = true;
    }
    finish_section();
}

void OverlayEngine::Impl::addRing(PointsView ring, bool is_hole, int index, const Extent * clip)
{
    if (ring.empty())
        return;

    Extent extent;
    extent.add(ring);
    if (clip && clip->disjoint(extent))
        return;

    /// A ring that is not closed gets its closing point.
    if (!(ring.front() == ring.back()))
    {
        ring_buffer.clear();
        ring_buffer.reserve(ring.size() + 1);
        appendWithInterrupt(ring_buffer, ring.data(), ring.data() + ring.size());
        ring_buffer.push_back(ring.front());
        ring = PointsView(ring_buffer.data(), ring_buffer.size());
    }

    /// The area is on the right of a clockwise exterior ring and of a counterclockwise hole.
    const bool is_counterclockwise = isCounterClockwise(ring);
    const bool is_oriented = is_hole ? is_counterclockwise : !is_counterclockwise;
    const UInt32 tag = EdgeSource::ring(index, is_hole, is_oriented);

    if (!clip || clip->covers(extent))
    {
        strings.add(ring, tag);
        return;
    }
    clipRing(ring, *clip);
    strings.add(PointsView(clip_buffer.data(), clip_buffer.size()), tag);
}

void OverlayEngine::Impl::addLine(PointsView line, int index, const Extent * clip)
{
    if (line.empty())
        return;
    const UInt32 tag = EdgeSource::line(index);
    if (clip)
    {
        Extent extent;
        extent.add(line);
        if (clip->disjoint(extent))
            return;
        constexpr size_t min_points_to_limit = 20;
        if (line.size() > min_points_to_limit && !clip->covers(extent))
        {
            limitLine(line, *clip, tag);
            return;
        }
    }
    strings.add(line, tag);
}

void OverlayEngine::Impl::addEdges(const GeometryView & geometry, int index, const Extent * clip)
{
    if (isEmpty(geometry))
        return;
    if (clip && clip->disjoint(extentOf(geometry)))
        return;

    if (geometry.dimension == Dimension::Areal)
    {
        for (const Part & part : geometry.parts)
        {
            checkInterrupt(part.size);
            addRing(part.points(), !part.starts_polygon, index, clip);
        }
    }
    else if (geometry.dimension == Dimension::Linear)
    {
        for (const Part & part : geometry.parts)
        {
            checkInterrupt(part.size);
            addLine(part.points(), index, clip);
        }
    }
}

void OverlayEngine::Impl::setLocator(int index, const GeometryView & geometry)
{
    fillLocator(locators[index], closing_points[index], geometry);
}

void OverlayEngine::Impl::fillLocator(SegmentLocator & locator, Vector<Point> & closing, const GeometryView & geometry)
{
    locator.clear();
    closing.clear();
    if (geometry.dimension == Dimension::Pointlike)
        return;

    /// The closing segments of the rings that are not closed. The memory is reserved first: the locator keeps
    /// pointers to the points.
    auto is_open_ring = [&](const Part & part)
    {
        return geometry.dimension == Dimension::Areal && part.size > 1 && !(part.data[0] == part.data[part.size - 1]);
    };
    size_t open_rings = 0;
    for (const Part & part : geometry.parts)
        open_rings += is_open_ring(part);
    checkInterruptAfterPass(geometry.parts.size());
    closing.reserve(2 * open_rings);

    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        locator.add(part.points());
        if (is_open_ring(part))
        {
            closing.push_back(part.data[part.size - 1]);
            closing.push_back(part.data[0]);
            locator.add(PointsView(closing.data() + closing.size() - 2, 2));
        }
    }
}

bool OverlayEngine::Impl::extractResult(OperationCode operation, const OverlayInput & input, bool area_only, Geometry & result)
{
    is_mixed = false;
    result.clear(GeometryType::MultiPolygon);
    if (!graph.buildPolygons(result))
    {
        failure = graph.failure;
        return false;
    }
    const bool has_area = !result.polygon_ends.empty();

    result_lines.clear(GeometryType::MultiLineString);
    result_points.clear(GeometryType::MultiPoint);
    if (!area_only)
    {
        /// Only the parts of the highest dimension of an intersection are of interest. The boundaries that have
        /// collapsed into lines are in the result, as in PostGIS, only if there is no area in it; in the union
        /// of a geometry with itself they never are.
        /// If all parts are asked for (`keep_mixed`), it is OverlayNG as it is: the lines and the points
        /// of an intersection next to its area, and the lines that an area has collapsed into next to the rest.
        const bool allow_lines = keep_mixed || !has_area || operation == OperationSymDifference || operation == OperationUnion;
        const bool allow_collapse = (keep_mixed || !has_area) && input.dimension[1] >= 0;
        if (allow_lines)
            graph.buildLines(input, operation, has_area, allow_collapse, result_lines);
        const bool has_components = has_area || !result_lines.part_ends.empty();
        if (operation == OperationIntersection && (keep_mixed || !has_components))
            graph.buildIntersectionPoints(result_points);
    }

    const bool has_lines = !result_lines.part_ends.empty();
    const bool has_points = !result_points.points.empty();
    if (!has_area && !has_lines && !has_points)
    {
        setEmpty(result, resultDimension(operation, input.dimension[0], input.dimension[1]));
        return true;
    }

    if (has_area)
    {
        is_mixed = has_lines || has_points;
    }
    else if (has_lines)
    {
        std::swap(result, result_lines);
        result_lines.clear(GeometryType::MultiLineString);
        is_mixed = has_points;
    }
    else
        std::swap(result, result_points);
    result.unwrapSingle();
    return true;
}

bool OverlayEngine::Impl::edgeOverlay(
    const GeometryView & a, const GeometryView * b, OperationCode operation, const Attempt & attempt, bool area_only, Geometry & result)
{
    failure = nullptr;
    is_mixed = false;

    OverlayInput input;
    input.dimension[0] = dimensionNumber(a);
    input.dimension[1] = b ? dimensionNumber(*b) : -1;
    const bool is_empty_a = isEmpty(a);
    const bool is_empty_b = !b || isEmpty(*b);

    const Extent extent_a = extentOf(a);
    const Extent extent_b = b ? extentOf(*b) : Extent();
    const Float64 scale = attempt.noding.scale;

    /// The results that are known to be empty (`OverlayUtil.isEmptyResult`).
    bool is_empty_result = false;
    switch (operation)
    {
        case OperationIntersection:
            if (is_empty_a || is_empty_b)
                is_empty_result = true;
            else if (!attempt.is_fixed)
                is_empty_result = extent_a.disjoint(extent_b);
            else
                is_empty_result = NodingDetail::roundToGrid(extent_b.min_x, scale) > NodingDetail::roundToGrid(extent_a.max_x, scale)
                    || NodingDetail::roundToGrid(extent_b.max_x, scale) < NodingDetail::roundToGrid(extent_a.min_x, scale)
                    || NodingDetail::roundToGrid(extent_b.min_y, scale) > NodingDetail::roundToGrid(extent_a.max_y, scale)
                    || NodingDetail::roundToGrid(extent_b.max_y, scale) < NodingDetail::roundToGrid(extent_a.min_y, scale);
            break;
        case OperationDifference:
            is_empty_result = is_empty_a;
            break;
        case OperationUnion:
        case OperationSymDifference:
            is_empty_result = is_empty_a && is_empty_b;
            break;
    }
    if (is_empty_result)
    {
        setEmpty(result, resultDimension(operation, input.dimension[0], input.dimension[1]));
        return true;
    }

    /// The linework far from where the result can be is cut off (`OverlayUtil.clippingEnvelope`): the result of
    /// an intersection is in the envelopes of both geometries, and the one of a difference in the envelope of the first.
    /// The envelope is widened so that the cutting does not change the result.
    Extent clip;
    bool has_clip = false;
    if (b && (operation == OperationIntersection || operation == OperationDifference))
    {
        auto safe_extent = [&](Extent extent)
        {
            Float64 distance = 0;
            if (!attempt.is_fixed)
            {
                Float64 min_size = std::min(extent.height(), extent.width());
                if (min_size <= 0)
                    min_size = std::max(extent.height(), extent.width());
                distance = 0.1 * min_size;
            }
            else
                distance = 3 * NodingDetail::gridCellSize(scale);
            extent.expandBy(distance);
            return extent;
        };

        Extent target = safe_extent(extent_a);
        if (operation == OperationIntersection)
            target = target.intersection(safe_extent(extent_b));

        /// The segments of the rings that meet the envelope are kept whole (`RobustClipEnvelopeComputer`).
        clip = target;
        for (const GeometryView * geometry : {&a, b})
        {
            if (geometry->dimension != Dimension::Areal)
                continue;
            for (const Part & part : geometry->parts)
            {
                checkInterrupt();
                for (size_t i = 1; i < part.size; ++i)
                {
                    checkInterruptAtStep(i);
                    if (target.intersectsSegment(part.data[i - 1], part.data[i]))
                    {
                        clip.add(part.data[i - 1]);
                        clip.add(part.data[i]);
                    }
                }
            }
        }
        clip = safe_extent(clip);
        has_clip = true;
    }

    strings.clear();
    addEdges(a, 0, has_clip ? &clip : nullptr);
    if (b)
        addEdges(*b, 1, has_clip ? &clip : nullptr);

    noder.node(strings, attempt.noding, noded);
    if (attempt.validate && !noder.isNoded(noded))
    {
        failure = "found non-noded intersection";
        return false;
    }

    /// The steps after the noding are about linear in the number of the points of the noded lines, and an overlay
    /// is one step of many for a union of many polygons: the query is looked at between the steps.
    const size_t noded_size = noded.points.size();
    checkInterrupt(noded_size);

    bool has_edges[2];
    if (!graph.buildOverlayEdges(noded, has_edges))
    {
        failure = graph.failure;
        return false;
    }
    checkInterrupt(noded_size);

    for (int index = 0; index < 2; ++index)
    {
        input.is_collapsed[index] = !has_edges[index];
        input.locator[index] = &locators[index];
    }
    setLocator(0, a);
    if (b)
        setLocator(1, *b);
    else
        locators[1].clear();

    if (!graph.labelOverlay(input))
    {
        failure = graph.failure;
        return false;
    }
    checkInterrupt(noded_size);
    graph.markResultArea(operation);

    if (!extractResult(operation, input, area_only, result))
        return false;
    checkInterrupt(noded_size);

    if (!attempt.is_fixed && b && (result.type == GeometryType::Polygon || result.type == GeometryType::MultiPolygon)
        && !isResultAreaConsistent(areaOf(a), areaOf(*b), operation, areaOf(result)))
    {
        failure = "Result area inconsistent with overlay operation";
        return false;
    }
    return true;
}

void OverlayEngine::Impl::edgeOverlayRobust(const GeometryView & a, const GeometryView * b, OperationCode operation, Geometry & result)
{
    if (edgeOverlay(a, b, operation, floatingAttempt(), false, result))
        return;
    const char * first_failure = failure;

    /// The snapping noder, with a tolerance that starts far below the precision of the coordinates.
    Extent extent = extentOf(a);
    if (b)
    {
        for (const Part & part : b->parts)
        {
            checkInterrupt();
            extent.add(part.points());
        }
    }
    const Float64 magnitude = extent.magnitude();

    constexpr int snap_tries = 5;
    Float64 tolerance = magnitude / 1e12;
    for (int i = 0; i < snap_tries && tolerance > 0 && std::isfinite(tolerance); ++i)
    {
        /// The noding of the snapping is not checked, as in PostGIS (`OverlayNGRobust` of JTS): lines that are
        /// nearer to each other than the tolerance are taken as noded, and only a graph that cannot be built
        /// or a wrong area of the result makes the attempt fail.
        const Attempt attempt = snappingAttempt(tolerance, false);
        if (edgeOverlay(a, b, operation, attempt, false, result))
            return;

        /// The same with the geometries snapped to themselves first.
        if (b && edgeOverlay(a, nullptr, OperationUnion, attempt, false, snapped[0])
            && edgeOverlay(*b, nullptr, OperationUnion, attempt, false, snapped[1]))
        {
            const GeometryView view_a = snapped[0].view(snapped_parts[0]);
            const GeometryView view_b = snapped[1].view(snapped_parts[1]);
            if (edgeOverlay(view_a, &view_b, operation, attempt, false, result))
                return;
        }
        tolerance *= 10;
    }

    /// The snap-rounding on a grid that keeps as many digits as the coordinates can have.
    if (edgeOverlay(a, b, operation, fixedAttempt(safeGridScale(magnitude)), false, result))
        return;

    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "Cannot calculate the {} of geometries, the input is probably not valid: {}", operationName(operation), first_failure);
}

void OverlayEngine::Impl::edgeOverlayWithPrecision(
    const GeometryView & a, const GeometryView * b, OperationCode operation, Float64 scale, bool area_only, Geometry & result)
{
    if (scale == 0)
    {
        edgeOverlayRobust(a, b, operation, result);
    }
    else if (!edgeOverlay(a, b, operation, fixedAttempt(scale), area_only, result))
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot calculate the {} of geometries on a precision grid, the input is probably not valid: {}",
            operationName(operation), failure);
    }

    if (is_mixed && !keep_mixed)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "The {} of the geometries is a collection of geometries of different dimensions, which is not supported",
            operationName(operation));
}

void OverlayEngine::Impl::overlayPoints(
    const GeometryView & a, const GeometryView & b, OperationCode operation, Float64 scale, Geometry & result)
{
    /// `OverlayPoints` of JTS. The points of each geometry without repetitions, in the order of the coordinates.
    const GeometryView * geometries[2] = {&a, &b};
    for (int index = 0; index < 2; ++index)
    {
        Vector<Point> & set = point_set[index];
        set.clear();
        for (const Part & part : geometries[index]->parts)
        {
            checkInterrupt();
            for (size_t i = 0; i < part.size; ++i)
            {
                checkInterruptAtStep(i);
                set.push_back(scale == 0 ? part.data[i] : NodingDetail::roundToGrid(part.data[i], scale));
            }
        }
        sortAndDeduplicate(set);
    }

    /// A point is a step: the sets can be of millions of points.
    auto contains = [](const Vector<Point> & set, const Point & point)
    {
        checkInterrupt();
        return std::binary_search(set.begin(), set.end(), point, lessPoint);
    };

    result.clear(GeometryType::MultiPoint);
    switch (operation)
    {
        case OperationIntersection:
            for (const Point & point : point_set[0])
                if (contains(point_set[1], point))
                    result.add(point);
            break;
        case OperationUnion:
            result.add(PointsView(point_set[0].data(), point_set[0].size()));
            for (const Point & point : point_set[1])
                if (!contains(point_set[0], point))
                    result.add(point);
            break;
        case OperationDifference:
        case OperationSymDifference:
            for (const Point & point : point_set[0])
                if (!contains(point_set[1], point))
                    result.add(point);
            if (operation == OperationSymDifference)
                for (const Point & point : point_set[1])
                    if (!contains(point_set[0], point))
                        result.add(point);
            break;
    }
    finishPoints(result);
}

void OverlayEngine::Impl::overlayMixedPoints(
    const GeometryView & a, const GeometryView & b, OperationCode operation, Float64 scale, Geometry & result)
{
    /// `OverlayMixedPoints` of JTS: a point-like geometry with a linear or an areal one.
    const bool is_point_first = a.dimension == Dimension::Pointlike;
    const GeometryView & point_geometry = is_point_first ? a : b;
    const GeometryView & other_input = is_point_first ? b : a;
    const int other_dimension = dimensionNumber(other_input);
    const int result_dimension = resultDimension(operation, dimensionNumber(a), dimensionNumber(b));

    /// If the other geometry can be in the result, it is the union of its elements that is.
    GeometryView other = other_input;
    if (result_dimension != 0)
    {
        edgeOverlayWithPrecision(other_input, nullptr, OperationUnion, scale, false, prepared);
        other = prepared.view(prepared_parts);
    }
    is_mixed = false;
    setLocator(0, other);
    auto is_exterior = [&](const Point & point)
    {
        if (other_dimension == 2)
            return locators[0].locateInArea(point) == LocationExterior;
        return !locators[0].isOnLine(point);
    };

    Vector<Point> & points = point_set[0];
    points.clear();
    auto find_points = [&](bool covered)
    {
        for (const Part & part : point_geometry.parts)
        {
            for (const Point & input_point : part.points())
            {
                checkInterrupt();
                const Point point = scale == 0 ? input_point : NodingDetail::roundToGrid(input_point, scale);
                if (is_exterior(point) != covered)
                    points.push_back(point);
            }
        }
        sortAndDeduplicate(points);
    };
    auto set_points = [&]()
    {
        result.clear(GeometryType::MultiPoint);
        result.add(PointsView(points.data(), points.size()));
        finishPoints(result);
    };
    auto set_other = [&]()
    {
        if (prepared.empty())
            setEmpty(result, other_dimension);
        else
            std::swap(result, prepared);
    };

    switch (operation)
    {
        case OperationIntersection:
            find_points(true);
            set_points();
            break;
        case OperationUnion:
        case OperationSymDifference:
            find_points(false);
            if (points.empty())
                set_other();
            else if (prepared.empty())
                set_points();
            else if (keep_mixed)
            {
                /// The lines or the area, and the points outside of them.
                set_other();
                result_lines.clear(GeometryType::MultiLineString);
                result_points.clear(GeometryType::MultiPoint);
                result_points.add(PointsView(points.data(), points.size()));
                is_mixed = true;
            }
            else
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "The {} of the geometries is a collection of geometries of different dimensions, which is not supported",
                    operationName(operation));
            break;
        case OperationDifference:
            if (is_point_first)
            {
                find_points(false);
                set_points();
            }
            else
                set_other();
            break;
    }
}

void OverlayEngine::Impl::overlay(
    const GeometryView & a, const GeometryView & b, OperationCode operation, Float64 scale, Geometry & result)
{
    is_mixed = false;
    is_in_argument_order = false;

    /// What PostGIS does with an empty argument, before the overlay.
    const bool is_empty_a = isEmpty(a);
    const bool is_empty_b = isEmpty(b);
    if (is_empty_a || is_empty_b)
    {
        assignAsIs(isFirstTheResultWithEmptyArgument(operation, is_empty_a, is_empty_b) ? a : b, result);
        return;
    }

    /// Geometries that are apart are not processed at all, also as in PostGIS.
    if (scale == 0 && !without_apart_shortcut && (operation == OperationUnion || operation == OperationSymDifference)
        && extentOf(a).disjoint(extentOf(b)))
    {
        if (a.dimension != b.dimension)
        {
            if (!keep_mixed)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "The {} of the geometries is a collection of geometries of different dimensions, which is not supported",
                    operationName(operation));
            /// The caller takes the arguments.
            is_in_argument_order = true;
            return;
        }
        result.clear(a.dimension == Dimension::Areal ? GeometryType::MultiPolygon
            : (a.dimension == Dimension::Linear ? GeometryType::MultiLineString : GeometryType::MultiPoint));
        appendElements(a, result);
        appendElements(b, result);
        return;
    }

    if (a.dimension == Dimension::Pointlike && b.dimension == Dimension::Pointlike)
        overlayPoints(a, b, operation, scale, result);
    else if (a.dimension == Dimension::Pointlike || b.dimension == Dimension::Pointlike)
        overlayMixedPoints(a, b, operation, scale, result);
    else
        edgeOverlayWithPrecision(a, &b, operation, scale, false, result);
}

void OverlayEngine::Impl::unionRange(size_t begin, size_t end, Float64 scale, Geometry & result)
{
    /// `CascadedPolygonUnion.binaryUnion` of JTS: the union of the halves of the range.
    auto view_of_item = [&](size_t position)
    {
        const PolygonItem & item = polygon_items[tree_order[position]];
        return GeometryView{
            Dimension::Areal, std::span<const Part>(polygon_parts.data() + item.parts_begin, item.parts_end - item.parts_begin),
            GeometryType::Polygon};
    };
    auto unite = [&](const GeometryView & a, const GeometryView & b)
    {
        edgeOverlayWithPrecision(a, &b, OperationUnion, scale, false, result);
        /// Only the area is of interest.
        if (result.type != GeometryType::Polygon && result.type != GeometryType::MultiPolygon)
            result.clear(GeometryType::Polygon);
        /// If parts of the polygons have collapsed into lines (they are not valid, or it is the precision grid),
        /// PostGIS makes a multi-polygon of the polygons that are left, even of a single one.
        else if (graph.has_dropped_collapse_lines && result.type == GeometryType::Polygon && !result.empty())
            result.wrapInMulti();
    };

    if (end - begin == 1)
    {
        /// A single polygon is taken as it is.
        result.assign(view_of_item(begin));
        return;
    }
    if (end - begin == 2)
    {
        unite(view_of_item(begin), view_of_item(begin + 1));
        return;
    }

    const size_t middle = (begin + end) / 2;
    Geometry left;
    Geometry right;
    Vector<Part> left_parts;
    Vector<Part> right_parts;
    unionRange(begin, middle, scale, left);
    unionRange(middle, end, scale, right);
    unite(left.view(left_parts), right.view(right_parts));
}

void OverlayEngine::Impl::cascadedUnion(Float64 scale, Geometry & result)
{
    /// The polygons in the order of the leaves of a tree packed by the sort-tile-recursive algorithm, as PostGIS
    /// has them: sorted by the centres of the envelopes along `x`, cut into vertical slices, each sorted along `y`.
    /// Polygons that are near to each other are united first, so the intermediate results stay small.
    const size_t count = polygon_items.size();
    checkInterrupt(count);
    tree_boxes.clear();
    reserveWithInterrupt(tree_boxes, count);
    for (const PolygonItem & item : polygon_items)
    {
        checkInterrupt();
        tree_boxes.emplace_back(Point(item.extent.min_x, item.extent.min_y), Point(item.extent.max_x, item.extent.max_y));
    }
    sortTileRecursiveOrder(tree_boxes, tree_order);

    unionRange(0, count, scale, result);
}

void OverlayEngine::Impl::unionAll(std::span<const GeometryView> geometries, Float64 scale, bool allow_mixed, Geometry & result)
{
    /// `UnaryUnionOp` of JTS: the points, the lines and the polygons of all geometries are united separately.
    /// With `allow_mixed` the parts of the union that are not covered by its part of the highest dimension are left
    /// in `result_lines` (the lines outside of the polygons) and in `result_points`, and `is_mixed` is set.
    const FlagScope separately(keep_mixed, false);
    int max_dimension = -1;
    Vector<Point> & points = point_set[0];
    points.clear();
    line_parts.clear();
    polygon_parts.clear();
    polygon_items.clear();

    for (const GeometryView & geometry : geometries)
    {
        checkInterrupt(geometry.parts.size() + 1);
        max_dimension = std::max(max_dimension, dimensionNumber(geometry));
        switch (geometry.dimension)
        {
            case Dimension::Pointlike:
                for (const Part & part : geometry.parts)
                {
                    for (size_t i = 0; i < part.size; ++i)
                    {
                        checkInterruptAtStep(i);
                        points.push_back(scale == 0 ? part.data[i] : NodingDetail::roundToGrid(part.data[i], scale));
                    }
                }
                break;
            case Dimension::Linear:
                for (const Part & part : geometry.parts)
                {
                    checkInterrupt();
                    if (part.size != 0)
                        pushBackWithInterrupt(line_parts, part);
                }
                break;
            case Dimension::Areal:
            {
                bool polygon_is_open = false;
                for (const Part & part : geometry.parts)
                {
                    /// A ring of a few points is a step: a geometry can have millions of them.
                    checkInterrupt();
                    if (part.starts_polygon)
                        polygon_is_open = false;
                    if (part.size == 0)
                        continue;
                    if (!polygon_is_open)
                    {
                        pushBackWithInterrupt(polygon_items, PolygonItem{polygon_parts.size(), polygon_parts.size(), Extent()});
                        polygon_is_open = true;
                    }
                    Part ring = part;
                    ring.starts_polygon = polygon_items.back().parts_begin == polygon_parts.size();
                    pushBackWithInterrupt(polygon_parts, ring);
                    polygon_items.back().parts_end = polygon_parts.size();
                    polygon_items.back().extent.add(part.points());
                }
                break;
            }
        }
    }
    sortAndDeduplicate(points);

    const bool has_points = !points.empty();
    const bool has_lines = !line_parts.empty();
    const bool has_polygons = !polygon_items.empty();
    if (!has_points && !has_lines && !has_polygons)
    {
        is_mixed = false;
        setEmpty(result, max_dimension);
        return;
    }

    auto throw_mixed = []()
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "The union of the geometries is a collection of geometries of different dimensions, which is not supported");
    };

    if (has_lines)
    {
        const GeometryView lines{
            Dimension::Linear, std::span<const Part>(line_parts.data(), line_parts.size()), GeometryType::MultiLineString};
        edgeOverlayWithPrecision(lines, nullptr, OperationUnion, scale, false, union_lines);
    }
    if (has_polygons)
        cascadedUnion(scale, union_polygons);

    /// The lines and the polygons together, if there are both.
    Geometry * united = nullptr;
    /// The lines outside of the polygons are in `result_lines`.
    bool has_lines_outside = false;
    if (has_lines && has_polygons)
    {
        const GeometryView lines_view = union_lines.view(union_parts[0]);
        const GeometryView polygons_view = union_polygons.view(union_parts[1]);
        const FlagScope together(keep_mixed, allow_mixed);
        overlay(lines_view, polygons_view, OperationUnion, scale, union_both);
        if (is_in_argument_order)
        {
            /// They are apart: both as they are.
            std::swap(union_both, union_polygons);
            std::swap(result_lines, union_lines);
            has_lines_outside = true;
        }
        else
            has_lines_outside = is_mixed && !result_lines.empty();
        united = &union_both;
    }
    else if (has_lines)
        united = &union_lines;
    else if (has_polygons)
        united = &union_polygons;

    is_mixed = false;
    is_in_argument_order = false;
    if (!united || united->empty())
    {
        if (!has_points)
        {
            setEmpty(result, max_dimension);
            return;
        }
        result.clear(GeometryType::MultiPoint);
        result.add(PointsView(points.data(), points.size()));
        finishPoints(result);
        return;
    }

    /// The points must be covered by the rest, or they are a part of the result on their own.
    bool has_points_outside = false;
    if (has_points)
    {
        const GeometryView view = united->view(union_parts[0]);
        setLocator(0, view);
        if (has_lines_outside)
            setLocator(1, result_lines.view(union_parts[1]));
        result_points.clear(GeometryType::MultiPoint);
        for (const Point & point : points)
        {
            checkInterrupt();
            bool is_exterior = view.dimension == Dimension::Areal
                ? locators[0].locateInArea(point) == LocationExterior
                : !locators[0].isOnLine(point);
            if (is_exterior && has_lines_outside)
                is_exterior = !locators[1].isOnLine(point);
            if (!is_exterior)
                continue;
            if (!allow_mixed)
                throw_mixed();
            result_points.add(point);
            has_points_outside = true;
        }
    }
    std::swap(result, *united);

    if (has_lines_outside || has_points_outside)
    {
        if (!has_lines_outside)
            result_lines.clear(GeometryType::MultiLineString);
        if (!has_points_outside)
            result_points.clear(GeometryType::MultiPoint);
        is_mixed = true;
    }
}

void OverlayEngine::Impl::assemble(std::initializer_list<Geometry *> parts, int empty_dimension, GeometryOrCollection & result)
{
    /// The only part as it is, or a collection of the elements of the parts in their order.
    Geometry * single = nullptr;
    size_t count = 0;
    for (Geometry * part : parts)
    {
        if (!part->empty())
        {
            single = part;
            ++count;
        }
    }
    if (count == 0)
    {
        setEmpty(result.startGeometry(), empty_dimension);
        return;
    }
    if (count == 1)
    {
        std::swap(result.startGeometry(), *single);
        return;
    }
    result.startCollection();
    for (Geometry * part : parts)
        if (!part->empty())
            addElements(part->view(element_parts), result);
}

void OverlayEngine::Impl::unionAllOfCollections(std::span<const GeometryView> members, Float64 scale, GeometryOrCollection & result)
{
    unionAll(members, scale, true, stage);
    if (!is_mixed)
    {
        std::swap(result.startGeometry(), stage);
        return;
    }
    /// The order of PostGIS: the points, the polygons, the lines.
    assemble({&result_points, &stage, &result_lines}, 0, result);
}

void OverlayEngine::Impl::classify(const CollectionView & collection, Float64 scale, Classes & result)
{
    result.dimension = -1;
    for (int dimension = 0; dimension < 3; ++dimension)
    {
        result.has[dimension] = false;
        class_members.clear();
        for (const GeometryView & member : collection.members)
        {
            checkInterrupt();
            if (dimensionNumber(member) == dimension && !isEmpty(member))
                pushBackWithInterrupt(class_members, member);
        }
        if (class_members.empty())
            continue;

        if (!collection.is_collection)
        {
            /// A geometry that is not a collection is taken as it is.
            result.views[dimension] = class_members[0];
        }
        else
        {
            unionAll(
                std::span<const GeometryView>(class_members.data(), class_members.size()), scale, false, result.geometries[dimension]);
            if (result.geometries[dimension].empty())
                continue;
            result.views[dimension] = result.geometries[dimension].view(result.parts[dimension]);
        }

        if (dimension == 2 && scale != 0)
        {
            /// The area is put on the precision grid here, as `reducePrecision` does it: what collapses disappears.
            /// An area can be the result as it is (the other argument has none), and the union of the polygons
            /// of a collection leaves a single polygon as it is, so no operation would do it later.
            if (!edgeOverlay(result.views[2], nullptr, OperationUnion, fixedAttempt(scale), true, stage))
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Cannot put the polygons of a geometry on a precision grid, the input is probably not valid: {}",
                    failure);
            std::swap(result.geometries[2], stage);
            if (result.geometries[2].empty())
                continue;
            result.views[2] = result.geometries[2].view(result.parts[2]);
        }

        result.has[dimension] = true;
        result.dimension = dimension;
    }
}

void OverlayEngine::Impl::takeParts(Geometry & highest)
{
    /// The area is the area of the result (one operation gives it); the lines and the points are put together.
    auto take = [&](Geometry & part)
    {
        if (part.empty())
            return;
        switch (part.dimension())
        {
            case Dimension::Areal:
                std::swap(structured_areas, part);
                break;
            case Dimension::Linear:
                appendElements(part.view(element_parts), candidate_lines);
                break;
            case Dimension::Pointlike:
                for (const Point & point : part.points)
                {
                    checkInterrupt();
                    pushBackWithInterrupt(candidate_points, point);
                }
                break;
        }
    };

    const bool has_other_parts = is_mixed;
    take(highest);
    if (has_other_parts)
    {
        take(result_lines);
        take(result_points);
    }
}

void OverlayEngine::Impl::addCandidatePoints(const GeometryView & points, Float64 scale)
{
    for (const Part & part : points.parts)
    {
        checkInterrupt();
        for (size_t i = 0; i < part.size; ++i)
        {
            checkInterruptAtStep(i);
            pushBackWithInterrupt(candidate_points, scale == 0 ? part.data[i] : NodingDetail::roundToGrid(part.data[i], scale));
        }
    }
}

void OverlayEngine::Impl::subtractOther(const Classes & from, const Classes & other, Float64 scale, bool with_points)
{
    /// The points and the lines of one collection that are not in the other one.
    for (int dimension = with_points ? 0 : 1; dimension < 2; ++dimension)
    {
        if (!from.has[dimension])
            continue;

        GeometryView current = from.views[dimension];
        bool is_empty = false;
        /// A line without the points of the other collection is the line.
        for (int other_dimension = dimension; other_dimension < 3 && !is_empty; ++other_dimension)
        {
            if (!other.has[other_dimension])
                continue;
            overlay(current, other.views[other_dimension], OperationDifference, scale, stage_next);
            std::swap(stage, stage_next);
            current = stage.view(stage_parts);
            is_empty = stage.empty();
        }
        if (is_empty)
            continue;

        if (dimension == 1)
            appendElements(current, candidate_lines);
        else
            addCandidatePoints(current, scale);
    }
}

void OverlayEngine::Impl::setCoverage(int index, const CollectionView & collection, const Classes & classes_of_collection)
{
    /// The lines and the rings as they were given: the union of the lines of a collection has the points where
    /// they cross each other, which are computed, so a point of a line is not exactly on the pieces of the union.
    SegmentLocator & lines = cover_lines[index];
    lines.clear();
    Vector<Point> & closing = cover_closing_points[index];
    closing.clear();
    Vector<Point> & points = cover_points[index];
    points.clear();
    Vector<Point> & line_points = cover_line_points[index];
    line_points.clear();

    /// The closing segments of the rings that are not closed. The memory is reserved first: the locator keeps
    /// pointers to the points.
    auto is_open_ring = [](const GeometryView & member, const Part & part)
    {
        return member.dimension == Dimension::Areal && part.size > 1 && !(part.data[0] == part.data[part.size - 1]);
    };
    size_t open_rings = 0;
    for (const GeometryView & member : collection.members)
    {
        checkInterrupt();
        for (const Part & part : member.parts)
            open_rings += is_open_ring(member, part);
        checkInterruptAfterPass(member.parts.size());
    }
    closing.reserve(2 * open_rings);

    for (const GeometryView & member : collection.members)
    {
        checkInterrupt();
        for (const Part & part : member.parts)
        {
            checkInterrupt();
            if (part.size == 0)
                continue;
            if (member.dimension == Dimension::Pointlike)
            {
                for (size_t i = 0; i < part.size; ++i)
                {
                    checkInterruptAtStep(i);
                    pushBackWithInterrupt(points, part.data[i]);
                }
            }
            else if (part.size == 1)
            {
                /// A line or a ring of one point has no segments.
                pushBackWithInterrupt(line_points, part.data[0]);
            }
            else
            {
                lines.add(part.points());
                if (is_open_ring(member, part))
                {
                    closing.push_back(part.data[part.size - 1]);
                    closing.push_back(part.data[0]);
                    lines.add(PointsView(closing.data() + closing.size() - 2, 2));
                }
            }
        }
    }
    sortAndDeduplicate(points);
    sortAndDeduplicate(line_points);

    /// The polygons of a collection can overlap, and the position of a point is counted by the parity of the rings
    /// around it, so the area is the one of the union of the polygons. A point on its boundary is on a ring above.
    cover_has_area[index] = classes_of_collection.has[2];
    if (cover_has_area[index])
        fillLocator(cover_areas[index], cover_area_closing_points[index], classes_of_collection.views[2]);
    else
        cover_areas[index].clear();
}

bool OverlayEngine::Impl::isCovered(int index, const Point & point, bool with_points)
{
    if (with_points && std::binary_search(cover_points[index].begin(), cover_points[index].end(), point, lessPoint))
        return true;
    if (std::binary_search(cover_line_points[index].begin(), cover_line_points[index].end(), point, lessPoint))
        return true;
    if (!cover_lines[index].empty() && cover_lines[index].isOnLine(point))
        return true;
    return cover_has_area[index] && cover_areas[index].locateInArea(point) != LocationExterior;
}

void OverlayEngine::Impl::overlayStructured(
    const CollectionView & a, const CollectionView & b, OperationCode operation, Float64 scale, GeometryOrCollection & result)
{
    classify(a, scale, classes[0]);
    classify(b, scale, classes[1]);
    const Classes & first = classes[0];
    const Classes & second = classes[1];

    const FlagScope all_parts(keep_mixed, true);
    structured_areas.clear(GeometryType::Polygon);
    candidate_lines.clear(GeometryType::MultiLineString);
    candidate_points.clear();

    /// Without a precision grid, whether a point of an argument is in the result is told from the arguments as they
    /// were given, see `setCoverage`. On a grid everything is rounded to it, and the points go through the operations.
    const bool exact_points = scale == 0;
    const int lowest_class = exact_points ? 1 : 0;

    /// An area that no operation was computed for has its rings in the directions that an operation gives them,
    /// as in PostGIS.
    auto take_area_as_it_is = [&](const GeometryView & area)
    {
        forcePolygonCW(area, structured_areas);
        structured_areas.ringToPolygon();
    };

    switch (operation)
    {
        case OperationIntersection:
            /// Every part of the first one with every part of the second one.
            for (int i = 2; i >= lowest_class; --i)
            {
                for (int j = 2; j >= lowest_class; --j)
                {
                    if (!first.has[i] || !second.has[j])
                        continue;
                    overlay(first.views[i], second.views[j], OperationIntersection, scale, stage);
                    takeParts(stage);
                }
            }
            break;

        case OperationUnion:
        case OperationSymDifference:
            if (first.has[2] && second.has[2])
            {
                /// PostGIS has the parts of the second argument first in a union.
                if (operation == OperationUnion)
                    overlay(second.views[2], first.views[2], operation, scale, stage);
                else
                    overlay(first.views[2], second.views[2], operation, scale, stage);
                takeParts(stage);
            }
            else if (first.has[2] || second.has[2])
                take_area_as_it_is(first.has[2] ? first.views[2] : second.views[2]);

            if (operation == OperationUnion)
            {
                for (const Classes * side : {&second, &first})
                {
                    if (side->has[1])
                        appendElements(side->views[1], candidate_lines);
                    if (side->has[0] && !exact_points)
                        addCandidatePoints(side->views[0], scale);
                }
            }
            else
            {
                subtractOther(first, second, scale, !exact_points);
                subtractOther(second, first, scale, !exact_points);
            }
            break;

        case OperationDifference:
            if (first.has[2] && second.has[2])
            {
                overlay(first.views[2], second.views[2], OperationDifference, scale, stage);
                takeParts(stage);
            }
            else if (first.has[2])
                take_area_as_it_is(first.views[2]);
            subtractOther(first, second, scale, !exact_points);
            break;
    }

    /// The lines: their union, without what is in the area of the result.
    structured_lines.clear(GeometryType::LineString);
    if (!candidate_lines.empty())
    {
        const GeometryView lines = candidate_lines.view(stage_parts);
        unionAll(std::span<const GeometryView>(&lines, 1), scale, false, structured_lines);
        if (!structured_areas.empty() && !structured_lines.empty())
        {
            overlay(
                structured_lines.view(stage_parts), structured_areas.view(other_parts), OperationDifference, scale, stage);
            std::swap(structured_lines, stage);
        }
    }

    /// The points of the arguments. A point of the first one is in the difference if the second one does not cover it,
    /// and in the union if no line and no polygon of the arguments covers it; a point that is on a line or in a polygon
    /// of its own argument is in the result with them, or not at all. A point of an intersection is a point of one
    /// argument that the other one covers, unless the lines or the area of the intersection have it (below).
    final_points.clear();
    if (exact_points)
    {
        setCoverage(0, a, first);
        setCoverage(1, b, second);
        for (int index = 0; index < 2; ++index)
        {
            const int other = 1 - index;
            if (operation == OperationDifference && index == 1)
                break;
            for (const Point & point : cover_points[index])
            {
                checkInterrupt();
                if (operation == OperationIntersection)
                {
                    if (isCovered(other, point, true))
                        pushBackWithInterrupt(candidate_points, point);
                }
                else if (operation == OperationUnion)
                {
                    if (!isCovered(0, point, false) && !isCovered(1, point, false))
                        pushBackWithInterrupt(final_points, point);
                }
                else if (!isCovered(other, point, true) && !isCovered(index, point, false))
                    pushBackWithInterrupt(final_points, point);
            }
        }
    }

    /// The points that are neither in the area nor on the lines.
    sortAndDeduplicate(candidate_points);
    structured_points.clear(GeometryType::MultiPoint);
    const bool has_areas = !structured_areas.empty();
    const bool has_lines = !structured_lines.empty();
    if (has_areas)
        setLocator(0, structured_areas.view(stage_parts));
    if (has_lines)
        setLocator(1, structured_lines.view(other_parts));
    for (const Point & point : candidate_points)
    {
        checkInterrupt();
        if (has_areas && locators[0].locateInArea(point) != LocationExterior)
            continue;
        if (has_lines && locators[1].isOnLine(point))
            continue;
        pushBackWithInterrupt(final_points, point);
    }
    sortAndDeduplicate(final_points);
    structured_points.add(PointsView(final_points.data(), final_points.size()));
    finishPoints(structured_points);

    assemble(
        {&structured_points, &structured_lines, &structured_areas}, resultDimension(operation, first.dimension, second.dimension),
        result);
}

void OverlayEngine::Impl::overlayOfCollections(
    const CollectionView & a, const CollectionView & b, OperationCode operation, Float64 scale, GeometryOrCollection & result)
{
    /// What PostGIS does with an empty argument.
    const bool is_empty_a = a.empty();
    const bool is_empty_b = b.empty();
    if (is_empty_a || is_empty_b)
    {
        assignAsIs(isFirstTheResultWithEmptyArgument(operation, is_empty_a, is_empty_b) ? a : b, result);
        return;
    }

    if (isStructured(a) || isStructured(b))
    {
        overlayStructured(a, b, operation, scale, result);
        return;
    }

    /// Geometries, and collections that are the multi-geometries of their members.
    const CollectionView * arguments[2] = {&a, &b};
    GeometryView views[2];
    for (int index = 0; index < 2; ++index)
    {
        if (!arguments[index]->is_collection)
        {
            views[index] = arguments[index]->members[0];
        }
        else
        {
            membersOfHighestDimension(arguments[index]->members, merged[index]);
            views[index] = merged[index].view(merged_parts[index]);
        }
    }

    const FlagScope all_parts(keep_mixed, true);
    const FlagScope as_all_other(without_apart_shortcut, a.is_collection || b.is_collection);
    overlay(views[0], views[1], operation, scale, stage);
    if (is_in_argument_order)
    {
        result.startCollection();
        addElements(views[0], result);
        addElements(views[1], result);
        return;
    }
    if (!is_mixed)
    {
        std::swap(result.startGeometry(), stage);
        return;
    }
    /// The order of PostGIS: the polygons, the lines, the points.
    assemble({&stage, &result_lines, &result_points}, 0, result);
}

bool OverlayEngine::Impl::windingAttempt(const SegmentStrings & input, WindingRuleCode rule, const Attempt & attempt, Geometry & result)
{
    failure = nullptr;
    noder.node(input, attempt.noding, noded);
    if (attempt.validate && !noder.isNoded(noded))
    {
        failure = "found non-noded intersection";
        return false;
    }

    result.clear(GeometryType::MultiPolygon);
    if (!graph.buildWindingEdges(noded) || !graph.markResultAreaByWinding(rule) || !graph.buildPolygons(result))
    {
        failure = graph.failure;
        return false;
    }
    if (result.polygon_ends.empty())
        result.clear(GeometryType::Polygon);
    result.unwrapSingle();
    return true;
}

void OverlayEngine::Impl::unionAllOfAnyMagnitude(std::span<const GeometryView> geometries, Float64 grid_size, Geometry & result)
{
    Float64 magnitude = 0;
    /// See `overlay`.
    bool only_compares_points = scaleOfGrid(grid_size) == 0;
    for (const GeometryView & geometry : geometries)
    {
        magnitude = std::max(magnitude, checkCoordinates(geometry));
        only_compares_points = only_compares_points && geometry.dimension == Dimension::Pointlike;
    }

    if (const int shift = only_compares_points ? 0 : extremeShift(magnitude); shift != 0)
    {
        shifted.assign(geometries, shift);
        unionAll(shifted.all(), scaleOfGrid(shiftGridSize(grid_size, shift)), false, result);
        shiftPoints(result.points, -shift);
        return;
    }
    unionAll(geometries, scaleOfGrid(grid_size), false, result);
}

void OverlayEngine::Impl::polygonsByWinding(const SegmentStrings & input, WindingRuleCode rule, Geometry & result)
{
    Extent extent;
    for (size_t i = 0; i < input.size(); ++i)
    {
        /// There can be millions of curves, and a curve can have millions of points.
        checkInterrupt();
        const PointsView curve = input.string(i);
        if (!(curve.front() == curve.back()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A curve given to build polygons by the winding numbers is not closed");
        for (size_t j = 0; j < curve.size(); ++j)
        {
            checkInterruptAtStep(j);
            if (!std::isfinite(curve[j].x) || !std::isfinite(curve[j].y))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The coordinates of a geometry must be finite numbers");
        }
        extent.add(curve);
    }
    const Float64 magnitude = extent.magnitude();

    if (const int shift = extremeShift(magnitude); shift != 0)
    {
        /// The curves with the coordinates of usual magnitudes (`TopologyScaling.h`). Points that become equal
        /// (very small coordinates next to very large ones) are not repeated.
        shifted_curves.clear();
        for (size_t i = 0; i < input.size(); ++i)
        {
            checkInterrupt();
            const size_t start = shifted_curves.points.size();
            const PointsView curve = input.string(i);
            for (size_t j = 0; j < curve.size(); ++j)
            {
                checkInterruptAtStep(j);
                const Point moved(shiftCoordinate(curve[j].x, shift) + 0.0, shiftCoordinate(curve[j].y, shift) + 0.0);
                if (shifted_curves.points.size() == start || !(shifted_curves.points.back() == moved))
                    pushBackWithInterrupt(shifted_curves.points, moved);
            }
            shifted_curves.finish(start, input.tags[i]);
        }
        polygonsByWinding(shifted_curves, rule, result);
        shiftPoints(result.points, -shift);
        return;
    }

    if (windingAttempt(input, rule, floatingAttempt(), result))
        return;
    const char * first_failure = failure;

    constexpr int snap_tries = 5;
    Float64 tolerance = magnitude / 1e12;
    for (int i = 0; i < snap_tries && tolerance > 0 && std::isfinite(tolerance); ++i)
    {
        if (windingAttempt(input, rule, snappingAttempt(tolerance, true), result))
            return;
        tolerance *= 10;
    }
    if (windingAttempt(input, rule, fixedAttempt(safeGridScale(magnitude)), result))
        return;

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot build polygons of the curves by their winding numbers: {}", first_failure);
}


OverlayEngine::OverlayEngine() : impl(std::make_unique<Impl>())
{
}

OverlayEngine::~OverlayEngine() = default;

void OverlayEngine::overlay(
    const GeometryView & a, const GeometryView & b, OverlayOperation operation, Float64 grid_size, Geometry & result)
{
    const Float64 magnitude = std::max(checkCoordinates(a), checkCoordinates(b));
    /// Two sets of points without a precision grid are only compared with each other, which is done with
    /// the coordinates as they are: in another unit a coordinate that is hundreds of orders of magnitude less than
    /// the largest one is lost, and two different points would be one point of the result.
    const bool only_compares_points
        = a.dimension == Dimension::Pointlike && b.dimension == Dimension::Pointlike && scaleOfGrid(grid_size) == 0;
    if (const int shift = only_compares_points ? 0 : extremeShift(magnitude); shift != 0)
    {
        /// The coordinates of extreme magnitudes are moved to the usual ones and back (`TopologyScaling.h`).
        const GeometryView arguments[2] = {a, b};
        ShiftedGeometries & shifted = impl->shifted;
        shifted.assign(arguments, shift);
        impl->overlay(
            shifted.views[0], shifted.views[1], static_cast<OperationCode>(operation), scaleOfGrid(shiftGridSize(grid_size, shift)),
            result);
        shiftPoints(result.points, -shift);
        return;
    }
    impl->overlay(a, b, static_cast<OperationCode>(operation), scaleOfGrid(grid_size), result);
}

void OverlayEngine::unaryUnion(const GeometryView & geometry, Float64 grid_size, Geometry & result)
{
    if (isEmpty(geometry))
    {
        assignAsIs(geometry, result);
        return;
    }
    impl->unionAllOfAnyMagnitude(std::span<const GeometryView>(&geometry, 1), grid_size, result);
}

void OverlayEngine::unionAll(std::span<const GeometryView> geometries, Float64 grid_size, Geometry & result)
{
    if (geometries.empty())
    {
        result.clear(GeometryType::Point);
        return;
    }
    impl->unionAllOfAnyMagnitude(geometries, grid_size, result);
}

namespace
{

void shiftBack(GeometryOrCollection & result, int shift)
{
    if (!result.is_collection)
    {
        shiftPoints(result.geometry.points, -shift);
        return;
    }
    for (Geometry & member : result.collection())
    {
        checkInterrupt();
        shiftPoints(member.points, -shift);
    }
}

}

void OverlayEngine::overlay(
    const CollectionView & a, const CollectionView & b, OverlayOperation operation, Float64 grid_size, GeometryOrCollection & result)
{
    Float64 magnitude = 0;
    /// See the method for two geometries.
    bool only_compares_points = scaleOfGrid(grid_size) == 0;
    Vector<GeometryView> & flat = impl->flat_views;
    flat.clear();
    for (const CollectionView * collection : {&a, &b})
    {
        for (const GeometryView & member : collection->members)
        {
            magnitude = std::max(magnitude, checkCoordinates(member));
            only_compares_points = only_compares_points && member.dimension == Dimension::Pointlike;
            pushBackWithInterrupt(flat, member);
        }
    }

    if (const int shift = only_compares_points ? 0 : extremeShift(magnitude); shift != 0)
    {
        /// The coordinates of extreme magnitudes are moved to the usual ones and back (`TopologyScaling.h`).
        ShiftedGeometries & shifted = impl->shifted;
        shifted.assign(std::span<const GeometryView>(flat.data(), flat.size()), shift);
        const CollectionView shifted_a{std::span<const GeometryView>(shifted.views.data(), a.members.size()), a.is_collection};
        const CollectionView shifted_b{
            std::span<const GeometryView>(shifted.views.data() + a.members.size(), b.members.size()), b.is_collection};
        impl->overlayOfCollections(
            shifted_a, shifted_b, static_cast<OperationCode>(operation), scaleOfGrid(shiftGridSize(grid_size, shift)), result);
        shiftBack(result, shift);
        return;
    }
    impl->overlayOfCollections(a, b, static_cast<OperationCode>(operation), scaleOfGrid(grid_size), result);
}

void OverlayEngine::unaryUnion(const CollectionView & geometry, Float64 grid_size, GeometryOrCollection & result)
{
    if (geometry.empty())
    {
        assignAsIs(geometry, result);
        return;
    }
    unionAll(std::span<const CollectionView>(&geometry, 1), grid_size, result);
}

void OverlayEngine::unionAll(std::span<const CollectionView> geometries, Float64 grid_size, GeometryOrCollection & result)
{
    Float64 magnitude = 0;
    bool only_compares_points = scaleOfGrid(grid_size) == 0;
    Vector<GeometryView> & flat = impl->flat_views;
    flat.clear();
    for (const CollectionView & collection : geometries)
    {
        for (const GeometryView & member : collection.members)
        {
            magnitude = std::max(magnitude, checkCoordinates(member));
            only_compares_points = only_compares_points && member.dimension == Dimension::Pointlike;
            pushBackWithInterrupt(flat, member);
        }
    }
    if (flat.empty())
    {
        result.startGeometry().clear(GeometryType::Point);
        return;
    }

    if (const int shift = only_compares_points ? 0 : extremeShift(magnitude); shift != 0)
    {
        ShiftedGeometries & shifted = impl->shifted;
        shifted.assign(std::span<const GeometryView>(flat.data(), flat.size()), shift);
        impl->unionAllOfCollections(shifted.all(), scaleOfGrid(shiftGridSize(grid_size, shift)), result);
        shiftBack(result, shift);
        return;
    }
    impl->unionAllOfCollections(std::span<const GeometryView>(flat.data(), flat.size()), scaleOfGrid(grid_size), result);
}

void OverlayEngine::polygonsByWinding(const SegmentStrings & curves, WindingRule rule, Geometry & result)
{
    impl->polygonsByWinding(curves, static_cast<WindingRuleCode>(rule), result);
}

void OverlayEngine::polygonsByWinding(const GeometryView & geometry, WindingRule rule, Geometry & result)
{
    SegmentStrings & curves = impl->curves;
    curves.clear();
    if (geometry.dimension != Dimension::Pointlike)
    {
        for (const Part & part : geometry.parts)
        {
            /// There can be millions of rings, and a ring can have millions of points.
            checkInterrupt();
            if (part.size == 0)
                continue;
            const size_t start = curves.points.size();
            for (size_t i = 0; i < part.size; ++i)
            {
                checkInterruptAtStep(i);
                if (curves.points.size() == start || !(curves.points.back() == part.data[i]))
                    pushBackWithInterrupt(curves.points, part.data[i]);
            }
            if (!(curves.points.back() == curves.points[start]))
            {
                if (geometry.dimension == Dimension::Linear)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "A line given to build polygons by the winding numbers is not closed");
                pushBackWithInterrupt(curves.points, curves.points[start]);
            }
            curves.finish(start, 0);
        }
    }
    impl->polygonsByWinding(curves, static_cast<WindingRuleCode>(rule), result);
}

void OverlayEngine::reducePrecision(const GeometryView & geometry, Float64 grid_size, Geometry & result)
{
    const Float64 magnitude = checkCoordinates(geometry);
    /// PostGIS takes a negative size of the grid without its sign here.
    const Float64 scale = scaleOfGrid(std::abs(grid_size));
    if (scale == 0 || isEmpty(geometry))
    {
        assignAsIs(geometry, result);
        return;
    }

    if (const int shift = extremeShift(magnitude); shift != 0)
    {
        /// The coordinates of extreme magnitudes are moved to the usual ones and back (`TopologyScaling.h`).
        ShiftedGeometries & shifted = impl->shifted;
        shifted.assign(std::span<const GeometryView>(&geometry, 1), shift);
        reducePrecision(shifted.views[0], shiftGridSize(std::abs(grid_size), shift), result);
        shiftPoints(result.points, -shift);
        return;
    }

    switch (geometry.dimension)
    {
        case Dimension::Pointlike:
            result.clear(geometry.type);
            for (const Part & part : geometry.parts)
            {
                /// A geometry can have millions of points, in one part or in as many of them.
                checkInterrupt();
                for (size_t i = 0; i < part.size; ++i)
                {
                    checkInterruptAtStep(i);
                    result.add(NodingDetail::roundToGrid(part.data[i], scale));
                }
            }
            break;

        case Dimension::Linear:
        {
            /// Every line is rounded; a line that collapses into a point disappears.
            const bool is_multi = geometry.type == GeometryType::MultiLineString;
            result.clear(geometry.type);
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                const size_t start = result.points.size();
                for (size_t i = 0; i < part.size; ++i)
                {
                    checkInterruptAtStep(i);
                    const Point point = NodingDetail::roundToGrid(part.data[i], scale);
                    if (result.points.size() == start || !(result.points.back() == point))
                        result.add(point);
                }
                if (result.points.size() < start + 2)
                    result.points.resize(start);
                else if (is_multi)
                    result.endPart();
            }
            break;
        }

        case Dimension::Areal:
        {
            /// The union of the geometry with itself on the grid (`PrecisionReducer` of JTS).
            if (!impl->edgeOverlay(geometry, nullptr, OperationUnion, fixedAttempt(scale), true, result))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Cannot reduce the precision of a geometry, the input is probably not valid: {}", impl->failure);
            if (geometry.type == GeometryType::MultiPolygon)
            {
                if (result.empty())
                    result.clear(GeometryType::MultiPolygon);
                else
                    result.wrapInMulti();
            }
            break;
        }
    }
}

}

}
