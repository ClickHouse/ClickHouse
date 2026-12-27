#include <Common/Geometry/Collections.h>

#include <Common/Exception.h>
#include <Common/Geometry/Accessors.h>
#include <Common/Geometry/Constructors.h>
#include <Common/Geometry/Editors.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/TopologyOverlay.h>
#include <Common/Geometry/TopologyScaling.h>

#include <fmt/format.h>

#include <algorithm>
#include <cmath>
#include <optional>
#include <string_view>

namespace DB::Geo
{

void geometryTypeOfCollection(const CollectionView & geometry, String & result)
{
    if (geometry.is_collection)
        result = "GEOMETRYCOLLECTION";
    else
        geometryType(geometry.members.front(), result);
}

void geometryTypeSTOfCollection(const CollectionView & geometry, String & result)
{
    if (geometry.is_collection)
        result = "ST_GeometryCollection";
    else
        geometryTypeST(geometry.members.front(), result);
}

UInt64 numGeometriesOfCollection(const CollectionView & geometry)
{
    if (geometry.is_collection)
        return geometry.members.size();
    return numGeometries(geometry.members.front());
}

bool geometryNOfCollection(const CollectionView & geometry, Int64 n, Geometry & result)
{
    if (!geometry.is_collection)
        return geometryN(geometry.members.front(), n, result);
    if (n < 1 || static_cast<UInt64>(n) > geometry.members.size())
        return false;
    result.assign(geometry.members[static_cast<size_t>(n) - 1]);
    return true;
}

bool isCollectionOfCollection(const CollectionView & geometry)
{
    return geometry.is_collection || isCollection(geometry.members.front());
}

bool startPointOfCollection(const CollectionView & geometry, Point & result)
{
    if (!geometry.is_collection)
        return startPoint(geometry.members.front(), result);
    return !geometry.members.empty() && startPoint(geometry.members.front(), result);
}

void membersOfHighestDimension(std::span<const GeometryView> members, Geometry & result)
{
    /// An empty member has no dimension here: it adds nothing to the result.
    bool has_any = false;
    Dimension highest = Dimension::Pointlike;
    for (const GeometryView & member : members)
    {
        checkInterrupt();
        if (isEmpty(member))
            continue;
        if (!has_any || member.dimension > highest)
            highest = member.dimension;
        has_any = true;
    }

    if (!has_any)
    {
        result.clear(GeometryType::Point);
        return;
    }

    switch (highest)
    {
        case Dimension::Pointlike: result.clear(GeometryType::MultiPoint); break;
        case Dimension::Linear: result.clear(GeometryType::MultiLineString); break;
        case Dimension::Areal: result.clear(GeometryType::MultiPolygon); break;
    }

    for (const GeometryView & member : members)
    {
        checkInterrupt();
        if (member.dimension != highest || isEmpty(member))
            continue;

        const auto & parts = member.parts;
        switch (highest)
        {
            case Dimension::Pointlike:
                for (const Part & part : parts)
                    result.add(part.points());
                break;
            case Dimension::Linear:
                for (const Part & part : parts)
                {
                    checkInterrupt();
                    result.addPart(part.points());
                }
                break;
            case Dimension::Areal:
                for (size_t i = 0; i < parts.size(); ++i)
                {
                    checkInterrupt();
                    /// A polygon ends where the next one starts.
                    if (i != 0 && parts[i].starts_polygon)
                        result.endPolygon();
                    result.addPart(parts[i].points());
                }
                result.endPolygon();
                break;
        }
    }
}

bool haveOneDimension(std::span<const GeometryView> members)
{
    bool has_any = false;
    Dimension dimension = Dimension::Pointlike;
    for (const GeometryView & member : members)
    {
        checkInterrupt();
        if (isEmpty(member))
            continue;
        if (has_any && member.dimension != dimension)
            return false;
        dimension = member.dimension;
        has_any = true;
    }
    return true;
}

void membersOfOneDimension(std::span<const GeometryView> members, Geometry & result)
{
    membersOfHighestDimension(members, result);
    if (result.type != GeometryType::MultiPolygon)
        return;

    size_t areas = 0;
    for (const GeometryView & member : members)
    {
        checkInterrupt();
        areas += member.dimension == Dimension::Areal && !isEmpty(member);
    }
    if (areas < 2)
        return;

    Geometry united;
    Vector<Part> parts;
    unaryUnion(result.view(parts), united);
    std::swap(result, united);
}

void linesOfMembers(std::span<const GeometryView> members, bool with_points, Geometry & result)
{
    result.clear(GeometryType::MultiLineString);
    for (const GeometryView & member : members)
    {
        checkInterrupt();
        switch (member.dimension)
        {
            case Dimension::Pointlike:
                if (!with_points)
                    break;
                for (const Part & part : member.parts)
                {
                    checkInterrupt();
                    for (size_t i = 0; i < part.size; ++i)
                    {
                        checkInterruptAtStep(i);
                        result.add(part.data[i]);
                        result.endPart();
                    }
                }
                break;
            case Dimension::Linear:
                for (const Part & part : member.parts)
                {
                    checkInterrupt();
                    if (part.size != 0)
                        result.addPart(part.points());
                }
                break;
            case Dimension::Areal:
                for (const Part & part : member.parts)
                {
                    checkInterrupt();
                    if (part.size == 0)
                        continue;
                    result.add(part.points());
                    if (!(part.data[0] == part.data[part.size - 1]))
                        result.add(part.data[0]);
                    result.endPart();
                }
                break;
        }
    }
}

void boundaryOfCollection(const CollectionView & geometry, GeometryOrCollection & result)
{
    if (!geometry.is_collection)
    {
        boundary(geometry.members[0], result.startGeometry());
        return;
    }

    Geometry points(GeometryType::MultiPoint);
    Geometry lines(GeometryType::MultiLineString);
    Geometry of_member;
    Vector<Part> parts;
    for (const GeometryView & member : geometry.members)
    {
        checkInterrupt();
        boundary(member, of_member);
        if (of_member.empty())
            continue;
        const GeometryView view = of_member.view(parts);
        for (const Part & part : view.parts)
        {
            checkInterrupt();
            if (part.size == 0)
                continue;
            if (view.dimension == Dimension::Pointlike)
                points.add(part.points());
            else
                lines.addPart(part.points());
        }
    }
    lines.unwrapSingle();

    if (points.empty() && lines.empty())
    {
        result.startCollection();
        return;
    }
    if (points.empty() || lines.empty())
    {
        std::swap(result.startGeometry(), points.empty() ? lines : points);
        return;
    }
    result.startCollection();
    std::swap(result.addMember(GeometryType::MultiPoint), points);
    const GeometryType type_of_lines = lines.type;
    std::swap(result.addMember(type_of_lines), lines);
}

void pointsOfMembers(std::span<const GeometryView> members, Geometry & result)
{
    result.clear(GeometryType::MultiPoint);
    for (const GeometryView & member : members)
    {
        checkInterrupt();
        for (const Part & part : member.parts)
            result.add(part.points());
    }
}

}

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace DB::Geo
{

namespace
{

/// The members of a dimension as one multi-geometry: all the points, all the lines or all the polygons of them.
void membersOfDimension(std::span<const GeometryView> members, Dimension dimension, Geometry & result)
{
    switch (dimension)
    {
        case Dimension::Pointlike: result.clear(GeometryType::MultiPoint); break;
        case Dimension::Linear: result.clear(GeometryType::MultiLineString); break;
        case Dimension::Areal: result.clear(GeometryType::MultiPolygon); break;
    }

    for (const GeometryView & member : members)
    {
        checkInterrupt();
        if (member.dimension != dimension || isEmpty(member))
            continue;

        const auto & parts = member.parts;
        switch (dimension)
        {
            case Dimension::Pointlike:
                for (const Part & part : parts)
                    result.add(part.points());
                break;
            case Dimension::Linear:
                for (const Part & part : parts)
                {
                    checkInterrupt();
                    result.addPart(part.points());
                }
                break;
            case Dimension::Areal:
                for (size_t i = 0; i < parts.size(); ++i)
                {
                    checkInterrupt();
                    /// A polygon ends where the next one starts.
                    if (i != 0 && parts[i].starts_polygon)
                        result.endPolygon();
                    result.addPart(parts[i].points());
                }
                result.endPolygon();
                break;
        }
    }
}

/// A multi-geometry of one element as this element.
void unwrapSingleElement(Geometry & geometry)
{
    switch (geometry.type)
    {
        case GeometryType::MultiPoint:
            if (geometry.points.size() == 1)
                geometry.type = GeometryType::Point;
            break;
        case GeometryType::MultiLineString:
            if (geometry.part_ends.size() == 1)
            {
                geometry.type = GeometryType::LineString;
                geometry.part_ends.clear();
            }
            break;
        case GeometryType::MultiPolygon:
            if (geometry.polygon_ends.size() == 1)
            {
                geometry.type = GeometryType::Polygon;
                geometry.polygon_ends.clear();
            }
            break;
        default:
            break;
    }
}

int compareCoordinates(Float64 a, Float64 b)
{
    /// NaN is after all numbers.
    const bool a_is_nan = std::isnan(a);
    const bool b_is_nan = std::isnan(b);
    if (a_is_nan || b_is_nan)
        return static_cast<int>(a_is_nan) - static_cast<int>(b_is_nan);
    return a < b ? -1 : (a > b ? 1 : 0);
}

int compareParts(PointsView a, PointsView b)
{
    if (a.size() != b.size())
        return a.size() < b.size() ? -1 : 1;
    for (size_t i = 0; i < a.size(); ++i)
    {
        checkInterruptAtStep(i);
        if (const int by_x = compareCoordinates(a[i].x, b[i].x))
            return by_x;
        if (const int by_y = compareCoordinates(a[i].y, b[i].y))
            return by_y;
    }
    return 0;
}

/// The order of the types in the normal form of GEOS.
int rankOfType(GeometryType type)
{
    switch (type)
    {
        case GeometryType::Point: return 0;
        case GeometryType::MultiPoint: return 1;
        case GeometryType::LineString: return 2;
        case GeometryType::MultiLineString: return 4;
        case GeometryType::Ring:
        case GeometryType::Box:
        case GeometryType::Polygon: return 5;
        case GeometryType::MultiPolygon: return 6;
    }
    return 0;
}

int compareMembers(const Geometry & a, const Geometry & b)
{
    if (const int by_type = rankOfType(a.type) - rankOfType(b.type))
        return by_type;

    /// The points of a `MultiPoint` are its elements.
    if (a.type == GeometryType::MultiPoint)
    {
        const size_t common = std::min(a.points.size(), b.points.size());
        for (size_t i = 0; i < common; ++i)
        {
            checkInterruptAtStep(i);
            if (const int by_point = compareParts(PointsView(&a.points[i], 1), PointsView(&b.points[i], 1)))
                return by_point;
        }
        return a.points.size() < b.points.size() ? -1 : (a.points.size() > b.points.size() ? 1 : 0);
    }

    const size_t common = std::min(a.partCount(), b.partCount());
    for (size_t i = 0; i < common; ++i)
    {
        checkInterrupt();
        if (const int by_part = compareParts(a.part(i), b.part(i)))
            return by_part;
    }
    return a.partCount() < b.partCount() ? -1 : (a.partCount() > b.partCount() ? 1 : 0);
}

}

Int64 topologicalDimensionOfCollection(const CollectionView & geometry)
{
    Int64 res = 0;
    for (const GeometryView & member : geometry.members)
        res = std::max(res, topologicalDimension(member));
    return res;
}

bool isClosedOfCollection(const CollectionView & geometry)
{
    if (geometry.members.empty())
        return false;
    for (const GeometryView & member : geometry.members)
    {
        checkInterrupt();
        if (!isClosed(member))
            return false;
    }
    return true;
}

bool orderingEqualsOfCollections(const CollectionView & first, const CollectionView & second)
{
    if (first.is_collection != second.is_collection || first.members.size() != second.members.size())
        return false;
    for (size_t i = 0; i < first.members.size(); ++i)
    {
        checkInterrupt();
        if (!orderingEquals(first.members[i], second.members[i]))
            return false;
    }
    return true;
}

void collectOfCollections(const CollectionView & first, const CollectionView & second, GeometryOrCollection & result)
{
    auto single_type = [](const CollectionView & geometry) -> std::optional<GeometryType>
    {
        if (geometry.is_collection)
            return {};
        switch (geometry.members.front().type)
        {
            case GeometryType::Point: return GeometryType::Point;
            case GeometryType::LineString: return GeometryType::LineString;
            case GeometryType::Ring:
            case GeometryType::Box:
            case GeometryType::Polygon: return GeometryType::Polygon;
            default: return {};
        }
    };

    const auto first_type = single_type(first);
    if (first_type && first_type == single_type(second))
    {
        collect(first.members.front(), second.members.front(), result.startGeometry());
        return;
    }

    result.startCollection();
    for (const CollectionView * geometry : {&first, &second})
    {
        for (const GeometryView & member : geometry->members)
        {
            checkInterrupt();
            result.addMember(member.type).assign(member);
        }
    }
}

std::span<const GeometryView> MembersWithMergedPointsAndLines::assign(std::span<const GeometryView> members)
{
    membersOfDimension(members, Dimension::Pointlike, points);
    membersOfDimension(members, Dimension::Linear, lines);

    views.clear();
    for (const GeometryView & member : members)
    {
        checkInterrupt();
        if (member.dimension == Dimension::Areal && !isEmpty(member))
            pushBackWithInterrupt(views, member);
    }
    if (!points.empty())
        pushBackWithInterrupt(views, points.view(points_parts));
    if (!lines.empty())
        pushBackWithInterrupt(views, lines.view(lines_parts));
    return std::span<const GeometryView>(views.data(), views.size());
}

bool collectListOfCollections(std::span<const GeometryView> geometries, GeometryOrCollection & result)
{
    /// Points, lines or polygons, all of one kind.
    bool is_one_kind = true;
    std::optional<Dimension> kind;
    for (const GeometryView & geometry : geometries)
    {
        checkInterrupt();
        const bool is_single = geometry.type != GeometryType::MultiPoint && geometry.type != GeometryType::MultiLineString
            && geometry.type != GeometryType::MultiPolygon;
        if (!is_single || (kind && *kind != geometry.dimension))
        {
            is_one_kind = false;
            break;
        }
        kind = geometry.dimension;
    }
    if (is_one_kind)
        return collectList(geometries, result.startGeometry());

    result.startCollection();
    for (const GeometryView & geometry : geometries)
    {
        checkInterrupt();
        result.addMember(geometry.type).assign(geometry);
    }
    return true;
}

void summaryOfCollection(const CollectionView & geometry, String & result)
{
    if (!geometry.is_collection)
    {
        summary(geometry.members[0], result);
        return;
    }

    result.clear();
    const size_t count = geometry.members.size();
    fmt::format_to(
        std::back_inserter(result), "GeometryCollection[] with {} element{}", count, count == 1 ? ":" : (count == 0 ? "s" : "s:"));

    static constexpr std::string_view ring_line = "   ring ";
    String of_member;
    for (const GeometryView & member : geometry.members)
    {
        checkInterrupt();
        summary(member, of_member);
        result += "\n  ";
        const std::string_view text(of_member);
        for (size_t i = 0; i < text.size(); ++i)
        {
            checkInterruptAtStep(i);
            result += text[i];
            if (text[i] == '\n' && !text.substr(i + 1).starts_with(ring_line))
                result += "  ";
        }
    }
}

void collectionExtractOfCollection(const CollectionView & geometry, GeometryOrCollection & result)
{
    if (!geometry.is_collection)
    {
        collectionExtract(geometry.members.front(), result.startGeometry());
        return;
    }
    if (geometry.members.empty())
    {
        result.startCollection();
        return;
    }

    /// The dimension is the one of the types of the members, the empty ones too.
    Dimension highest = Dimension::Pointlike;
    for (const GeometryView & member : geometry.members)
        highest = std::max(highest, member.dimension);
    membersOfDimension(geometry.members, highest, result.startGeometry());
}

void collectionExtractTypeOfCollection(const CollectionView & geometry, Int64 type, GeometryOrCollection & result)
{
    if (!geometry.is_collection)
    {
        collectionExtractType(geometry.members.front(), type, result.startGeometry());
        return;
    }

    switch (type)
    {
        case 0: collectionExtractOfCollection(geometry, result); return;
        case 1: membersOfDimension(geometry.members, Dimension::Pointlike, result.startGeometry()); return;
        case 2: membersOfDimension(geometry.members, Dimension::Linear, result.startGeometry()); return;
        case 3: membersOfDimension(geometry.members, Dimension::Areal, result.startGeometry()); return;
        default:
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The type of the elements to extract must be 0 (any), 1 (points), 2 (lines) or 3 (polygons), got {}", type);
    }
}

void collectionHomogenizeOfCollection(const CollectionView & geometry, GeometryOrCollection & result)
{
    if (!geometry.is_collection)
    {
        collectionHomogenize(geometry.members.front(), result.startGeometry());
        return;
    }

    /// The groups of the members by the dimension of their types: an empty member is in its group as well.
    result.startCollection();
    for (const Dimension dimension : {Dimension::Pointlike, Dimension::Linear, Dimension::Areal})
    {
        size_t count = 0;
        const GeometryView * only = nullptr;
        for (const GeometryView & member : geometry.members)
        {
            if (member.dimension == dimension)
            {
                ++count;
                only = &member;
            }
        }
        if (count == 0)
            continue;

        Geometry & group = result.addMember(GeometryType::Point);
        membersOfDimension(geometry.members, dimension, group);
        if (group.empty() && count == 1)
            /// The only member of the group has no points: it stays what it is.
            group.assign(*only);
        else
            unwrapSingleElement(group);
    }

    if (result.size == 1)
    {
        std::swap(result.geometry, result.members[0]);
        result.startGeometry();
    }
}

Int64 coordDimOfCollection(const CollectionView &)
{
    return 2;
}

namespace
{

/// A member of a collection is normalized as the same geometry alone is: in the unit of its own coordinates,
/// if they are of an extreme magnitude (the direction of a ring is the sign of an area, which is made of products
/// of coordinates; see `TopologyScaling.h`). The points are only compared with each other.
void normalizeMember(const GeometryView & member, Geometry & result)
{
    if (member.dimension != Dimension::Pointlike)
    {
        if (const int shift = TopologyDetail::extremeShiftOfTwo(TopologyDetail::magnitudeOf(member)); shift != 0) [[unlikely]]
        {
            const TopologyDetail::ShiftedGeometry shifted(member, shift);
            normalize(shifted.view, result);
            TopologyDetail::shiftPoints(result.points, -shift);
            return;
        }
    }
    normalize(member, result);
}

}

void normalizeOfCollection(const CollectionView & geometry, GeometryOrCollection & result)
{
    if (!geometry.is_collection)
    {
        normalize(geometry.members.front(), result.startGeometry());
        return;
    }

    result.startCollection();
    for (const GeometryView & member : geometry.members)
    {
        checkInterrupt();
        normalizeMember(member, result.addMember(member.type));
    }

    /// The descending order; the members that compare equal keep their order.
    const std::span<Geometry> members = result.collection();
    const size_t count = members.size();

    /// A sort of so many members is milliseconds.
    static constexpr size_t max_count_for_plain_sort = 1 << 14;
    if (count <= max_count_for_plain_sort)
    {
        std::stable_sort(members.begin(), members.end(), [](const Geometry & a, const Geometry & b) { return compareMembers(a, b) > 0; });
        return;
    }

    /// A collection can have millions of members. Then it is the numbers of the members that are sorted, with the sort
    /// that looks at the query (a comparison of two short members counts no step of its own), and the members
    /// are put in that order afterwards.
    Vector<size_t> order(count);
    for (size_t i = 0; i < count; ++i)
    {
        checkInterruptAtStep(i);
        order[i] = i;
    }
    interruptibleSort(order.begin(), order.end(), [&](size_t a, size_t b)
    {
        const int compared = compareMembers(members[a], members[b]);
        return compared > 0 || (compared == 0 && a < b);
    });

    Vector<Geometry> sorted(count);
    checkInterruptAfterPass(count);
    for (size_t i = 0; i < count; ++i)
    {
        checkInterrupt();
        std::swap(sorted[i], members[order[i]]);
    }
    for (size_t i = 0; i < count; ++i)
    {
        checkInterrupt();
        std::swap(members[i], sorted[i]);
    }
}

}
