#include <Common/Geometry/MakeValid.h>

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/MakeValidRing.h>
#include <Common/Geometry/MessageExcerpt.h>
#include <Common/Geometry/Polygonize.h>
#include <Common/Geometry/Relation.h>
#include <Common/Geometry/TopologyOverlay.h>
#include <Common/Geometry/TopologyScaling.h>
#include <Common/Geometry/ValidityOGC.h>

#include <algorithm>
#include <cmath>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace Geo
{

namespace
{

bool isFinite(const Point & point)
{
    return std::isfinite(point.x) && std::isfinite(point.y);
}

bool allFinite(PointsView points)
{
    bool has_other = false;
    forEachWithInterrupt(points, [&](const Point & point) { has_other |= !isFinite(point); });
    return !has_other;
}

bool hasTwoDifferentPoints(PointsView points)
{
    for (size_t i = 1; i < points.size(); ++i)
    {
        checkInterruptAtStep(i);
        if (!(points[i] == points[0]))
            return true;
    }
    return false;
}

char lowerASCII(char c)
{
    return c >= 'A' && c <= 'Z' ? static_cast<char>(c - 'A' + 'a') : c;
}

/// `lower` is in lower case.
bool equalsIgnoreCase(std::string_view text, std::string_view lower)
{
    if (text.size() != lower.size())
        return false;
    for (size_t i = 0; i < text.size(); ++i)
        if (lowerASCII(text[i]) != lower[i])
            return false;
    return true;
}

void appendWithoutRepeatedPoints(PointsView points, Vector<Point> & out)
{
    const size_t start = out.size();
    for (size_t i = 0; i < points.size(); ++i)
    {
        checkInterruptAtStep(i);
        if (out.size() == start || !(out.back() == points[i]))
            out.push_back(points[i]);
    }
}

/// The rings of the polygons of an areal geometry as the parts of a view, after the ones that are in `parts`.
void appendParts(const Geometry & geometry, Vector<Part> & parts)
{
    const Point * data = geometry.points.data();
    for (size_t polygon = 0; polygon < geometry.polygonCount(); ++polygon)
    {
        const size_t begin = geometry.polygonBegin(polygon);
        const size_t end = geometry.polygonEnd(polygon);
        for (size_t i = begin; i < end; ++i)
        {
            checkInterruptAtStep(i);
            parts.push_back(Part{data + geometry.partBegin(i), geometry.partEnd(i) - geometry.partBegin(i), i == begin});
        }
    }
}

size_t segmentCount(const Geometry & geometry)
{
    return geometry.points.size() - geometry.partCount();
}

bool isAreal(const Geometry & geometry)
{
    return dimensionOf(geometry.type) == Dimension::Areal;
}

}

MakeValidOptions parseMakeValidOptions(std::string_view parameters)
{
    MakeValidOptions options;
    bool has_method = false;
    bool has_keep_collapsed = false;

    /// The text is not limited in length, and an entry can be given many times: the characters are the steps
    /// of the parse, so that a long text does not keep the query running after it has to stop.
    size_t position = 0;
    while (position < parameters.size())
    {
        if (parameters[position] == ' ')
        {
            checkInterruptAtStep(position);
            ++position;
            continue;
        }
        /// An entry can be long as well: it is searched for its end and for its '=' in blocks, with a look at the query
        /// between them, and not by `find`, which would go through all of it at once.
        const size_t end = findIndexWithInterrupt(position, parameters.size(), [&](size_t i) { return parameters[i] == ' '; });
        const std::string_view entry = parameters.substr(position, end - position);
        checkInterrupt(entry.size());
        position = end;

        const size_t separator = findIndexWithInterrupt(0, entry.size(), [&](size_t i) { return entry[i] == '='; });
        if (separator == entry.size())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "The entry '{}' of the parameters of `makeValid` has no '='", excerptForMessage(entry));
        const std::string_view name = entry.substr(0, separator);
        const std::string_view value = entry.substr(separator + 1);

        /// Only the first entry with a name counts, and only it is checked, as in PostGIS.
        if (equalsIgnoreCase(name, "method") && !has_method)
        {
            has_method = true;
            if (equalsIgnoreCase(value, "linework"))
                options.method = MakeValidMethod::Linework;
            else if (equalsIgnoreCase(value, "structure"))
                options.method = MakeValidMethod::Structure;
            else
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Unsupported value '{}' of the parameter 'method' of `makeValid`: it must be 'linework' or 'structure'",
                    excerptForMessage(value));
        }
        else if (equalsIgnoreCase(name, "keepcollapsed") && !has_keep_collapsed)
        {
            has_keep_collapsed = true;
            if (equalsIgnoreCase(value, "true"))
                options.keep_collapsed = true;
            else if (equalsIgnoreCase(value, "false"))
                options.keep_collapsed = false;
            else
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Unsupported value '{}' of the parameter 'keepcollapsed' of `makeValid`: it must be 'true' or 'false'",
                    excerptForMessage(value));
        }
    }
    return options;
}

struct MakeValidWorkspace::Impl
{
    OverlayEngine engine;
    ValidityWorkspace validity;
    RelationWorkspace relation;

    /// The copy of the argument without the points that are not finite and with closed rings, if it had to be made.
    Geometry cleaned;
    Vector<Part> cleaned_parts;

    /// The points that rings and lines have collapsed to.
    Vector<Point> collapsed_points;

    /// For the method `Linework`.
    PolygonizeWorkspace polygonize_workspace;
    Geometry lines;
    Geometry area;
    Geometry boundary;
    Geometry scratch;
    Vector<Part> parts_a;
    Vector<Part> parts_b;

    /// For the method `Structure`.
    MakeValidDetail::RingFixer ring_fixer;
    Vector<Point> coordinates;
    Geometry fixed_shell;
    Geometry holes_union;
    Geometry polygon_with_holes;
    Geometry collapsed_lines;
    /// The holes of the polygon that is being fixed, made valid; then the fixed polygons of a multi-polygon.
    Vector<Geometry> fixed_holes;
    Vector<Geometry> fixed_polygons;
    size_t fixed_polygon_count = 0;
    /// Of the polygon that was fixed last: its exterior ring has not collapsed.
    bool shell_has_area = false;
    Vector<UInt32> true_holes;
    Vector<UInt32> outer_holes;
    Vector<Part> list_parts;
    Vector<size_t> list_ends;
    Vector<GeometryType> list_types;
    Vector<GeometryView> list_views;

    GeometryView normalize(const GeometryView & geometry);

    void lineworkLinear(const GeometryView & input, Geometry & result);
    void lineworkAreal(const GeometryView & input, Geometry & result);
    void writeCollapsedPointsOfLinework(bool is_multi, Geometry & result);

    void structureLinear(const GeometryView & input, bool keep_collapsed, Geometry & result);
    void structureAreal(const GeometryView & input, bool keep_collapsed, Geometry & result);
    bool fixPolygon(std::span<const Part> rings, bool keep_collapsed, Geometry & fixed);

    void startList();
    void addToList(const Geometry & geometry);
    std::span<const GeometryView> finishList();

    void run(const GeometryView & geometry, const MakeValidOptions & options, Geometry & result);
};

/// The geometry without the points that have a coordinate that is not finite, and with every ring closed.
/// It is the geometry itself if nothing has to be changed.
GeometryView MakeValidWorkspace::Impl::normalize(const GeometryView & geometry)
{
    const bool is_areal = geometry.dimension == Dimension::Areal;
    bool is_normal = true;
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        if (!allFinite(part.points()) || (is_areal && part.size != 0 && !(part.data[0] == part.data[part.size - 1])))
        {
            is_normal = false;
            break;
        }
    }
    if (is_normal)
        return geometry;

    cleaned.clear(geometry.type == GeometryType::Box ? GeometryType::Ring : geometry.type);
    bool polygon_is_open = false;
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        const size_t start = cleaned.points.size();
        for (size_t i = 0; i < part.size; ++i)
        {
            checkInterruptAtStep(i);
            if (isFinite(part.data[i]))
                cleaned.points.push_back(part.data[i]);
        }
        if (is_areal && cleaned.points.size() > start && !(cleaned.points[start] == cleaned.points.back()))
            cleaned.points.push_back(Point(cleaned.points[start]));

        if (cleaned.type == GeometryType::MultiPolygon)
        {
            if (part.starts_polygon && polygon_is_open)
                cleaned.endPolygon();
            polygon_is_open = true;
        }
        if (cleaned.hasParts())
            cleaned.endPart();
    }
    if (polygon_is_open)
        cleaned.endPolygon();
    return cleaned.view(cleaned_parts);
}

void MakeValidWorkspace::Impl::startList()
{
    list_parts.clear();
    list_ends.clear();
    list_types.clear();
}

void MakeValidWorkspace::Impl::addToList(const Geometry & geometry)
{
    appendParts(geometry, list_parts);
    list_ends.push_back(list_parts.size());
    list_types.push_back(geometry.type);
}

/// The views are made when all geometries are in the list: the list of the parts does not move any more.
std::span<const GeometryView> MakeValidWorkspace::Impl::finishList()
{
    list_views.clear();
    for (size_t i = 0; i < list_ends.size(); ++i)
    {
        checkInterruptAtStep(i);
        const size_t begin = i == 0 ? 0 : list_ends[i - 1];
        list_views.push_back(
            GeometryView{Dimension::Areal, std::span<const Part>(list_parts.data() + begin, list_ends[i] - begin), list_types[i]});
    }
    return std::span<const GeometryView>(list_views.data(), list_views.size());
}

/// The points that the rings of one point are, as PostGIS lists them: the first one, and then the other ones
/// without repetitions in the order of their coordinates.
void MakeValidWorkspace::Impl::writeCollapsedPointsOfLinework(bool is_multi, Geometry & result)
{
    result.clear(GeometryType::MultiPoint);
    if (collapsed_points.empty())
        return;
    const Point first = collapsed_points[0];
    interruptibleSort(
        collapsed_points.begin(),
        collapsed_points.end(),
        [](const Point & a, const Point & b) { return a.x < b.x || (a.x == b.x && a.y < b.y); });
    result.add(first);
    for (size_t i = 0; i < collapsed_points.size(); ++i)
    {
        checkInterruptAtStep(i);
        if (!(collapsed_points[i] == first) && (i == 0 || !(collapsed_points[i] == collapsed_points[i - 1])))
            result.add(collapsed_points[i]);
    }
    if (!is_multi)
        result.unwrapSingle();
}

/// A line of one point becomes a point. If there are lines of two points and more, they are the result:
/// every one of them is united with itself, as in PostGIS, which cuts it at the points where it crosses itself
/// (but not where it crosses the other lines) and removes the parts that it passes twice.
void MakeValidWorkspace::Impl::lineworkLinear(const GeometryView & input, Geometry & result)
{
    const bool is_multi = input.type == GeometryType::MultiLineString;
    result.clear(GeometryType::MultiLineString);
    collapsed_points.clear();
    for (const Part & part : input.parts)
    {
        checkInterrupt();
        if (part.size == 0)
            continue;
        if (!hasTwoDifferentPoints(part.points()))
        {
            collapsed_points.push_back(part.data[0]);
            continue;
        }
        const GeometryView line{Dimension::Linear, std::span<const Part>(&part, 1), GeometryType::LineString};
        engine.unaryUnion(line, 0, scratch);
        for (size_t i = 0; i < scratch.partCount(); ++i)
        {
            checkInterrupt();
            result.addPart(scratch.part(i));
        }
    }

    if (!result.part_ends.empty())
    {
        if (!is_multi)
            result.unwrapSingle();
        return;
    }

    /// The points are listed as they are, repeated ones too: every line is repaired alone.
    result.clear(is_multi ? GeometryType::MultiPoint : GeometryType::Point);
    result.add(PointsView(collapsed_points.data(), collapsed_points.size()));
    if (!is_multi && result.points.size() > 1)
        result.type = GeometryType::MultiPoint;
}

void MakeValidWorkspace::Impl::lineworkAreal(const GeometryView & input, Geometry & result)
{
    const bool is_multi = input.type == GeometryType::MultiPolygon;

    /// The rings as lines; a ring of one point is a point.
    boundary.clear(GeometryType::MultiLineString);
    collapsed_points.clear();
    for (const Part & part : input.parts)
    {
        checkInterrupt();
        if (part.size == 0)
            continue;
        if (!hasTwoDifferentPoints(part.points()))
            collapsed_points.push_back(part.data[0]);
        else
            boundary.addPart(part.points());
    }

    lines.clear(GeometryType::LineString);
    if (!boundary.part_ends.empty())
        engine.unaryUnion(boundary.view(parts_a), 0, lines);

    /// The area of the lines; then the area of the lines that are not on the boundary of it, and so on:
    /// the result is the symmetric difference of these areas.
    result.clear(GeometryType::Polygon);
    bool has_area = false;
    while (!lines.empty())
    {
        /// The area as `ST_BuildArea` builds it (`Polygonize.h`). The lines that only divide the area into faces
        /// do not change it: they are left for the next step.
        polygonize_workspace.buildArea(engine, lines.view(parts_a), area);
        if (area.empty())
            break;

        /// Every segment of the boundary of the area is a segment of the lines, so if the numbers are equal,
        /// no line is left. Otherwise every step takes segments away from the lines, so the steps end.
        const size_t segments_before = segmentCount(lines);
        const bool is_last = segmentCount(area) == segments_before;
        if (!is_last)
        {
            boundary.clear(GeometryType::MultiLineString);
            for (size_t i = 0; i < area.partCount(); ++i)
            {
                checkInterrupt();
                boundary.addPart(area.part(i));
            }
            engine.overlay(lines.view(parts_a), boundary.view(parts_b), OverlayOperation::Difference, 0, scratch);
            std::swap(lines, scratch);
        }

        if (!has_area)
            std::swap(result, area);
        else
        {
            engine.overlay(result.view(parts_a), area.view(parts_b), OverlayOperation::SymDifference, 0, scratch);
            std::swap(result, scratch);
            /// If only parts without a width are left, the overlay returns them as lines: there is no area then.
            if (!isAreal(result))
                result.clear(GeometryType::Polygon);
        }
        has_area = true;

        if (is_last)
        {
            lines.clear(GeometryType::LineString);
            break;
        }
        if (segmentCount(lines) >= segments_before)
            break;
    }

    if (!result.empty())
    {
        if (is_multi)
            result.wrapInMulti();
        return;
    }

    if (!lines.empty())
    {
        std::swap(result, lines);
        if (is_multi)
            result.wrapInMulti();
        return;
    }

    if (!collapsed_points.empty())
    {
        writeCollapsedPointsOfLinework(is_multi, result);
        return;
    }

    result.clear(is_multi ? GeometryType::MultiPolygon : GeometryType::Polygon);
}

void MakeValidWorkspace::Impl::structureLinear(const GeometryView & input, bool keep_collapsed, Geometry & result)
{
    const bool is_multi = input.type == GeometryType::MultiLineString;
    result.clear(GeometryType::MultiLineString);
    collapsed_points.clear();
    for (const Part & part : input.parts)
    {
        checkInterrupt();
        const size_t start = result.points.size();
        appendWithoutRepeatedPoints(part.points(), result.points);
        if (result.points.size() >= start + 2)
        {
            result.endPart();
            continue;
        }
        if (result.points.size() == start + 1 && keep_collapsed)
            collapsed_points.push_back(result.points[start]);
        result.points.resize(start);
    }

    if (!result.part_ends.empty())
    {
        if (!is_multi)
            result.unwrapSingle();
        return;
    }

    if (collapsed_points.empty())
    {
        result.clear(is_multi ? GeometryType::MultiLineString : GeometryType::LineString);
        return;
    }

    result.clear(is_multi ? GeometryType::MultiPoint : GeometryType::Point);
    result.add(PointsView(collapsed_points.data(), collapsed_points.size()));
}

/// What `GeometryFixer.fixPolygonElement` of JTS does. Returns whether the polygon has an area. If it has not,
/// the lines that are left of it are remembered: the exterior ring that has collapsed, if `keep_collapsed` is set
/// (or the point, if it has collapsed to a point), or the lines that are left when the holes are subtracted.
bool MakeValidWorkspace::Impl::fixPolygon(std::span<const Part> rings, bool keep_collapsed, Geometry & fixed)
{
    fixed.clear(GeometryType::Polygon);
    shell_has_area = false;
    if (rings.empty() || rings[0].size == 0)
        return false;

    ring_fixer.fix(rings[0].points(), engine, validity, fixed_shell);
    shell_has_area = !fixed_shell.empty();
    if (!shell_has_area)
    {
        if (keep_collapsed)
        {
            coordinates.clear();
            appendWithoutRepeatedPoints(rings[0].points(), coordinates);
            if (coordinates.size() == 1)
                collapsed_points.push_back(coordinates[0]);
            else
                collapsed_lines.addPart(PointsView(coordinates.data(), coordinates.size()));
        }
        return false;
    }

    /// The holes that have a common point with the exterior ring are subtracted from it;
    /// the other ones become polygons, and the ones without an area are among them, as in JTS.
    true_holes.clear();
    outer_holes.clear();
    size_t hole_count = 0;
    for (size_t i = 1; i < rings.size(); ++i)
    {
        checkInterrupt();
        if (rings[i].size == 0)
            continue;
        if (fixed_holes.size() <= hole_count)
        {
            growIfFullWithInterrupt(fixed_holes);
            fixed_holes.emplace_back();
        }
        Geometry & hole = fixed_holes[hole_count];
        ring_fixer.fix(rings[i].points(), engine, validity, hole);
        if (!hole.empty()
            && Relation::test(RelationPredicate::Intersects, fixed_shell.view(parts_a), hole.view(parts_b), relation))
            true_holes.push_back(static_cast<UInt32>(hole_count));
        else
            outer_holes.push_back(static_cast<UInt32>(hole_count));
        ++hole_count;
    }

    if (hole_count == 0)
    {
        std::swap(fixed, fixed_shell);
        return true;
    }

    Geometry * with_holes = &fixed_shell;
    if (!true_holes.empty())
    {
        const Geometry * subtracted = &fixed_holes[true_holes[0]];
        if (true_holes.size() > 1)
        {
            startList();
            for (const UInt32 hole : true_holes)
            {
                checkInterrupt();
                addToList(fixed_holes[hole]);
            }
            engine.unionAll(finishList(), 0, holes_union);
            subtracted = &holes_union;
        }
        engine.overlay(fixed_shell.view(parts_a), subtracted->view(parts_b), OverlayOperation::Difference, 0, polygon_with_holes);
        with_holes = &polygon_with_holes;
    }

    /// When the holes cover the exterior ring but for a part without a width, the difference is that part as lines
    /// (the overlay returns them if nothing else is left, as in PostGIS). They are the result if there is no area.
    const bool has_area = !with_holes->empty() && isAreal(*with_holes);
    const bool has_lines = !with_holes->empty() && !has_area;

    startList();
    for (const UInt32 hole : outer_holes)
    {
        checkInterrupt();
        if (!fixed_holes[hole].empty())
            addToList(fixed_holes[hole]);
    }
    if (has_area)
        addToList(*with_holes);

    if (list_ends.empty())
    {
        if (has_lines)
        {
            for (size_t i = 0; i < with_holes->partCount(); ++i)
            {
                checkInterrupt();
                collapsed_lines.addPart(with_holes->part(i));
            }
        }
        return false;
    }

    /// Without holes outside of the exterior ring the difference is the result as it is. With them it is united
    /// with them, and a hole without an area is one of them: the union with nothing changes no area, but it can
    /// change the order of the polygons, and PostGIS does it.
    if (outer_holes.empty())
    {
        std::swap(fixed, *with_holes);
        return true;
    }
    engine.unionAll(finishList(), 0, fixed);
    return !fixed.empty();
}

void MakeValidWorkspace::Impl::structureAreal(const GeometryView & input, bool keep_collapsed, Geometry & result)
{
    const bool is_multi = input.type == GeometryType::MultiPolygon;
    collapsed_points.clear();
    collapsed_lines.clear(GeometryType::MultiLineString);
    fixed_polygon_count = 0;
    shell_has_area = false;

    size_t begin = 0;
    while (begin < input.parts.size())
    {
        checkInterrupt();
        size_t end = begin + 1;
        while (end < input.parts.size() && !input.parts[end].starts_polygon)
            ++end;
        checkInterruptAfterPass(end - begin);
        if (fixed_polygons.size() <= fixed_polygon_count)
        {
            /// A multipolygon can have millions of polygons: the array of them, when it is full, moves all of them
            /// to its new memory, which is a pass over gigabytes.
            growIfFullWithInterrupt(fixed_polygons);
            fixed_polygons.emplace_back();
        }
        if (fixPolygon(input.parts.subspan(begin, end - begin), keep_collapsed, fixed_polygons[fixed_polygon_count]))
            ++fixed_polygon_count;
        begin = end;
    }

    if (!is_multi)
    {
        /// A polygon: the result is what it has become, as it is.
        if (fixed_polygon_count != 0)
            std::swap(result, fixed_polygons[0]);
        else if (!collapsed_lines.part_ends.empty())
        {
            std::swap(result, collapsed_lines);
            result.unwrapSingle();
        }
        else if (!collapsed_points.empty())
        {
            result.clear(GeometryType::Point);
            result.add(collapsed_points[0]);
        }
        else if (keep_collapsed && !shell_has_area)
            /// The exterior ring is kept as a line, and the line of an empty ring is empty: the same as in PostGIS.
            result.clear(GeometryType::LineString);
        else
            result.clear(GeometryType::Polygon);
        return;
    }

    /// A multi-polygon: the union of what its polygons have become.
    if (fixed_polygon_count != 0)
    {
        startList();
        for (size_t i = 0; i < fixed_polygon_count; ++i)
        {
            checkInterrupt();
            addToList(fixed_polygons[i]);
        }
        engine.unionAll(finishList(), 0, result);
        result.wrapInMulti();
    }
    else if (!collapsed_lines.part_ends.empty())
    {
        engine.unaryUnion(collapsed_lines.view(parts_a), 0, result);
        result.wrapInMulti();
    }
    else if (!collapsed_points.empty())
    {
        interruptibleSort(
            collapsed_points.begin(),
            collapsed_points.end(),
            [](const Point & a, const Point & b) { return a.x < b.x || (a.x == b.x && a.y < b.y); });
        result.clear(GeometryType::MultiPoint);
        for (size_t i = 0; i < collapsed_points.size(); ++i)
        {
            checkInterruptAtStep(i);
            if (i == 0 || !(collapsed_points[i] == collapsed_points[i - 1]))
                result.add(collapsed_points[i]);
        }
    }
    else
        result.clear(GeometryType::MultiPolygon);
}

void MakeValidWorkspace::Impl::run(const GeometryView & geometry, const MakeValidOptions & options, Geometry & result)
{
    const GeometryView input = normalize(geometry);

    /// Points are always valid, and a valid geometry is returned as it is by `method=linework`; the check of validity
    /// looks at the magnitude of the coordinates itself.
    if (input.dimension == Dimension::Pointlike
        || (options.method == MakeValidMethod::Linework && checkValidity(input, false, validity).valid))
    {
        result.assign(input);
        return;
    }

    /// The crossings of the segments are made of products of three coordinates: coordinates of extreme magnitudes
    /// are moved to the usual ones and back (`TopologyScaling.h`). It is the magnitude of the points that are left:
    /// a NaN or an infinity among the points that were removed is no magnitude. The copy is made before the next call
    /// puts its geometry into the memory that `input` can refer to.
    if (const int shift = TopologyDetail::extremeShift(TopologyDetail::magnitudeOf(input)); shift != 0) [[unlikely]]
    {
        const TopologyDetail::ShiftedGeometry shifted(input, shift);
        run(shifted.view, options, result);
        TopologyDetail::shiftPoints(result.points, -shift);
        return;
    }

    if (options.method == MakeValidMethod::Linework)
    {
        if (input.dimension == Dimension::Linear)
            lineworkLinear(input, result);
        else
            lineworkAreal(input, result);
        return;
    }

    switch (input.dimension)
    {
        case Dimension::Pointlike:
            result.assign(input);
            break;
        case Dimension::Linear:
            structureLinear(input, options.keep_collapsed, result);
            break;
        case Dimension::Areal:
            structureAreal(input, options.keep_collapsed, result);
            break;
    }
}

MakeValidWorkspace::MakeValidWorkspace() : impl(std::make_unique<Impl>())
{
}

MakeValidWorkspace::~MakeValidWorkspace() = default;

void MakeValidWorkspace::makeValid(const GeometryView & geometry, const MakeValidOptions & options, Geometry & result)
{
    impl->run(geometry, options, result);
}

void makeValid(const GeometryView & geometry, Geometry & result)
{
    MakeValidWorkspace().makeValid(geometry, MakeValidOptions{}, result);
}

void makeValid(const GeometryView & geometry, std::string_view parameters, Geometry & result)
{
    MakeValidWorkspace().makeValid(geometry, parseMakeValidOptions(parameters), result);
}

}

}
