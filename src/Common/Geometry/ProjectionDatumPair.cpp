#include <Common/Geometry/ProjectionDatumPair.h>

#include <Common/Geometry/ProjectionMath.h>

#include <algorithm>
#include <cmath>

namespace DB::Geo
{

namespace
{

using namespace ProjectionMath;

using Operation = ProjectionPairOperation;
using System = ProjectionPairSystem;

constexpr UInt16 none = 65535;
constexpr ProjectionExtent world{-180, -90, 180, 90};

/// The areas are compared as PROJ compares them: an area with `west > east` crosses the antimeridian, the whole range
/// of the longitudes is special, areas that only touch along a meridian do not intersect, and the ones that touch
/// along a parallel do.

bool isWorld(const ProjectionExtent & area)
{
    return area.west == -180 && area.south == -90 && area.east == 180 && area.north == 90;
}

/// Is `inner` inside of `outer`?
bool contains(const ProjectionExtent & outer, const ProjectionExtent & inner)
{
    if (!(outer.south <= inner.south && outer.north >= inner.north))
        return false;
    if (outer.west == -180 && outer.east == 180)
        return inner.west != inner.east;
    if (inner.west == -180 && inner.east == 180)
        return false;
    if (outer.west < outer.east)
        return inner.west < inner.east && outer.west <= inner.west && outer.east >= inner.east;
    if (inner.west < inner.east)
        return inner.west >= outer.west || inner.east <= outer.east;
    return outer.west <= inner.west && outer.east >= inner.east;
}

bool intersects(const ProjectionExtent & a, const ProjectionExtent & b)
{
    if (a.north < b.south || a.south > b.north)
        return false;
    if (a.west == -180 && a.east == 180 && b.west > b.east)
        return true;
    if (b.west == -180 && b.east == 180 && a.west > a.east)
        return true;
    if (a.west <= a.east)
    {
        if (b.west <= b.east)
            return std::max(a.west, b.west) < std::min(a.east, b.east);
        if (b.west > 180 || b.east < -180)
            return false;
        return intersects(a, ProjectionExtent{b.west, b.south, 180, b.north})
            || intersects(a, ProjectionExtent{-180, b.south, b.east, b.north});
    }
    if (b.west <= b.east)
        return intersects(b, a);
    return true;
}

/// The intersection of two areas as one area: if it is two pieces on the two sides of the antimeridian, the wider one.
/// Returns false if the areas do not intersect.
bool intersection(const ProjectionExtent & a, const ProjectionExtent & b, ProjectionExtent & res)
{
    if (a.north < b.south || a.south > b.north)
        return false;
    const Float64 south = std::max(a.south, b.south);
    const Float64 north = std::min(a.north, b.north);
    if (a.west == -180 && a.east == 180 && b.west > b.east)
    {
        res = ProjectionExtent{b.west, south, b.east, north};
        return true;
    }
    if (b.west == -180 && b.east == 180 && a.west > a.east)
    {
        res = ProjectionExtent{a.west, south, a.east, north};
        return true;
    }
    if (a.west <= a.east)
    {
        if (b.west <= b.east)
        {
            const Float64 west = std::max(a.west, b.west);
            const Float64 east = std::min(a.east, b.east);
            if (!(west < east))
                return false;
            res = ProjectionExtent{west, south, east, north};
            return true;
        }
        if (b.west > 180 || b.east < -180)
            return false;
        ProjectionExtent first{};
        ProjectionExtent second{};
        const bool has_first = intersection(a, ProjectionExtent{b.west, b.south, 180, b.north}, first);
        const bool has_second = intersection(a, ProjectionExtent{-180, b.south, b.east, b.north}, second);
        if (!has_first && !has_second)
            return false;
        if (!has_first)
            res = second;
        else if (!has_second)
            res = first;
        else
            res = first.east - first.west > second.east - second.west ? first : second;
        return true;
    }
    if (b.west <= b.east)
        return intersection(b, a, res);
    res = ProjectionExtent{std::max(a.west, b.west), south, std::min(a.east, b.east), north};
    return true;
}

/// The measure by which PROJ compares the areas: the difference of the longitudes by the difference of the sines
/// of the latitudes.
Float64 pseudoArea(const ProjectionExtent & area)
{
    Float64 east = area.east;
    if (area.west > east)
        east += 360;
    return (east - area.west) * (std::sin(area.north * DEG_TO_RAD) - std::sin(area.south * DEG_TO_RAD));
}

/// An area of use with what PROJ reads in its description.
struct Area
{
    ProjectionExtent box = world;
    bool offshore = false;
    bool unnamed = false;
    bool exists = false;
};

/// The intersection of two areas of use as PROJ takes it: the one that is inside the other with its description,
/// or else a new area without a description.
Area intersectAreas(const Area & a, const Area & b)
{
    if (!a.exists || !b.exists)
        return Area{};
    if (contains(a.box, b.box))
        return b;
    if (contains(b.box, a.box))
        return a;
    Area res;
    res.unnamed = true;
    res.exists = intersection(a.box, b.box, res.box);
    return res;
}

Area areaOf(const ProjectionExtent & box)
{
    Area res;
    res.box = box;
    res.exists = true;
    return res;
}

const System * findSystem(Int32 code)
{
    const std::span<const System> systems = builtinProjectionPairSystems();
    const auto it = std::lower_bound(
        systems.begin(), systems.end(), code, [](const System & system, Int32 value) { return system.code < value; });
    if (it == systems.end() || it->code != code)
        return nullptr;
    return &*it;
}

std::span<const UInt16> operationsOf(const System & system)
{
    return builtinProjectionPairOperationIndex().subspan(system.first_operation, system.operation_count);
}

const ProjectionExtent & extentOf(const Operation & operation)
{
    return builtinProjectionExtents()[operation.extent];
}

/// A transformation of the table that is applied forwards or backwards.
struct Leg
{
    const Operation * operation = nullptr;
    bool inverse = false;
};

/// A transformation by parameters that changes nothing.
bool isNull(const Operation & operation)
{
    return operation.kind == Operation::PARAMETERS && operation.parameters == none;
}

/// A candidate with everything that the order of preference of PROJ looks at.
struct Found
{
    /// The transformations of the registry as they were found: one, or two through a third system.
    Leg legs[2];
    size_t leg_count = 0;
    /// The transformations whose areas, accuracies and names make the ones of the candidate: a concatenated operation
    /// of the registry is one of them only when it is the whole candidate between two geographic systems;
    /// in a longer chain PROJ takes it apart into its steps.
    Leg parts[4];
    size_t part_count = 0;
    /// The transformations by parameters that are applied.
    Leg steps[4];
    size_t step_count = 0;

    Area area;
    Float64 accuracy = -1;
    /// The area of the intersection with the area of interest.
    Float64 sort_area = 0;
    bool ballpark = false;
    bool grids = false;
    bool applicable = true;
    bool replaced = false;
    bool ensemble_null = false;
    bool etrf2000 = false;
    bool generic = false;
    bool priority = false;
    /// The number of the operations in the candidate, and the same with an operation that has an identifier as one.
    size_t operation_count = 1;
    size_t transformation_count = 1;
    /// The number of the steps of the pipeline that PROJ makes of the candidate; 0 if it is not known.
    size_t pipeline_steps = 1;
    /// The length of the name and the places of the names of the parts in the order of the names.
    size_t name_size = 0;
    UInt16 name_key[4] = {0, 0, 0, 0};
    /// A transformation between the two projected systems themselves; the candidate has no legs then.
    const ProjectionPlanarOperation * planar = nullptr;
    bool planar_inverse = false;
};

bool sameName(const Found & a, const Found & b)
{
    return a.name_size == b.name_size && a.part_count == b.part_count && std::equal(a.name_key, a.name_key + 4, b.name_key);
}

class Search
{
public:
    Search(const System & source_, const System & target_, const ProjectionExtent & source_area, const ProjectionExtent & target_area,
        bool projected_, Int32 source_system_, Int32 target_system_)
        : source(source_), target(target_), extent1(source_area), extent2(target_area)
        /// The area of interest of PROJ: the smaller of the areas of use of the two systems.
        , area_of_interest(pseudoArea(source_area) < pseudoArea(target_area) ? source_area : target_area)
        , projected(projected_), equivalent_ellipsoids(source_.ellipsoid == target_.ellipsoid)
        , source_system(source_system_), target_system(target_system_)
    {
        national = (source.flags & System::NATIONAL_ETRS89) && (target.flags & System::NATIONAL_ETRS89);
    }

    /// The list of PROJ for one setting of the use of the grids.
    Vector<Found> operations();

    /// False: the transformations by grids are left out of the search, as PROJ does when it repeats the search
    /// after it has found nothing that it can apply.
    bool known_grids = true;

private:
    Found make(const Leg * legs, size_t leg_count) const;
    [[nodiscard]] size_t pipelineSteps(const Found & found) const;
    [[nodiscard]] bool superseded(const Operation & operation, const Vector<UInt16> & present, bool direct_query) const;
    void direct(Int32 from, Int32 to, Vector<Leg> & legs) const;
    void pivots(Vector<Found> & res) const;
    void planar(Vector<Found> & res) const;
    Vector<Found> filterArea(const Vector<Found> & found, bool strict);
    bool perfect(const Vector<Found> & found);
    [[nodiscard]] bool tooSmall(const Vector<Found> & found) const;
    bool fromRegistry(Vector<Found> & res);
    [[nodiscard]] int compare(const Found & a, const Found & b) const;

    const System & source;
    const System & target;
    ProjectionExtent extent1;
    ProjectionExtent extent2;
    ProjectionExtent area_of_interest;
    bool projected;
    /// PROJ takes the ellipsoids of the two systems as one.
    bool equivalent_ellipsoids;
    /// The codes of the two systems that are transformed, if they were given by the codes.
    Int32 source_system;
    Int32 target_system;
    /// Both systems are national realizations of ETRS89.
    bool national = false;
    /// A candidate without grids covers the whole area of interest.
    bool covered = false;
};

Found Search::make(const Leg * legs, size_t leg_count) const
{
    const std::span<const Operation> operations = builtinProjectionPairOperations();
    Found found;
    found.leg_count = leg_count;
    const bool whole = leg_count == 1 && !projected;
    for (size_t i = 0; i < leg_count; ++i)
    {
        const Leg & leg = legs[i];
        found.legs[i] = leg;
        const Operation & operation = *leg.operation;
        if (operation.kind != Operation::CONCATENATED)
        {
            found.parts[found.part_count] = leg;
            ++found.part_count;
            found.steps[found.step_count] = leg;
            ++found.step_count;
            continue;
        }
        Leg sub[2] = {
            Leg{&operations[operation.steps[0]], ((operation.flags & Operation::FIRST_STEP_INVERSE) != 0) != leg.inverse},
            Leg{&operations[operation.steps[1]], ((operation.flags & Operation::SECOND_STEP_INVERSE) != 0) != leg.inverse}};
        if (leg.inverse)
            std::swap(sub[0], sub[1]);
        if (whole)
        {
            found.parts[found.part_count] = leg;
            ++found.part_count;
        }
        else
        {
            found.parts[found.part_count] = sub[0];
            ++found.part_count;
            found.parts[found.part_count] = sub[1];
            ++found.part_count;
        }
        found.steps[found.step_count] = sub[0];
        ++found.step_count;
        found.steps[found.step_count] = sub[1];
        ++found.step_count;
    }

    for (size_t i = 0; i < found.part_count; ++i)
    {
        const Operation & operation = *found.parts[i].operation;
        found.grids = found.grids || operation.kind == Operation::GRID;
        found.applicable = found.applicable
            && (operation.kind == Operation::PARAMETERS || operation.kind == Operation::CONCATENATED);
        found.ensemble_null = found.ensemble_null || (found.part_count > 1 && (operation.flags & Operation::ENSEMBLE_NULL));
        found.etrf2000 = found.etrf2000 || (operation.flags & Operation::ETRF2000);
        found.generic = found.generic || (operation.flags & Operation::GENERIC_ETRS89);
        found.priority = found.priority || (operation.flags & Operation::PRIORITY);
        found.name_size += operation.name_size + (found.parts[i].inverse ? 11 : 0) + (i ? 3 : 0);
        found.name_key[i] = found.parts[i].inverse ? operation.inverse_name_rank : operation.name_rank;

        Area area = areaOf(extentOf(operation));
        area.offshore = operation.flags & Operation::OFFSHORE;
        area.unnamed = operation.flags & Operation::UNNAMED;
        found.area = i == 0 ? area : intersectAreas(found.area, area);
    }
    found.replaced = found.part_count == 1 && (found.parts[0].operation->flags & Operation::REPLACED);

    /// The accuracy is the sum of the accuracies. The exception of PROJ: between two national realizations of ETRS89
    /// through ETRS89 or an ETRF, if one of the two transformations changes nothing, it is the worse of the two.
    const auto changes_nothing = [](const Operation & operation)
    {
        if (!isNull(operation))
            return false;
        const System * from = findSystem(operation.from);
        const System * to = findSystem(operation.to);
        return from && to && from->ellipsoid == to->ellipsoid;
    };
    Float64 accuracy = -1;
    for (size_t i = 0; i < found.part_count; ++i)
    {
        const Operation & operation = *found.parts[i].operation;
        if (operation.accuracy < 0)
        {
            accuracy = -1;
            break;
        }
        accuracy = std::max(accuracy, 0.0);
        if (operation.accuracy > 0 && i + 1 < found.part_count)
        {
            const Operation & next = *found.parts[i + 1].operation;
            if (next.accuracy > 0 && std::max(operation.accuracy, next.accuracy) <= 0.1)
            {
                const System * first = findSystem(found.parts[i].inverse ? operation.to : operation.from);
                const System * middle = findSystem(found.parts[i].inverse ? operation.from : operation.to);
                const System * last = findSystem(found.parts[i + 1].inverse ? next.from : next.to);
                if (first && middle && last && (middle->flags & System::ETRS89_HUB) && (first->flags & System::NATIONAL_ETRS89)
                    && (last->flags & System::NATIONAL_ETRS89) && (changes_nothing(operation) || changes_nothing(next)))
                {
                    accuracy += std::max(operation.accuracy, next.accuracy);
                    ++i;
                    continue;
                }
            }
        }
        accuracy += operation.accuracy;
    }
    found.accuracy = accuracy;

    const bool whole_concatenated = whole && legs[0].operation->kind == Operation::CONCATENATED;
    found.operation_count = whole_concatenated ? 2 : found.part_count;
    found.transformation_count = whole ? 1 : found.part_count;
    found.pipeline_steps = pipelineSteps(found);
    return found;
}

/// The number of the steps of the pipeline of PROJ between two geographic systems in degrees. PROJ leaves out
/// a transformation that changes nothing and makes one translation of two translations that follow one another.
size_t Search::pipelineSteps(const Found & found) const
{
    if (!found.applicable)
        return found.leg_count == 1 ? 5 : 0;

    struct Remaining
    {
        bool translation = false;
        Float64 shift[3] = {0, 0, 0};
    };
    Remaining remaining[4];
    size_t count = 0;
    const std::span<const Float64> all_parameters = builtinProjectionPairParameters();
    for (size_t i = 0; i < found.step_count; ++i)
    {
        const Operation & operation = *found.steps[i].operation;
        if (isNull(operation))
            continue;
        const Float64 * parameters = &all_parameters[7 * operation.parameters];
        const bool translation = operation.pivot == none
            && parameters[3] == 0 && parameters[4] == 0 && parameters[5] == 0 && parameters[6] == 0;
        const Float64 sign = found.steps[i].inverse ? -1 : 1;
        if (translation && count && remaining[count - 1].translation)
        {
            Remaining & last = remaining[count - 1];
            for (size_t j = 0; j < 3; ++j)
                last.shift[j] += sign * parameters[j];
            if (last.shift[0] == 0 && last.shift[1] == 0 && last.shift[2] == 0)
                --count;
            continue;
        }
        remaining[count].translation = translation;
        for (size_t j = 0; j < 3; ++j)
            remaining[count].shift[j] = translation ? sign * parameters[j] : 0;
        ++count;
    }
    if (count)
        return 8 + count;
    return equivalent_ellipsoids ? 1 : 8;
}

/// Every transformation that supersedes this one is among the ones that a query has found. In the query for the
/// transformations between two systems a replacement by a grid that PROJ does not know does not count.
bool Search::superseded(const Operation & operation, const Vector<UInt16> & present, bool direct_query) const
{
    if (operation.replacement_count == 0 || (operation.flags & Operation::IRREPLACEABLE))
        return false;
    const std::span<const Operation> operations = builtinProjectionPairOperations();
    for (const UInt16 replacement
        : builtinProjectionPairReplacements().subspan(operation.first_replacement, operation.replacement_count))
    {
        if (!std::binary_search(present.begin(), present.end(), replacement))
            return false;
        const UInt16 flags = operations[replacement].flags;
        if (direct_query && (flags & Operation::GRID_TABLE) && (flags & Operation::UNKNOWN_GRID))
            return false;
    }
    return true;
}

/// The transformations of the registry between two systems, in either direction.
void Search::direct(Int32 from, Int32 to, Vector<Leg> & legs) const
{
    const System * system = findSystem(from);
    if (!system)
        return;
    const std::span<const Operation> operations = builtinProjectionPairOperations();
    /// PROJ asks for the transformations of its own first, then for the ones of the EPSG registry.
    for (const bool from_proj : {true, false})
    {
        /// The indexes are in the ascending order.
        Vector<UInt16> rows;
        for (const UInt16 index : operationsOf(*system))
        {
            const Operation & operation = operations[index];
            if (((operation.flags & Operation::FROM_PROJ) != 0) == from_proj && (operation.from == to || operation.to == to))
                rows.push_back(index);
        }
        /// If some of them are valid in the areas of use of both systems, only these are taken.
        bool in_both = false;
        Vector<UInt16> kept;
        for (const UInt16 index : rows)
        {
            if (superseded(operations[index], rows, true))
                continue;
            kept.push_back(index);
            const ProjectionExtent & extent = extentOf(operations[index]);
            in_both = in_both || (intersects(extent, extent1) && intersects(extent, extent2));
        }
        for (const UInt16 index : kept)
        {
            const Operation & operation = operations[index];
            const ProjectionExtent & extent = extentOf(operation);
            if (in_both && !(intersects(extent, extent1) && intersects(extent, extent2)))
                continue;
            if ((operation.flags & Operation::UNKNOWN_GRID) || (!known_grids && operation.kind == Operation::GRID))
                continue;
            legs.push_back(Leg{&operation, operation.from != from});
        }
    }
}

/// Two transformations through a third system.
void Search::pivots(Vector<Found> & res) const
{
    const std::span<const Operation> operations = builtinProjectionPairOperations();
    /// The datum of the third system is not older than both datums (if the dates are known).
    const bool dated = source.date && target.date && !(source.flags & System::ENSEMBLE) && !(target.flags & System::ENSEMBLE);
    const UInt16 min_date = dated ? std::min(source.date, target.date) : 0;
    const bool both_csrs = (source.flags & System::NAD83_CSRS) && (target.flags & System::NAD83_CSRS);

    struct Row
    {
        UInt16 first;
        UInt16 second;
        const System * middle;
    };

    /// PROJ makes four queries: by the directions of the two transformations in the registry. A transformation
    /// is superseded only by the ones of the same query.
    for (const bool from_source : {true, false})
    {
        for (const bool to_target : {true, false})
        {
            Vector<Row> rows;
            Vector<UInt16> first_set;
            Vector<UInt16> second_set;
            for (const UInt16 first_index : operationsOf(source))
            {
                const Operation & first = operations[first_index];
                if ((first.from == source.code) != from_source)
                    continue;
                const Int32 middle_code = from_source ? first.to : first.from;
                if (middle_code == source.code || middle_code == target.code)
                    continue;
                const System * middle = findSystem(middle_code);
                if (!middle || (min_date && middle->date && middle->date < min_date))
                    continue;
                const ProjectionExtent & first_extent = extentOf(first);
                for (const UInt16 second_index : operationsOf(target))
                {
                    const Operation & second = operations[second_index];
                    if ((to_target ? second.to : second.from) != target.code
                        || (to_target ? second.from : second.to) != middle_code)
                        continue;
                    const ProjectionExtent & second_extent = extentOf(second);
                    if (!intersects(first_extent, second_extent))
                        continue;
                    bool inside = true;
                    for (const ProjectionExtent * extent : {&extent1, &extent2})
                        inside = inside
                            && (isWorld(*extent) || (intersects(first_extent, *extent) && intersects(second_extent, *extent)));
                    if (!inside)
                        continue;
                    rows.push_back(Row{first_index, second_index, middle});
                    first_set.push_back(first_index);
                    second_set.push_back(second_index);
                }
            }
            std::sort(first_set.begin(), first_set.end());
            std::sort(second_set.begin(), second_set.end());

            for (const Row & row : rows)
            {
                const Operation & first = operations[row.first];
                const Operation & second = operations[row.second];
                if (superseded(first, first_set, false) || superseded(second, second_set, false))
                    continue;
                /// A concatenated operation of the registry that goes through one of the two systems itself.
                bool irrelevant = false;
                for (const Operation * operation : {&first, &second})
                {
                    if (operation->kind != Operation::CONCATENATED)
                        continue;
                    const Operation & step = operations[operation->steps[0]];
                    const Int32 through = (operation->flags & Operation::FIRST_STEP_INVERSE) ? step.from : step.to;
                    irrelevant = irrelevant || through == source.code || through == target.code;
                }
                if (irrelevant)
                    continue;
                if (both_csrs && (row.middle->flags & System::NAD83_OR_WGS84))
                    continue;
                if (((first.flags | second.flags) & Operation::UNKNOWN_GRID)
                    || (!known_grids && (first.kind == Operation::GRID || second.kind == Operation::GRID)))
                    continue;
                const Leg legs[2] = {Leg{&first, !from_source}, Leg{&second, !to_target}};
                res.push_back(make(legs, 2));
            }
        }
    }
}

/// The transformations of the registry between the two projected systems themselves, in either direction.
void Search::planar(Vector<Found> & res) const
{
    if (!source_system || !target_system)
        return;
    const std::span<const ProjectionExtent> extents = builtinProjectionExtents();
    const auto in_both_areas = [&](const ProjectionPlanarOperation & operation)
    {
        return intersects(extents[operation.extent], extent1) && intersects(extents[operation.extent], extent2);
    };
    /// As for the transformations between two geographic systems: if some of them are valid in the areas of use of both
    /// systems, only these are taken.
    bool in_both = false;
    for (const ProjectionPlanarOperation & operation : builtinProjectionPlanarOperations())
    {
        const bool between = (operation.from == source_system && operation.to == target_system)
            || (operation.from == target_system && operation.to == source_system);
        in_both = in_both || (between && in_both_areas(operation));
    }
    for (const ProjectionPlanarOperation & operation : builtinProjectionPlanarOperations())
    {
        const bool forward = operation.from == source_system && operation.to == target_system;
        const bool backward = operation.from == target_system && operation.to == source_system;
        if ((!forward && !backward) || (in_both && !in_both_areas(operation)))
            continue;
        Found found;
        found.planar = &operation;
        found.planar_inverse = !forward;
        found.area = areaOf(extents[operation.extent]);
        found.area.offshore = operation.flags & ProjectionPlanarOperation::OFFSHORE;
        found.area.unnamed = operation.flags & ProjectionPlanarOperation::UNNAMED;
        found.accuracy = operation.accuracy;
        /// It is one operation for PROJ, and every candidate through the geographic systems is three operations at least,
        /// with the conversions of the two projections (the conversions are not counted in `operation_count`).
        found.operation_count = 0;
        found.part_count = 1;
        found.name_size = operation.name_size + (forward ? 0 : 11);
        found.name_key[0] = forward ? operation.name_rank : operation.inverse_name_rank;
        res.push_back(found);
    }
}

/// The candidates whose areas intersect the area of interest (contain it, if `strict`).
Vector<Found> Search::filterArea(const Vector<Found> & found, bool strict)
{
    Vector<Found> res;
    bool with_area = false;
    bool without_area = false;
    bool only_ballpark = true;
    for (const Found & candidate : found)
    {
        if (!candidate.area.exists)
        {
            without_area = without_area || !candidate.ballpark;
            continue;
        }
        with_area = with_area || !candidate.ballpark;
        const bool inside = contains(candidate.area.box, area_of_interest);
        if (inside && !candidate.ballpark && !candidate.grids)
            covered = true;
        if (strict ? !inside : !intersects(candidate.area.box, area_of_interest))
            continue;
        only_ballpark = only_ballpark && candidate.ballpark;
        res.push_back(candidate);
    }
    /// PROJ keeps everything if nothing has an area.
    if ((res.empty() && !with_area) || (only_ballpark && without_area))
        return found;
    return res;
}

/// There is a candidate of the accuracy 0 that is valid in the whole area of interest: PROJ looks no further.
bool Search::perfect(const Vector<Found> & found)
{
    const bool saved = covered;
    bool res = false;
    for (const Found & candidate : filterArea(found, true))
        res = res || candidate.accuracy == 0;
    covered = saved;
    return res;
}

/// No candidate is valid in more than a half of the common area of use of the two systems (and there are few of them):
/// PROJ searches further.
bool Search::tooSmall(const Vector<Found> & found) const
{
    if (found.empty() || found.size() >= 10)
        return false;
    const Area common = intersectAreas(areaOf(extent1), areaOf(extent2));
    const Float64 target_area = common.exists ? pseudoArea(common.box) : 0;
    if (!(target_area > 0))
        return false;
    for (const Found & candidate : found)
    {
        const Area in_first = intersectAreas(candidate.area, areaOf(extent1));
        const Area in_second = intersectAreas(candidate.area, areaOf(extent2));
        const Area in_both = intersectAreas(in_first, in_second);
        const Float64 area = (in_first.exists ? pseudoArea(in_first.box) : 0) + (in_second.exists ? pseudoArea(in_second.box) : 0)
            - (in_both.exists ? pseudoArea(in_both.box) : 0);
        if (area > 0.5 * target_area)
            return false;
    }
    return true;
}

/// The candidates of the registry. Returns false if "no change of the coordinates" is not to be added to them.
bool Search::fromRegistry(Vector<Found> & res)
{
    Vector<Leg> legs;
    direct(source.code, target.code, legs);
    Vector<Found> found;
    for (const Leg & leg : legs)
        found.push_back(make(&leg, 1));
    const bool has_direct = !found.empty();
    res = filterArea(found, false);
    if (perfect(res))
        return false;

    const auto append = [&](const Vector<Found> & more, bool only_new)
    {
        const size_t size = res.size();
        for (const Found & candidate : more)
        {
            bool is_new = true;
            for (size_t i = 0; only_new && i < size; ++i)
                is_new = is_new && !sameName(res[i], candidate);
            if (is_new)
                res.push_back(candidate);
        }
    };
    const auto through_third_system = [&](bool only_new)
    {
        Vector<Found> more;
        pivots(more);
        if (!more.empty())
            append(filterArea(more, false), only_new);
    };

    /// Through a third system, if the registry has nothing between the two systems.
    bool check = false;
    if (res.empty() && !has_direct)
    {
        through_third_system(false);
        check = !res.empty();
    }

    /// PROJ searches through a third datum (here: again through a third system) if there is still nothing, or what there
    /// is, is replaced or valid in small areas. After that it does not look at the members of a datum ensemble.
    bool tried = false;
    bool only_replaced = has_direct;
    bool only_ensemble_null = true;
    for (const Found & candidate : res)
    {
        only_replaced = only_replaced && candidate.replaced;
        only_ensemble_null = only_ensemble_null && candidate.ensemble_null;
    }
    if (!has_direct || only_replaced)
    {
        const bool small = tooSmall(res);
        if (res.empty() || only_replaced || small || only_ensemble_null)
        {
            tried = true;
            through_third_system(small && !res.empty());
            check = !res.empty();
        }
    }

    /// One of the two datums is a datum ensemble: the transformations of the systems of its members.
    const bool source_ensemble = source.flags & System::ENSEMBLE;
    const bool target_ensemble = target.flags & System::ENSEMBLE;
    if (!tried && source_ensemble != target_ensemble)
    {
        const System & ensemble = source_ensemble ? source : target;
        const System & other = source_ensemble ? target : source;
        const std::span<const ProjectionPairMember> members = builtinProjectionPairMembers();
        bool is_member = false;
        for (const ProjectionPairMember & member : members)
            is_member = is_member || (member.ensemble == ensemble.code && member.member == other.code);
        if (!is_member && other.extent != none)
        {
            const std::span<const ProjectionExtent> extents = builtinProjectionExtents();
            for (const ProjectionPairMember & member : members)
            {
                if (member.ensemble != ensemble.code || !intersects(extents[member.extent], extents[other.extent]))
                    continue;
                Vector<Leg> member_legs;
                direct(member.member, other.code, member_legs);
                Vector<Found> candidates;
                for (const Leg & leg : member_legs)
                {
                    const Leg directed{leg.operation, source_ensemble ? leg.inverse : !leg.inverse};
                    candidates.push_back(make(&directed, 1));
                }
                if (!candidates.empty())
                    append(filterArea(candidates, false), false);
            }
            check = !res.empty();
        }
    }
    return !(check && perfect(res));
}

/// The order of preference of PROJ: negative if `a` goes first.
int Search::compare(const Found & a, const Found & b) const
{
    if (a.ballpark != b.ballpark)
        return b.ballpark ? -1 : 1;
    const bool a_known = a.accuracy >= 0;
    const bool b_known = b.accuracy >= 0;
    if (a_known != b_known)
        return a_known ? -1 : 1;
    if (!a_known && a.grids != b.grids)
        return a.grids ? -1 : 1;
    if (a.sort_area > 0)
    {
        if (a.sort_area != b.sort_area)
            return a.sort_area > b.sort_area ? -1 : 1;
    }
    else if (b.sort_area > 0)
        return 1;
    if (a.accuracy >= 0 && a.accuracy < b.accuracy)
        return -1;
    if (b.accuracy >= 0 && b.accuracy < a.accuracy)
        return 1;
    if (a.accuracy >= 0 && a.accuracy == b.accuracy && a.grids != b.grids)
        return b.grids ? -1 : 1;
    /// Between two national realizations of ETRS89, ETRF2000 is preferred to ETRS89 as the third system.
    if (national && b.etrf2000 && !b.generic && !a.etrf2000 && a.generic)
        return 1;
    if (a.operation_count != b.operation_count)
        return a.operation_count < b.operation_count ? -1 : 1;
    if (a.pipeline_steps && b.pipeline_steps && a.pipeline_steps != b.pipeline_steps)
        return a.pipeline_steps < b.pipeline_steps ? -1 : 1;
    if (a.name_size != b.name_size)
        return a.name_size < b.name_size ? -1 : 1;
    /// The greater name first.
    for (size_t i = 0; i < 4; ++i)
        if (a.name_key[i] != b.name_key[i])
            return a.name_key[i] > b.name_key[i] ? -1 : 1;
    return 0;
}

Vector<Found> Search::operations()
{
    covered = false;
    Vector<Found> found;
    if (fromRegistry(found))
    {
        /// "No change of the coordinates": in the common area of use of the two systems if they have the same one,
        /// in the whole world otherwise.
        const std::span<const ProjectionExtent> extents = builtinProjectionExtents();
        Found ballpark;
        ballpark.ballpark = true;
        ballpark.area = areaOf(world);
        if (source.extent != none && target.extent != none)
        {
            const ProjectionExtent & a = extents[source.extent];
            const ProjectionExtent & b = extents[target.extent];
            if (a.west == b.west && a.south == b.south && a.east == b.east && a.north == b.north)
                ballpark.area = areaOf(a);
        }
        found.push_back(ballpark);
    }
    /// PROJ has the transformations between the two projected systems themselves in one list with the candidates
    /// through the geographic systems, and the order of preference decides.
    planar(found);

    covered = false;
    Vector<Found> res = filterArea(found, false);
    for (Found & candidate : res)
    {
        const Area common = intersectAreas(candidate.area, areaOf(area_of_interest));
        candidate.sort_area = common.exists ? pseudoArea(common.box) : 0;
    }
    std::sort(res.begin(), res.end(), [&](const Found & a, const Found & b) { return compare(a, b) < 0; });

    /// If a candidate without grids covers the area of interest, "no change" is of no use.
    const auto drop_ballpark = [&]
    {
        if (covered && res.size() > 1 && res.back().ballpark)
            res.pop_back();
    };
    drop_ballpark();

    /// A candidate of more transformations that is neither more accurate than the one before it nor valid elsewhere.
    Vector<Found> kept;
    for (const Found & candidate : res)
    {
        if (!kept.empty())
        {
            const Found & last = kept.back();
            const bool same_area = (!candidate.area.exists && !last.area.exists)
                || (candidate.area.exists && last.area.exists && contains(candidate.area.box, last.area.box)
                    && contains(last.area.box, candidate.area.box));
            const bool not_better = (candidate.accuracy >= last.accuracy && last.accuracy >= 0)
                || (candidate.accuracy < 0 && last.accuracy >= 0);
            if (not_better && same_area && candidate.transformation_count > last.transformation_count)
                continue;
        }
        kept.push_back(candidate);
    }
    res = std::move(kept);
    drop_ballpark();
    return res;
}

}

bool findProjectionPairCandidates(
    Int32 from, Int32 to, const ProjectionExtent & from_area, const ProjectionExtent & to_area,
    bool projected, Int32 from_system, Int32 to_system, Vector<ProjectionPairCandidate> & candidates)
{
    const System * source = findSystem(from);
    const System * target = findSystem(to);
    /// A system without transformations of its own stands for the one with the same datum that has them.
    if (source && source->alias)
        source = findSystem(source->alias);
    if (target && target->alias)
        target = findSystem(target->alias);
    if (!source || !target)
        return false;

    candidates.clear();
    if (source == target)
    {
        ProjectionPairCandidate candidate;
        candidate.no_change = true;
        candidates.push_back(candidate);
        return true;
    }

    /// PROJ searches with the transformations by the grids that it knows where to get. If it can apply nothing of what
    /// it has found, it searches again without them and puts the new candidates after the old ones.
    Search search(*source, *target, from_area, to_area, projected, from_system, to_system);
    Vector<Found> found = search.operations();
    if (!(found.size() == 1 && found.front().applicable))
    {
        bool usable = false;
        for (const Found & candidate : found)
            usable = usable || (candidate.applicable && !candidate.ballpark);
        if (!usable)
        {
            search.known_grids = false;
            const Vector<Found> again = search.operations();
            if (!again.empty())
            {
                Vector<Found> both;
                for (const Found & candidate : found)
                    if (!candidate.ballpark)
                        both.push_back(candidate);
                for (const Found & candidate : again)
                    both.push_back(candidate);
                found = std::move(both);
            }
        }
    }

    const std::span<const Float64> parameters = builtinProjectionPairParameters();
    const std::span<const Float64> pivots = builtinProjectionPairPivots();
    const bool source_wgs84 = (source->flags & System::WGS84_ELLIPSOID) != 0;
    for (const Found & item : found)
    {
        ProjectionPairCandidate candidate;
        candidate.no_change = item.ballpark;
        candidate.applicable = item.applicable;
        candidate.grids = item.grids;
        candidate.priority = item.priority;
        candidate.accuracy = item.accuracy;
        if (item.area.exists)
        {
            candidate.area = item.area.box;
            candidate.offshore = item.area.offshore;
            candidate.unnamed = item.area.unnamed;
        }
        if (item.planar)
        {
            candidate.planar = item.planar;
            candidate.planar_inverse = item.planar_inverse;
            candidates.push_back(candidate);
            continue;
        }
        /// PROJ simplifies its pipeline from the left. A transformation at the start that changes nothing between
        /// two ellipsoids that PROJ takes as one disappears together with the conversion to the geocentric coordinates
        /// on the first ellipsoid and the one back on the second, and so the coordinates of the source system are
        /// taken on the ellipsoid of the system after it. At the end of the pipeline it is not so: the last conversion
        /// is always the one to the ellipsoid of the target system.
        bool wgs84 = source_wgs84;
        for (size_t i = 0; item.applicable && i < item.step_count; ++i)
        {
            const Operation & operation = *item.steps[i].operation;
            if (isNull(operation))
            {
                const System * next = findSystem(item.steps[i].inverse ? operation.from : operation.to);
                if (candidate.step_count == 0 && next && next->ellipsoid == source->ellipsoid)
                    wgs84 = (next->flags & System::WGS84_ELLIPSOID) != 0;
                continue;
            }
            ProjectionPairStep & step = candidate.steps[candidate.step_count];
            ++candidate.step_count;
            step.parameters = &parameters[7 * operation.parameters];
            step.pivot = operation.pivot == none ? nullptr : &pivots[3 * operation.pivot];
            step.inverse = item.steps[i].inverse;
        }
        if (wgs84 != source_wgs84)
            candidate.source_ellipsoid
                = wgs84 ? ProjectionPairCandidate::SourceEllipsoid::WGS84 : ProjectionPairCandidate::SourceEllipsoid::GRS80;
        /// Nothing is left of the transformations, and PROJ takes the two ellipsoids as one.
        if (item.applicable && candidate.step_count == 0 && source->ellipsoid == target->ellipsoid)
            candidate.no_change = true;
        candidates.push_back(candidate);
    }
    return true;
}

}
