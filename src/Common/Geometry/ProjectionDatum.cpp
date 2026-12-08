#include <Common/Geometry/ProjectionDatum.h>

#include <Common/Exception.h>
#include <Common/Geometry/ProjectionMath.h>

#include <algorithm>
#include <cmath>
#include <limits>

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

using namespace ProjectionMath;

bool isNull(const ProjectionDatumOperation & operation)
{
    for (const Float64 parameter : operation.to_wgs84)
        if (parameter != 0)
            return false;
    return true;
}

bool isWorld(const ProjectionExtent & area)
{
    return area.west == -180 && area.south == -90 && area.east == 180 && area.north == 90;
}

/// The longitude in degrees in [-180, 180], where the areas of the transformations are: the same place of the Earth
/// for a longitude of any turn. PROJ brings it there before it tests the areas too, except a longitude that is
/// more than a turn below the range: that one stays a turn below its place (-721 degrees, which is -1 degree,
/// is -361 for it), no area has it, and the datum is not changed. And PROJ refuses a longitude beyond 10 radians,
/// which is 573 degrees, where it has a transformation to apply.
/// The reduction is exact: `fmod` has no rounding, and the remainder is within a turn of the range, so one turn
/// added or taken away has no rounding either. A longitude of a whole number of turns from another one, also
/// a very large one, gives exactly the same result.
Float64 normalizeLongitude(Float64 lon)
{
    if (lon >= -180 && lon <= 180)
        return lon;
    lon = std::fmod(lon, 360.0);
    if (lon > 180)
        lon -= 360;
    else if (lon < -180)
        lon += 360;
    return lon;
}

/// The bounding box of the images of 21 points on every side of an area: this is how PROJ takes the area
/// of a transformation to the coordinates of a projected system. Returns false if no point has an image.
bool projectArea(const ProjectionExtent & area, const ProjectionDatumShift::Projector & projector, Float64 (&box)[4])
{
    constexpr int steps = 20;
    box[0] = std::numeric_limits<Float64>::max();
    box[1] = std::numeric_limits<Float64>::max();
    box[2] = -std::numeric_limits<Float64>::max();
    box[3] = -std::numeric_limits<Float64>::max();
    const auto add = [&](Float64 x, Float64 y)
    {
        if (!projector(x, y))
            return;
        box[0] = std::min(box[0], x);
        box[1] = std::min(box[1], y);
        box[2] = std::max(box[2], x);
        box[3] = std::max(box[3], y);
    };
    const Float64 step_lon = (area.east - area.west) / steps;
    const Float64 step_lat = (area.north - area.south) / steps;
    for (int i = 0; i <= steps; ++i)
    {
        const Float64 lon = area.west + i * step_lon;
        const Float64 lat = area.south + i * step_lat;
        add(lon, area.south);
        add(lon, area.north);
        add(area.west, lat);
        add(area.east, lat);
    }
    return box[0] <= box[2];
}

/// The measure by which PROJ compares the areas: the difference of the longitudes by the difference of the sines
/// of the latitudes. `west <= east`.
Float64 pseudoArea(Float64 west, Float64 south, Float64 east, Float64 north)
{
    return (east - west) * (std::sin(north * DEG_TO_RAD) - std::sin(south * DEG_TO_RAD));
}

Float64 pseudoArea(const ProjectionExtent & area)
{
    return pseudoArea(area.west, area.south, area.west > area.east ? area.east + 360 : area.east, area.north);
}

/// The measure of the intersection of two areas; negative if they do not intersect.
/// An area that crosses the antimeridian is two intervals of longitude.
/// As in PROJ, areas that only touch along a meridian do not intersect, and the ones that touch along a parallel do.
Float64 intersectionArea(const ProjectionExtent & a, const ProjectionExtent & b)
{
    const Float64 south = std::max(a.south, b.south);
    const Float64 north = std::min(a.north, b.north);
    if (north < south)
        return -1;

    const auto intervals = [](const ProjectionExtent & area, Float64 (&out)[2][2])
    {
        if (area.west <= area.east)
        {
            out[0][0] = area.west;
            out[0][1] = area.east;
            return 1;
        }
        out[0][0] = area.west;
        out[0][1] = 180;
        out[1][0] = -180;
        out[1][1] = area.east;
        return 2;
    };
    Float64 intervals_a[2][2];
    Float64 intervals_b[2][2];
    const int count_a = intervals(a, intervals_a);
    const int count_b = intervals(b, intervals_b);

    Float64 total = -1;
    for (int i = 0; i < count_a; ++i)
    {
        for (int j = 0; j < count_b; ++j)
        {
            const Float64 west = std::max(intervals_a[i][0], intervals_b[j][0]);
            const Float64 east = std::min(intervals_a[i][1], intervals_b[j][1]);
            if (east > west)
                total = std::max(total, 0.0) + pseudoArea(west, south, east, north);
        }
    }
    return total;
}

/// Is `inner` inside of `outer`?
bool containsArea(const ProjectionExtent & outer, const ProjectionExtent & inner)
{
    if (!(outer.south <= inner.south && inner.north <= outer.north))
        return false;
    const bool outer_crosses = outer.west > outer.east;
    const bool inner_crosses = inner.west > inner.east;
    if (!outer_crosses)
    {
        if (inner_crosses)
            return outer.west <= -180 && outer.east >= 180;
        return outer.west <= inner.west && inner.east <= outer.east;
    }
    if (inner_crosses)
        return outer.west <= inner.west && inner.east <= outer.east;
    return inner.west >= outer.west || inner.east <= outer.east;
}

struct Vector3
{
    Float64 x;
    Float64 y;
    Float64 z;
};

/// Geographic coordinates on the surface of the ellipsoid to geocentric ones.
Vector3 toGeocentric(const ProjectionEllipsoid & ellipsoid, Float64 lam, Float64 phi)
{
    const Float64 sin_phi = std::sin(phi);
    const Float64 cos_phi = std::cos(phi);
    const Float64 n = ellipsoid.es == 0 ? ellipsoid.a : ellipsoid.a / std::sqrt(1 - ellipsoid.es * sin_phi * sin_phi);
    return Vector3{n * cos_phi * std::cos(lam), n * cos_phi * std::sin(lam), n * ellipsoid.one_es * sin_phi};
}

/// Geocentric coordinates to geographic ones: the formula of Bowring (1976) without iterations,
/// which is exact to nanometers near the surface of the Earth. The same as in PROJ.
void fromGeocentric(const ProjectionEllipsoid & ellipsoid, const Vector3 & point, Float64 & lam, Float64 & phi)
{
    const Float64 x_div_a = point.x / ellipsoid.a;
    const Float64 y_div_a = point.y / ellipsoid.a;
    const Float64 z_div_a = point.z / ellipsoid.a;
    const Float64 p_div_a = std::sqrt(x_div_a * x_div_a + y_div_a * y_div_a);
    const Float64 b_div_a = 1 - ellipsoid.f;
    const Float64 pb = p_div_a * b_div_a;
    const Float64 norm = std::sqrt(z_div_a * z_div_a + pb * pb);
    Float64 c = 1;
    Float64 s = 0;
    if (norm != 0)
    {
        const Float64 inv_norm = 1 / norm;
        c = pb * inv_norm;
        s = z_div_a * inv_norm;
    }
    const Float64 second_es = ellipsoid.es * ellipsoid.rone_es;
    const Float64 y_phi = z_div_a + second_es * b_div_a * s * s * s;
    const Float64 x_phi = p_div_a - ellipsoid.es * c * c * c;
    if (x_phi <= 0)
        phi = point.z >= 0 ? HALF_PI : -HALF_PI;
    else
        phi = std::atan(y_phi / x_phi);
    lam = std::atan2(y_div_a, x_div_a);
}

constexpr Float64 no_pivot[3] = {0, 0, 0};

/// The code of the geographic coordinate reference system of WGS 84 in the EPSG registry.
constexpr Int32 wgs84_code = 4326;

/// The transformation of Helmert with small rotations, the position vector convention. With a pivot it is
/// the transformation of Molodensky and Badekas: the rotation and the scale are applied about that point.
Vector3 helmertForward(const Float64 * parameters, const Float64 * pivot, const Vector3 & point)
{
    const Float64 rx = parameters[3] * ARCSEC_TO_RAD;
    const Float64 ry = parameters[4] * ARCSEC_TO_RAD;
    const Float64 rz = parameters[5] * ARCSEC_TO_RAD;
    const Float64 scale = 1 + parameters[6] * 1e-6;
    const Float64 x = point.x - pivot[0];
    const Float64 y = point.y - pivot[1];
    const Float64 z = point.z - pivot[2];
    return Vector3{
        parameters[0] + scale * (x - rz * y + ry * z) + pivot[0],
        parameters[1] + scale * (rz * x + y - rx * z) + pivot[1],
        parameters[2] + scale * (-ry * x + rx * y + z) + pivot[2]};
}

Vector3 helmertInverse(const Float64 * parameters, const Float64 * pivot, const Vector3 & point)
{
    const Float64 rx = parameters[3] * ARCSEC_TO_RAD;
    const Float64 ry = parameters[4] * ARCSEC_TO_RAD;
    const Float64 rz = parameters[5] * ARCSEC_TO_RAD;
    const Float64 scale = 1 + parameters[6] * 1e-6;
    const Float64 x = (point.x - pivot[0] - parameters[0]) / scale;
    const Float64 y = (point.y - pivot[1] - parameters[1]) / scale;
    const Float64 z = (point.z - pivot[2] - parameters[2]) / scale;
    return Vector3{x + rz * y - ry * z + pivot[0], -rz * x + y + rx * z + pivot[1], ry * x - rx * y + z + pivot[2]};
}

}

void ProjectionDatumShift::addCandidate(
    Side & side, const ProjectionDatumOperation * operation, const ProjectionExtent & area,
    const Projector & from_projector, const Projector & to_projector) const
{
    /// An area that crosses the antimeridian is two candidates.
    ProjectionExtent parts[2] = {area, area};
    size_t count = 1;
    if (area.west > area.east)
    {
        parts[0].east = 180;
        parts[1].west = -180;
        count = 2;
    }

    for (size_t i = 0; i < count; ++i)
    {
        const ProjectionExtent & part = parts[i];
        Candidate candidate;
        candidate.operation = operation;
        candidate.pseudo_area = pseudoArea(part.west, part.south, part.east, part.north);
        if (isWorld(part))
        {
            /// Every point is inside, whatever its coordinates.
            candidate.min_x = -std::numeric_limits<Float64>::max();
            candidate.min_y = -std::numeric_limits<Float64>::max();
            candidate.max_x = std::numeric_limits<Float64>::max();
            candidate.max_y = std::numeric_limits<Float64>::max();
        }
        else
        {
            /// PROJ leaves out a candidate whose area has no image in one of the two systems.
            Float64 target_box[4];
            if (to_projector && !projectArea(part, to_projector, target_box))
                continue;
            Float64 box[4] = {part.west, part.south, part.east, part.north};
            if (from_projector && !projectArea(part, from_projector, box))
                continue;
            candidate.min_x = box[0];
            candidate.min_y = box[1];
            candidate.max_x = box[2];
            candidate.max_y = box[3];
        }
        side.candidates.push_back(candidate);
    }
}

void ProjectionDatumShift::fillKnown(
    Side & side, Int32 datum_code, const ProjectionEllipsoid & ellipsoid,
    const Projector & from_projector, const Projector & to_projector)
{
    const ProjectionDatumEntry * entry = findProjectionDatum(datum_code);
    if (!entry)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown datum of the coordinate reference system EPSG:{}", datum_code);
    const std::span<const ProjectionDatumOperation> operations
        = builtinProjectionDatumOperations().subspan(entry->first_operation, entry->operation_count);

    /// Only the transformations that are valid somewhere in the area of interest are candidates.
    struct Found
    {
        const ProjectionDatumOperation * operation;
        Float64 area;
    };
    Vector<Found> found;
    bool covered = false;
    for (const ProjectionDatumOperation & operation : operations)
    {
        const Float64 area = intersectionArea(operation.area, area_of_interest);
        if (area < 0)
            continue;
        found.push_back(Found{&operation, area});
        if (!operation.grid_substitute && containsArea(operation.area, area_of_interest))
            covered = true;
    }

    /// The order of preference of PROJ. The order of the table is its last criterion (the names).
    const bool unknown_accuracy = side.unknown_accuracy;
    std::sort(found.begin(), found.end(), [unknown_accuracy](const Found & a, const Found & b)
    {
        if (a.operation->priority != b.operation->priority)
            return a.operation->priority;
        const bool a_known = !unknown_accuracy && a.operation->accuracy >= 0;
        const bool b_known = !unknown_accuracy && b.operation->accuracy >= 0;
        if (a_known != b_known)
            return a_known;
        if (a.area != b.area)
            return a.area > b.area;
        if (!unknown_accuracy && a.operation->accuracy != b.operation->accuracy)
            return a.operation->accuracy < b.operation->accuracy;
        return a.operation < b.operation;
    });

    side.candidates.clear();
    side.candidates.reserve(2 * found.size() + 2);
    for (const Found & item : found)
        addCandidate(side, item.operation, item.operation->area, from_projector, to_projector);

    /// PROJ adds "no shift" as the last candidate unless a transformation covers the whole area of interest.
    /// It is valid everywhere, so it is what a point outside of all the areas gets.
    if (!covered)
        addCandidate(side, nullptr, ProjectionExtent{-180, -90, 180, 90}, from_projector, to_projector);

    bool same = true;
    bool all_null = true;
    for (const Candidate & candidate : side.candidates)
    {
        same = same && candidate.operation == side.candidates.front().operation;
        all_null = all_null && (!candidate.operation || isNull(*candidate.operation));
    }
    if (side.candidates.empty() || (same && !side.candidates.front().operation))
    {
        /// Nothing to apply: the coordinates are taken as the ones of WGS 84.
        side.candidates.clear();
        side.ellipsoid = wgs84;
        side.constant = true;
        return;
    }
    /// The only candidate is applied everywhere.
    side.everywhere = same;
    side.constant = all_null && ellipsoid.isEquivalentTo(wgs84);
}

ProjectionDatumShift::ProjectionDatumShift(
    const ProjectionDatum & from, const ProjectionEllipsoid & from_ellipsoid, const Projector & from_projector,
    const ProjectionDatum & to, const ProjectionEllipsoid & to_ellipsoid, const Projector & to_projector)
{
    wgs84 = parseProjectionEllipsoid("ellps=WGS84");
    projected_source = static_cast<bool>(from_projector);

    /// The area of interest of PROJ: the smaller of the areas of use of the two systems.
    const ProjectionExtent from_area{from.area[0], from.area[1], from.area[2], from.area[3]};
    const ProjectionExtent to_area{to.area[0], to.area[1], to.area[2], to.area[3]};
    area_of_interest = pseudoArea(from_area) < pseudoArea(to_area) ? from_area : to_area;

    /// Two datums of the registry of which neither is WGS 84: PROJ searches for the transformations between them
    /// and not through WGS 84. With WGS 84 at one end it is the choice among the transformations of the other datum
    /// to WGS 84, below.
    if (from.kind == ProjectionDatumKind::Known && to.kind == ProjectionDatumKind::Known)
    {
        if (from.code == to.code)
            return;
        if (from.code != wgs84_code && to.code != wgs84_code
            && fillPair(from, from_ellipsoid, from_projector, to, to_ellipsoid, to_projector, from_area, to_area))
            return;
    }

    const auto fill = [&](Side & side, const ProjectionDatum & datum, const ProjectionEllipsoid & ellipsoid, ProjectionDatumKind other)
    {
        side.kind = datum.kind;
        side.ellipsoid = ellipsoid;
        side.unknown_accuracy = other == ProjectionDatumKind::ToWGS84;
        switch (datum.kind)
        {
            case ProjectionDatumKind::Unknown:
                break;
            case ProjectionDatumKind::SameAsWGS84:
                side.ellipsoid = wgs84;
                side.constant = true;
                break;
            case ProjectionDatumKind::ToWGS84:
                for (size_t i = 0; i < 7; ++i)
                    side.fixed.to_wgs84[i] = datum.to_wgs84[i];
                side.constant = isNull(side.fixed);
                break;
            case ProjectionDatumKind::Known:
                fillKnown(side, datum.code, ellipsoid, from_projector, to_projector);
                break;
        }
    };

    fill(source, from, from_ellipsoid, to.kind);
    fill(target, to, to_ellipsoid, from.kind);

    if (source.kind == ProjectionDatumKind::Unknown || target.kind == ProjectionDatumKind::Unknown)
        return;
    if (source.constant && target.constant && source.ellipsoid.isEquivalentTo(target.ellipsoid))
        return;
    needed = true;
}

bool ProjectionDatumShift::fillPair(
    const ProjectionDatum & from, const ProjectionEllipsoid & from_ellipsoid, const Projector & from_projector,
    const ProjectionDatum & to, const ProjectionEllipsoid & to_ellipsoid, const Projector & to_projector,
    const ProjectionExtent & from_area, const ProjectionExtent & to_area)
{
    const bool projected = static_cast<bool>(from_projector) || static_cast<bool>(to_projector);
    /// The transformations between two projected systems themselves are for the systems that were given by their codes.
    const Int32 from_system = from_projector ? from.system : 0;
    const Int32 to_system = to_projector ? to.system : 0;
    if (!findProjectionPairCandidates(from.code, to.code, from_area, to_area, projected, from_system, to_system, pair_found))
        return false;

    pair = true;
    grs80 = parseProjectionEllipsoid("ellps=GRS80");
    /// The transformations are between the own ellipsoids of the two systems.
    source.kind = ProjectionDatumKind::Known;
    source.ellipsoid = from_ellipsoid;
    target.kind = ProjectionDatumKind::Known;
    target.ellipsoid = to_ellipsoid;

    if (pair_found.size() == 1)
    {
        /// PROJ does not look at the area of the only candidate.
        pair_candidates.push_back(PairCandidate{});
    }
    else
    {
        for (size_t index = 0; index < pair_found.size(); ++index)
        {
            /// An area that crosses the antimeridian is two candidates.
            const ProjectionExtent & area = pair_found[index].area;
            ProjectionExtent parts[2] = {area, area};
            size_t count = 1;
            if (area.west > area.east)
            {
                parts[0].east = 180;
                parts[1].west = -180;
                count = 2;
            }
            for (size_t i = 0; i < count; ++i)
            {
                const ProjectionExtent & part = parts[i];
                PairCandidate candidate;
                candidate.index = index;
                candidate.pseudo_area = pseudoArea(part.west, part.south, part.east, part.north);
                if (isWorld(part))
                {
                    /// Every point is inside, whatever its coordinates.
                    candidate.min_x = -std::numeric_limits<Float64>::max();
                    candidate.min_y = -std::numeric_limits<Float64>::max();
                    candidate.max_x = std::numeric_limits<Float64>::max();
                    candidate.max_y = std::numeric_limits<Float64>::max();
                }
                else
                {
                    /// PROJ leaves out a candidate whose area has no image in one of the two systems.
                    Float64 target_box[4];
                    if (to_projector && !projectArea(part, to_projector, target_box))
                        continue;
                    Float64 box[4] = {part.west, part.south, part.east, part.north};
                    if (from_projector && !projectArea(part, from_projector, box))
                        continue;
                    candidate.min_x = box[0];
                    candidate.min_y = box[1];
                    candidate.max_x = box[2];
                    candidate.max_y = box[3];
                }
                pair_candidates.push_back(candidate);
            }
        }
    }
    pair_everywhere = pair_candidates.size() == 1;

    for (const PairCandidate & candidate : pair_candidates)
    {
        const ProjectionPairCandidate & found = pair_found[candidate.index];
        needed = needed || (found.applicable && !found.no_change);
        has_planar = has_planar || found.planar;
    }
    return true;
}

bool ProjectionDatumShift::applyPlanar(Float64 x, Float64 y, Float64 & res_x, Float64 & res_y) const
{
    if (!has_planar)
        return false;
    const ProjectionPairCandidate * candidate = selectPair(x, y);
    if (!candidate || !candidate->planar)
        return false;

    /// The affine transformation of PROJ and its inverse, with the operations in the order of PROJ.
    const Float64 * c = candidate->planar->coefficients;
    if (!candidate->planar_inverse)
    {
        res_x = c[0] + c[1] * x + c[2] * y;
        res_y = c[3] + c[4] * x + c[5] * y;
        return true;
    }
    const Float64 determinant = c[1] * c[5] + c[2] * -c[4];
    const Float64 dx = x - c[0];
    const Float64 dy = y - c[3];
    res_x = (c[5] / determinant) * dx + (-c[2] / determinant) * dy;
    res_y = (-c[4] / determinant) * dx + (c[1] / determinant) * dy;
    return true;
}

const ProjectionPairCandidate * ProjectionDatumShift::selectPair(Float64 x, Float64 y) const
{
    if (pair_candidates.empty())
        return nullptr;
    if (pair_everywhere)
    {
        const ProjectionPairCandidate & only = pair_found[pair_candidates.front().index];
        return only.applicable ? &only : nullptr;
    }

    /// The choice of PROJ: the first candidate whose area contains the point, replaced by a later one that is more
    /// accurate (or as accurate, in a smaller area that has a description) and is not offshore. A candidate that
    /// cannot be applied (it needs a grid) is passed over at the moment when it would be chosen.
    const PairCandidate * best = nullptr;
    const ProjectionPairCandidate * best_found = nullptr;
    for (const PairCandidate & candidate : pair_candidates)
    {
        if (!(x >= candidate.min_x && y >= candidate.min_y && x <= candidate.max_x && y <= candidate.max_y))
            continue;
        const ProjectionPairCandidate & found = pair_found[candidate.index];
        if (best)
        {
            const bool better = (found.accuracy >= 0 && found.accuracy < best_found->accuracy)
                || (found.accuracy == best_found->accuracy && candidate.pseudo_area < best->pseudo_area
                    && !(found.unnamed && !best_found->unnamed) && !best_found->priority);
            if (!better || found.offshore)
                continue;
        }
        if (!found.applicable)
            continue;
        best = &candidate;
        best_found = &found;
    }
    if (best_found)
        return best_found;

    /// Outside of all the areas PROJ applies the first candidate that needs no grid.
    for (const PairCandidate & candidate : pair_candidates)
    {
        const ProjectionPairCandidate & found = pair_found[candidate.index];
        if (!found.grids && found.applicable)
            return &found;
    }
    return nullptr;
}

void ProjectionDatumShift::select(
    const Side & side, Float64 x, Float64 y,
    const ProjectionDatumOperation *& operation, const ProjectionEllipsoid *& ellipsoid) const
{
    operation = nullptr;
    ellipsoid = &side.ellipsoid;
    if (side.constant)
        return;
    if (side.kind == ProjectionDatumKind::ToWGS84)
    {
        operation = &side.fixed;
        return;
    }

    /// A datum of the table.
    const Candidate * best = nullptr;
    if (side.everywhere)
    {
        best = &side.candidates.front();
    }
    else
    {
        /// The choice of PROJ: the first candidate whose area contains the point, replaced by a later one
        /// that is more accurate (or as accurate, in a smaller area) and is not offshore.
        for (const Candidate & candidate : side.candidates)
        {
            if (!(x >= candidate.min_x && y >= candidate.min_y && x <= candidate.max_x && y <= candidate.max_y))
                continue;
            if (!best)
            {
                best = &candidate;
                continue;
            }
            /// "No shift" is after all the transformations and replaces none of them.
            if (!candidate.operation || !best->operation || candidate.operation->offshore || candidate.operation->grid_substitute)
                continue;
            const Float32 accuracy = side.unknown_accuracy ? -1 : candidate.operation->accuracy;
            const Float32 best_accuracy = side.unknown_accuracy ? -1 : best->operation->accuracy;
            if ((accuracy >= 0 && accuracy < best_accuracy)
                || (accuracy == best_accuracy && candidate.pseudo_area < best->pseudo_area && !best->operation->priority))
                best = &candidate;
        }
        if (!best)
        {
            /// Outside of all areas (so there is no candidate without a shift) PROJ applies the first candidate
            /// that needs no grid.
            for (const Candidate & candidate : side.candidates)
            {
                if (!candidate.operation || !candidate.operation->grid_substitute)
                {
                    best = &candidate;
                    break;
                }
            }
        }
    }

    if (!best || !best->operation)
    {
        /// No shift: the coordinates are taken as the ones of WGS 84.
        ellipsoid = &wgs84;
        return;
    }
    if (!isNull(*best->operation))
        operation = best->operation;
}

bool ProjectionDatumShift::apply(Float64 & lam, Float64 & phi, Float64 x, Float64 y) const
{
    if (!needed)
        return false;

    const ProjectionDatumOperation * source_operation = nullptr;
    const ProjectionDatumOperation * target_operation = nullptr;
    const ProjectionEllipsoid * source_ellipsoid = &source.ellipsoid;
    const ProjectionEllipsoid * target_ellipsoid = &target.ellipsoid;
    const ProjectionPairCandidate * candidate = nullptr;

    /// The areas of the transformations are tested against the source coordinates, as PROJ does.
    if (!projected_source)
    {
        const Float64 normalized = normalizeLongitude(x);
        /// The angle of a longitude of many turns has lost its precision when it was converted to radians:
        /// for a longitude of 360000000000719 degrees, which is -1 degree, it is 1.4 km away from the one of -1 degree.
        /// Where the angle is the given longitude in radians, it is taken from the exactly reduced longitude instead.
        if (normalized != x && lam == x * DEG_TO_RAD)
            lam = normalized * DEG_TO_RAD;
        x = normalized;
    }
    if (pair)
    {
        candidate = selectPair(x, y);
        /// A transformation between two projected systems in their own coordinates is the business of `applyPlanar`.
        if (!candidate || candidate->no_change || candidate->planar)
            return false;
        if (candidate->source_ellipsoid == ProjectionPairCandidate::SourceEllipsoid::WGS84)
            source_ellipsoid = &wgs84;
        else if (candidate->source_ellipsoid == ProjectionPairCandidate::SourceEllipsoid::GRS80)
            source_ellipsoid = &grs80;
    }
    else
    {
        select(source, x, y, source_operation, source_ellipsoid);
        select(target, x, y, target_operation, target_ellipsoid);
        if (!source_operation && !target_operation && source_ellipsoid->isEquivalentTo(*target_ellipsoid))
            return false;
        /// PROJ takes GRS 1980 and WGS 84 as one ellipsoid where its pipeline goes from the geocentric coordinates
        /// on one to the geographic coordinates on the other with nothing between the two. So the coordinates
        /// of a source system on GRS 1980 that has no transformation to WGS 84 are taken as the ones on WGS 84.
        /// At the other end it is not so: the last conversion is always the one to the ellipsoid of the target system.
        if (!source_operation && source_ellipsoid->isEquivalentTo(wgs84))
            source_ellipsoid = &wgs84;
    }

    if (!(std::fabs(phi) <= HALF_PI + 1e-12))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot transform the coordinates: the latitude {} is out of range", phi * RAD_TO_DEG);

    Vector3 point = toGeocentric(*source_ellipsoid, lam, phi);
    if (candidate)
    {
        for (size_t i = 0; i < candidate->step_count; ++i)
        {
            const ProjectionPairStep & step = candidate->steps[i];
            const Float64 * pivot = step.pivot ? step.pivot : no_pivot;
            point = step.inverse ? helmertInverse(step.parameters, pivot, point) : helmertForward(step.parameters, pivot, point);
        }
    }
    else
    {
        if (source_operation)
            point = helmertForward(source_operation->to_wgs84, source_operation->pivot, point);
        if (target_operation)
            point = helmertInverse(target_operation->to_wgs84, target_operation->pivot, point);
    }
    fromGeocentric(*target_ellipsoid, point, lam, phi);
    return true;
}

}

}
