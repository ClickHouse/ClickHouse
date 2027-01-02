#pragma once

#include <Common/Geometry/ProjectionDatumPair.h>
#include <Common/Geometry/ProjectionDefinition.h>
#include <Common/Geometry/ProjectionTables.h>

#include <functional>

/** The datum shift between two coordinate reference systems: geographic coordinates on one ellipsoid to
  * geographic coordinates on another one through geocentric coordinates and the transformations of Helmert
  * (or of Molodensky and Badekas).
  *
  * Internal to the projections (`Projections.h` is the public interface).
  *
  * It reproduces what PostGIS (PROJ with the EPSG registry) does without the grids:
  *  - a system whose datum is unknown (`+ellps=bessel` alone) is not shifted at all;
  *  - a system with `+towgs84` is shifted by these parameters;
  *  - a system with a datum of the registry (`+datum=NAD27`, `EPSG:27700`) is shifted by a transformation of the registry.
  *
  * The choice of PROJ among the transformations of a datum:
  *  - the area of interest is the smaller of the areas of use of the two systems (the world for a PROJ string);
  *  - the candidates are the transformations whose areas intersect it, ordered by: the known accuracy first, the larger
  *    intersection with the area of interest, the better accuracy, the shorter name, the greater name;
  *  - unless a candidate covers the whole area of interest, there is one more candidate after them:
  *    no shift at all, which is valid everywhere;
  *  - an area that crosses the antimeridian makes two candidates, one on each side of it;
  *  - a point is transformed by the first candidate whose area contains it, replaced by a later one that is more accurate
  *    (or as accurate and with a smaller area) and is not offshore;
  *  - a point outside of all the areas is transformed by the first candidate;
  *  - if there is one candidate, it is applied everywhere;
  *  - if the other system has `+towgs84`, PROJ does not know the accuracy of any candidate: the order is without
  *    the accuracies, and a point is transformed by the candidate with the smallest area that contains it.
  *
  * The areas are tested against the coordinates of the point in the source system. If that system is projected,
  * the area of a candidate is the bounding box, in the coordinates of that system, of the images of 21 points
  * on every side of the area in degrees. Such a box is wider than the area itself, and so the transformation
  * that is chosen for a point can depend on the direction.
  *
  * Between two datums of the registry of which neither is WGS 84, PROJ does not go through WGS 84: it searches
  * the registry for the transformations between the two datums (directly, through a third system, or through
  * the members of a datum ensemble). The candidates of that search (`ProjectionDatumPair.h`) are chosen for a point
  * by the same rule, and the transformations of the chosen one are applied to the geocentric coordinates
  * one after the other. A candidate can also be a transformation between two projected systems in their own
  * coordinates, which is applied without the projections (`applyPlanar`).
  */

namespace DB::Geo
{

class ProjectionDatumShift
{
public:
    /// Converts a point of an area of use (the longitude from Greenwich and the latitude in degrees) to the coordinates
    /// of a projected system as they are given to a transformation. Returns false if the point has no image.
    using Projector = std::function<bool(Float64 & x, Float64 & y)>;

    ProjectionDatumShift() = default;

    /// The projectors are empty for geographic systems.
    ProjectionDatumShift(
        const ProjectionDatum & from, const ProjectionEllipsoid & from_ellipsoid, const Projector & from_projector,
        const ProjectionDatum & to, const ProjectionEllipsoid & to_ellipsoid, const Projector & to_projector);

    /// False if no point is changed by the shift.
    [[nodiscard]] bool isNeeded() const { return needed; }

    /// Shifts a point: the longitude from Greenwich and the latitude, in radians. `x` and `y` are the coordinates
    /// of the point in the source system as they were given (they are used only if that system is projected).
    /// Returns false if the point is left as is. Throws an exception if the latitude is beyond a pole.
    bool apply(Float64 & lam, Float64 & phi, Float64 x, Float64 y) const;

    /// True if some points are transformed between the two projected systems in their own coordinates.
    [[nodiscard]] bool hasPlanar() const { return has_planar; }

    /// For a point for which PROJ chooses a transformation of the registry between the two projected systems themselves:
    /// transforms its coordinates in the source system, as they were given, to the ones in the target system and
    /// returns true. Such a point goes neither through the projections nor through `apply`.
    bool applyPlanar(Float64 x, Float64 y, Float64 & res_x, Float64 & res_y) const;

private:
    /// A transformation with a part of its area of use that does not cross the antimeridian.
    struct Candidate
    {
        /// `nullptr`: no shift.
        const ProjectionDatumOperation * operation = nullptr;
        /// The area in the coordinates in which the points are tested: the degrees for a geographic source system,
        /// its own coordinates for a projected one.
        Float64 min_x = 0;
        Float64 min_y = 0;
        Float64 max_x = 0;
        Float64 max_y = 0;
        /// The measure by which PROJ compares the areas of two candidates of the same accuracy.
        Float64 pseudo_area = 0;
    };

    /// A candidate between two datums with a part of its area of use that does not cross the antimeridian.
    struct PairCandidate
    {
        /// The index in `pair_found`.
        size_t index = 0;
        /// The area in the coordinates in which the points are tested.
        Float64 min_x = 0;
        Float64 min_y = 0;
        Float64 max_x = 0;
        Float64 max_y = 0;
        /// The measure by which PROJ compares the areas of two candidates of the same accuracy.
        Float64 pseudo_area = 0;
    };

    struct Side
    {
        ProjectionDatumKind kind = ProjectionDatumKind::Unknown;
        ProjectionEllipsoid ellipsoid;
        /// For `+towgs84`.
        ProjectionDatumOperation fixed{};
        /// For a datum of the table: the candidates in the order of preference.
        Vector<Candidate> candidates;
        /// The first candidate is applied to every point.
        bool everywhere = false;
        /// There is never a transformation with nonzero parameters, and the ellipsoid is always `ellipsoid`.
        bool constant = false;
        /// The other system has `+towgs84`. PROJ does not know the accuracy of `+towgs84`, and so of what it makes
        /// of it and of a transformation of this datum: the candidates are compared as if none of them had an accuracy.
        bool unknown_accuracy = false;
    };

    void addCandidate(Side & side, const ProjectionDatumOperation * operation, const ProjectionExtent & area,
        const Projector & from_projector, const Projector & to_projector) const;
    void fillKnown(Side & side, Int32 datum_code, const ProjectionEllipsoid & ellipsoid,
        const Projector & from_projector, const Projector & to_projector);

    /// The transformation to WGS 84 at the point (`nullptr` if there is none or it is the null one)
    /// and the ellipsoid on which the coordinates are taken.
    void select(const Side & side, Float64 x, Float64 y,
        const ProjectionDatumOperation *& operation, const ProjectionEllipsoid *& ellipsoid) const;

    /// The candidates between two datums of the registry of which neither is WGS 84. Returns false if the search
    /// does not know one of the datums.
    bool fillPair(
        const ProjectionDatum & from, const ProjectionEllipsoid & from_ellipsoid, const Projector & from_projector,
        const ProjectionDatum & to, const ProjectionEllipsoid & to_ellipsoid, const Projector & to_projector,
        const ProjectionExtent & from_area, const ProjectionExtent & to_area);

    /// The candidate between the two datums at the point; `nullptr` if there is nothing to apply.
    [[nodiscard]] const ProjectionPairCandidate * selectPair(Float64 x, Float64 y) const;

    Side source;
    Side target;
    ProjectionEllipsoid wgs84;
    /// For the search between two datums (see `ProjectionPairCandidate::SourceEllipsoid`).
    ProjectionEllipsoid grs80;
    ProjectionExtent area_of_interest{-180, -90, 180, 90};
    /// The search between two datums of the registry: what it has found, in the order of preference, and the same
    /// with the areas in the coordinates in which the points are tested.
    Vector<ProjectionPairCandidate> pair_found;
    Vector<PairCandidate> pair_candidates;
    /// The points are transformed by `pair_candidates` and not through WGS 84.
    bool pair = false;
    /// The only candidate between the two datums is applied to every point.
    bool pair_everywhere = false;
    /// Some candidates are transformations between the two projected systems in their own coordinates.
    bool has_planar = false;
    bool needed = false;
    /// The areas are in the coordinates of the projected source system.
    bool projected_source = false;
};

}
