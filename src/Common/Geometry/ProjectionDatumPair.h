#pragma once

#include <Common/Geometry/ProjectionDefinition.h>
#include <Common/Geometry/ProjectionTables.h>

/** The search for the transformations between two datums of the EPSG registry of which neither is WGS 84.
  *
  * Internal to the projections (`Projections.h` is the public interface).
  *
  * The two transformations through WGS 84 that `ProjectionDatumShift` chooses independently for the two systems are
  * not what PostGIS (PROJ with the EPSG registry) does for such a pair: PROJ searches the registry for the
  * transformations between the two geographic systems, and its answer differs by meters, sometimes by hundreds of meters.
  * This is the search of PROJ on the built-in table of the transformations of the registry:
  *  - the transformations between the two systems themselves, unless they are superseded;
  *  - if there is none: two transformations through a third geographic system (WGS 84, ETRS89, a national system),
  *    whose areas of use intersect each other and the areas of use of the two systems, and whose datum is not older
  *    than both datums;
  *  - if the datum of one system is a datum ensemble (ETRS89): the transformations between the other system and
  *    the systems of the members of the ensemble (the national realizations of ETRS89);
  *  - "no change of the coordinates" as the last candidate;
  *  - if both systems are projected systems that were given by their codes: the transformations of the registry
  *    between these two systems in their own coordinates (offsets of the grid coordinates, similarity transformations
  *    of the plane), which do not go through the geographic coordinates at all;
  *  - the candidates whose areas intersect the area of interest (the smaller of the areas of use of the two systems)
  *    in the order of PROJ: the known accuracy first, the larger intersection with the area of interest, the better
  *    accuracy, fewer transformations, fewer steps of the pipeline of PROJ, the shorter name, the greater name.
  *
  * The grids of shifts are not supported. The transformations by grids are in the table, because their presence
  * changes the search (a pair with a transformation by a grid is not searched through a third system until the search
  * is repeated without the grids), but they are never applied: PROJ does the same when it does not have the file
  * of a grid.
  *
  * What is not reproduced: the transformations between the geocentric or three-dimensional systems of the two datums
  * (PROJ finds them for the frames that depend on time, such as the realizations of WGS 84), and the transformations
  * of a system with a prime meridian other than Greenwich (the ones of its sibling with Greenwich are taken).
  */

namespace DB::Geo
{

/// A transformation by parameters as a step of a candidate.
struct ProjectionPairStep
{
    /// Three translations in meters, three rotations in arc seconds (the position vector convention)
    /// and the scale correction in parts per million.
    const Float64 * parameters = nullptr;
    /// The point about which the rotation and the scale are applied (the transformation of Molodensky and Badekas),
    /// or `nullptr`.
    const Float64 * pivot = nullptr;
    /// The transformation is applied backwards.
    bool inverse = false;
};

/// What PROJ would apply to the points of an area.
struct ProjectionPairCandidate
{
    /// Two transformations, each of which can be a concatenated operation of two steps.
    static constexpr size_t max_steps = 4;

    /// The ellipsoid on which the coordinates of the source system are taken.
    enum class SourceEllipsoid : UInt8
    {
        /// The one of the source system.
        Own,
        /// PROJ takes GRS 1980 and WGS 84 as one ellipsoid when a transformation that changes nothing is between
        /// two systems on them, and then the coordinates on one of the two are taken as the ones on the other.
        WGS84,
        GRS80,
    };

    /// The transformations that change the coordinates, in the order in which they are applied to the geocentric
    /// coordinates. With no step, the geographic coordinates on the ellipsoid of the source system are converted
    /// to the ones on the ellipsoid of the target system.
    ProjectionPairStep steps[max_steps];
    size_t step_count = 0;
    /// The area of use in degrees.
    ProjectionExtent area{-180, -90, 180, 90};
    /// The accuracy in meters; negative if it is unknown.
    Float64 accuracy = -1;
    SourceEllipsoid source_ellipsoid = SourceEllipsoid::Own;
    /// A transformation between the two projected systems in their own coordinates (applied backwards if
    /// `planar_inverse`): the coordinates in the source system give the ones in the target system without
    /// the projections and the geocentric coordinates. `nullptr` for every other candidate.
    const ProjectionPlanarOperation * planar = nullptr;
    bool planar_inverse = false;
    /// The geographic coordinates are left as they are: the "ballpark" transformation of PROJ, or transformations
    /// that change nothing between two ellipsoids that PROJ takes as one.
    bool no_change = false;
    /// False for a transformation by a grid or by a method that is not supported: it is never chosen.
    bool applicable = true;
    bool grids = false;
    bool offshore = false;
    bool unnamed = false;
    bool priority = false;
};

/// The candidates between two datums (the codes of their geographic coordinate reference systems) in the order of
/// preference of PROJ. `from_area` and `to_area` are the areas of use of the two systems that are transformed
/// (`projected`: one of the two is a projected system), `from_system` and `to_system` are their EPSG codes if they were
/// given by the codes and 0 otherwise. Returns false if a datum is not in the tables of the search.
bool findProjectionPairCandidates(
    Int32 from, Int32 to, const ProjectionExtent & from_area, const ProjectionExtent & to_area,
    bool projected, Int32 from_system, Int32 to_system, Vector<ProjectionPairCandidate> & candidates);

}
