#pragma once

#include <Common/Geometry/ProjectionDefinition.h>
#include <Common/Geometry/Types.h>

#include <memory>
#include <string_view>

/** The map projections: the formulas between the geographic coordinates on an ellipsoid and the plane.
  *
  * Internal to the projections (`Projections.h` is the public interface).
  *
  * A method works in the units of PROJ: the longitude is relative to the central meridian and in radians, the plane
  * coordinates are in units of the semi-major axis and without the false easting and northing. The formulas and the
  * conventions (which parameters a projection takes, their defaults, the domain, the stopping rules of the iterations)
  * are the ones of PROJ, because the results must be the same as the ones of PostGIS to a micrometer.
  */

namespace DB::Geo
{

class ProjectionMethod
{
public:
    virtual ~ProjectionMethod() = default;

    /// Replaces the longitude and the latitude of every point by the plane coordinates.
    /// Returns the index of the first point that is outside the domain of the projection, or `count`.
    virtual size_t forward(Point * points, size_t count) const = 0;

    /// Replaces the plane coordinates of every point by the longitude and the latitude.
    /// Returns the index of the first point that is outside the range of the projection, or `count`.
    virtual size_t inverse(Point * points, size_t count) const = 0;
};

/// Makes a `ProjectionMethod` of a structure with the two functions for one point,
/// so that the loop over the points is compiled for every projection separately.
template <typename Formulas>
class ProjectionMethodOf final : public ProjectionMethod
{
public:
    explicit ProjectionMethodOf(const Formulas & formulas_) : formulas(formulas_) {}

    size_t forward(Point * points, size_t count) const override
    {
        for (size_t i = 0; i < count; ++i)
            if (!formulas.forward(points[i].x, points[i].y, points[i].x, points[i].y))
                return i;
        return count;
    }

    size_t inverse(Point * points, size_t count) const override
    {
        for (size_t i = 0; i < count; ++i)
            if (!formulas.inverse(points[i].x, points[i].y, points[i].x, points[i].y))
                return i;
        return count;
    }

private:
    Formulas formulas;
};

/// What a method gets to set itself up. A method can replace the values that PROJ lets it replace:
/// `utm` sets the central meridian, the scale and the false easting, `nzmg` sets the ellipsoid.
struct ProjectionSetup
{
    explicit ProjectionSetup(const ProjectionParameters & parameters_) : parameters(parameters_) {}

    const ProjectionParameters & parameters;
    ProjectionEllipsoid ellipsoid;
    /// `+lat_0`, `+lon_0` in radians, `+k_0` (or `+k`), `+x_0`, `+y_0` in meters.
    Float64 lat_0 = 0;
    Float64 lon_0 = 0;
    Float64 k_0 = 1;
    Float64 x_0 = 0;
    Float64 y_0 = 0;
};

/// Replaces the ellipsoid by the sphere of the radius of its semi-major axis: what the projections
/// that have no formulas for an ellipsoid do.
inline void makeProjectionSphere(ProjectionEllipsoid & ellipsoid)
{
    const Float64 a = ellipsoid.a;
    ellipsoid = ProjectionEllipsoid{};
    ellipsoid.a = a;
    ellipsoid.finish();
}

/// Replaces the ellipsoid by the sphere of the same surface area (the same as `+R_A`): what PostGIS does
/// for `mill` and `vandg`.
inline void makeProjectionAuthalicSphere(ProjectionEllipsoid & ellipsoid)
{
    const Float64 es = ellipsoid.es;
    const Float64 a = ellipsoid.a * (1 - es * (1 / 6.0 + es * (17 / 360.0 + es * (67 / 3024.0))));
    ellipsoid = ProjectionEllipsoid{};
    ellipsoid.a = a;
    ellipsoid.finish();
}

/// Creates the method `name` (the value of `+proj`). Throws an exception if there is no such projection
/// or if its parameters are wrong.
std::unique_ptr<ProjectionMethod> createProjectionMethod(std::string_view name, ProjectionSetup & setup);

/// The families of projections, each in its own file. They return `nullptr` if the name is not theirs.
std::unique_ptr<ProjectionMethod> createCylindricalProjectionMethod(std::string_view name, ProjectionSetup & setup);
std::unique_ptr<ProjectionMethod> createConicProjectionMethod(std::string_view name, ProjectionSetup & setup);
std::unique_ptr<ProjectionMethod> createAzimuthalProjectionMethod(std::string_view name, ProjectionSetup & setup);
std::unique_ptr<ProjectionMethod> createWorldProjectionMethod(std::string_view name, ProjectionSetup & setup);

/// The names of all projections, for the documentation and the tests.
void listProjectionMethods(Vector<std::string_view> & names);

}
