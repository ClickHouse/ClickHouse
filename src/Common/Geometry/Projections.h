#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Types.h>

#include <memory>
#include <span>
#include <string_view>

/** Coordinate reference systems and the transformation of coordinates between them: what `ST_Transform` of PostGIS does.
  *
  * A coordinate reference system is given by
  *  - an SRID: the code of the EPSG registry (4326, 3857, 32633, 27700), or the code of ESRI for the few systems
  *    that PostGIS has under such SRIDs (54009). The universal families (UTM and the like) are computed,
  *    the other ones come from a built-in table; a code that is not there is an error that asks for a PROJ string;
  *  - a string: `EPSG:4326`, `ESRI:54009`, `urn:ogc:def:crs:EPSG::4326`, or a PROJ string
  *    such as `+proj=utm +zone=33 +datum=WGS84` or `+proj=lcc +lat_1=49 +lat_2=44 +lat_0=46.5 +lon_0=3 +ellps=GRS80`.
  *
  * The coordinates of a geographic system are the longitude and the latitude in degrees, in this order,
  * and the ones of a projected system are the easting and the northing, whatever the order of the axes
  * in the definition of the system is (the same as in PostGIS).
  *
  * The results are the ones of PostGIS with PROJ, to a micrometer for the projections. The datum shift is done
  * by the transformations of Helmert of the EPSG registry (chosen by the position of the point, as PROJ does)
  * or of `+towgs84`; there are no grid shifts, so where PROJ uses a grid (if it is installed), the result differs
  * by the accuracy of the transformation of Helmert.
  */

namespace DB::Geo
{

class CoordinateTransformation
{
public:
    /// Throws an exception if a definition is wrong or the system is not known.
    CoordinateTransformation(std::string_view from, std::string_view to);
    CoordinateTransformation(Int64 from_srid, Int64 to_srid);
    CoordinateTransformation(std::string_view from, Int64 to_srid);
    CoordinateTransformation(Int64 from_srid, std::string_view to);

    CoordinateTransformation(CoordinateTransformation &&) noexcept;
    CoordinateTransformation & operator=(CoordinateTransformation &&) noexcept;
    ~CoordinateTransformation();

    /// The coordinates are not changed at all.
    [[nodiscard]] bool isIdentity() const;

    /// Transforms a point in place. Throws an exception if the point is outside the domain of a projection
    /// (the latitude is beyond a pole, the point is on the other side of the globe for an azimuthal projection, and so on).
    /// A point with a NaN becomes (NaN, NaN), and a point with an infinity becomes (Inf, Inf), as in PostGIS.
    void apply(Point & point) const;

    /// Transforms the points in place; it is much faster than doing it one by one.
    void apply(std::span<Point> points) const;

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

/// Transforms all points of a geometry. The last transformations of a thread are kept, so calling it for every row
/// with the same systems does not parse the definitions again.
void transform(const GeometryView & geometry, std::string_view from, std::string_view to, Geometry & result);
void transform(const GeometryView & geometry, Int64 from_srid, Int64 to_srid, Geometry & result);
void transform(const GeometryView & geometry, std::string_view from, Int64 to_srid, Geometry & result);
void transform(const GeometryView & geometry, Int64 from_srid, std::string_view to, Geometry & result);

/// Whether the SRID is of a geographic system (the coordinates are degrees); throws an exception if the SRID is not known.
bool isGeographicCoordinateSystem(Int64 srid);

/// The SRIDs of all coordinate reference systems that are known without a PROJ string, in increasing order.
void listCoordinateSystems(Vector<Int64> & srids);

/// The names of the projections that a PROJ string can have in `+proj`.
void listProjections(Vector<std::string_view> & names);

}
