#pragma once

#include <Common/Geometry/Collection.h>

#include <base/types.h>

/** The functions of PostGIS for a geometry that can be a collection of geometries of different types
  * (`GEOMETRYCOLLECTION`), where the answer for a collection is not the answers for its members put together.
  * A geometry that is not a collection is its only member (`CollectionView`), and the answer for it is the one
  * of the function of one geometry.
  */

namespace DB::Geo
{

/// `GeometryType(geometry)`: `GEOMETRYCOLLECTION`; `ST_GeometryType(geometry)`: `ST_GeometryCollection`.
void geometryTypeOfCollection(const CollectionView & geometry, String & result);
void geometryTypeSTOfCollection(const CollectionView & geometry, String & result);

/// `ST_NumGeometries(geometry)`: the number of the members of a collection, the empty ones too.
UInt64 numGeometriesOfCollection(const CollectionView & geometry);

/// `ST_GeometryN(geometry, n)`: the member of a collection, counted from one. False if there is no such member.
bool geometryNOfCollection(const CollectionView & geometry, Int64 n, Geometry & result);

/// `ST_IsCollection(geometry)`: a collection is one, as a multi-geometry is.
bool isCollectionOfCollection(const CollectionView & geometry);

/// `ST_StartPoint(geometry)`: the first point of the first member of a collection, as PostGIS returns it.
bool startPointOfCollection(const CollectionView & geometry, Point & result);

/// The members of the highest dimension that the collection has (the areas if there is one, else the lines, else
/// the points) as one geometry: a `MultiPolygon`, a `MultiLineString` or a `MultiPoint`. Many functions of PostGIS
/// look only at them: the centroid of a collection is the centroid of its areas. An empty `Point` if there is none.
void membersOfHighestDimension(std::span<const GeometryView> members, Geometry & result);

/// Whether the members that have points are all points, all lines or all areas: then `membersOfHighestDimension`
/// is all of them, and the collection is what a multi-geometry of them is.
bool haveOneDimension(std::span<const GeometryView> members);

/// The members of a collection of one dimension (see `haveOneDimension`) as the geometry that the collection is:
/// the multi-geometry of its points or of its lines, or the union of its polygons. The polygons of a collection
/// can overlap and share sides, which the polygons of a `MultiPolygon` cannot, so they are united
/// if they are from more than one member.
void membersOfOneDimension(std::span<const GeometryView> members, Geometry & result);

/** The members of a collection with all its points as one `MultiPoint` and all its lines as one `MultiLineString`.
  * The polygons stay as they are: the polygons of a collection can overlap, which the polygons of a `MultiPolygon`
  * cannot. The members without points are left out.
  *
  * It is for a function of two geometries whose result for a union of geometries follows from its results
  * for the geometries (the distance, an intersection): for two collections it is computed for every pair of their
  * members, and a collection can have thousands of points, which are one geometry here.
  */
class MembersWithMergedPointsAndLines
{
public:
    /// A collection of that many members and more is worth the copy of its points.
    static constexpr size_t min_members = 8;

    /// The result refers to the object and to the members that were given.
    std::span<const GeometryView> assign(std::span<const GeometryView> members);

private:
    Geometry points;
    Geometry lines;
    Vector<Part> points_parts;
    Vector<Part> lines_parts;
    Vector<GeometryView> views;
};

/// The lines and the rings of the members as one `MultiLineString` (a ring that is not closed gets its closing point),
/// and, with `with_points`, every point of the members as a line of one point: what a function that looks only
/// at the vertices and the segments of a geometry (the Hausdorff distance, the minimum clearance) or only at its lines
/// (the merging of lines) is given for a collection.
void linesOfMembers(std::span<const GeometryView> members, bool with_points, Geometry & result);

/// `ST_Boundary` of a geometry that can be a collection. The boundary of a collection is the boundaries of its members:
/// their points as one `MultiPoint` and their lines as one `LineString` or `MultiLineString`; a collection of the two
/// if there are both, and a collection without members if there is none. (PostGIS has an empty point in the `MultiPoint`
/// for every member that is a point.)
void boundaryOfCollection(const CollectionView & geometry, GeometryOrCollection & result);

/// All the points of the members as one `MultiPoint`, in their order: what a function of the set of the points
/// (a hull, a bounding box, a triangulation) is given for a collection.
void pointsOfMembers(std::span<const GeometryView> members, Geometry & result);

}

namespace DB::Geo
{

/// `ST_CoordDim(geometry)`: the points have two coordinates, also the ones of a collection without members.
Int64 coordDimOfCollection(const CollectionView & geometry);

/// `ST_Dimension(geometry)`: the largest dimension of the types of the members of a collection, the empty ones too;
/// zero for a collection without members.
Int64 topologicalDimensionOfCollection(const CollectionView & geometry);

/// `ST_IsClosed(geometry)`: whether every member of a collection is closed; false for a collection without members.
bool isClosedOfCollection(const CollectionView & geometry);

/// `ST_OrderingEquals(geometry1, geometry2)`: two collections are equal if they have the same members in the same order.
/// A collection is not equal to a geometry that is not one.
bool orderingEqualsOfCollections(const CollectionView & first, const CollectionView & second);

/// `ST_Collect(geometry1, geometry2)`: a multi-geometry of two points, two lines or two polygons, as `collect`;
/// a collection of the two geometries otherwise. The members of an argument that is a collection are members
/// of the result (PostGIS keeps a collection inside the collection).
void collectOfCollections(const CollectionView & first, const CollectionView & second, GeometryOrCollection & result);

/// `ST_Collect(geometry[])`: the multi-geometry of points, of lines or of polygons, as `collectList` makes it,
/// and a collection of the geometries for geometries of other or of different types. False (NULL) for no geometries.
bool collectListOfCollections(std::span<const GeometryView> geometries, GeometryOrCollection & result);

/// `ST_Summary` of a geometry that can be a collection: the summaries of the members, each moved by two spaces
/// (but for the lines of the rings of polygons, which PostGIS does not move).
void summaryOfCollection(const CollectionView & geometry, String & result);

/// `ST_CollectionExtract(geometry)`: the members of the highest dimension of a collection as one multi-geometry;
/// the collection without members as it is. `ST_CollectionExtract(geometry, type)`: the points (1), the lines (2)
/// or the polygons (3) of the members as one multi-geometry, which is empty if there are none; with the type 0
/// it is the form without the type.
void collectionExtractOfCollection(const CollectionView & geometry, GeometryOrCollection & result);
void collectionExtractTypeOfCollection(const CollectionView & geometry, Int64 type, GeometryOrCollection & result);

/// `ST_CollectionHomogenize(geometry)`: the points of the members of a collection as one `Point` or `MultiPoint`,
/// the lines as one `LineString` or `MultiLineString`, the polygons as one `Polygon` or `MultiPolygon`. The result is
/// the one of them if the others are not there, and the collection of them, in this order, otherwise.
void collectionHomogenizeOfCollection(const CollectionView & geometry, GeometryOrCollection & result);

/// `ST_Normalize(geometry)`: the members of a collection normalized, in the descending order: by the type
/// (`MultiPolygon`, `Polygon`, `MultiLineString`, `LineString`, `MultiPoint`, `Point`), then part by part
/// (of two parts the one with more points is greater; with the same number of points they are compared point by point).
void normalizeOfCollection(const CollectionView & geometry, GeometryOrCollection & result);

}
