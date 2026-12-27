#pragma once

#include <Common/Geometry/Collection.h>
#include <Common/Geometry/Geometry.h>

#include <string_view>
#include <utility>

/** Writing and reading of geometries in GeoJSON (RFC 7946), as `ST_AsGeoJSON` and `ST_GeomFromGeoJSON` of PostGIS do it.
  *
  * A geometry is one object: `{"type":"Point","coordinates":[1,2]}`,
  * `{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,0]]]}`. There are no Z and M coordinates and no spatial
  * reference identifiers in the geometry types, as in `Formats.h`: the reader drops the coordinates after the second
  * one and the member `crs`. A collection of geometries of different types is the object
  * `{"type":"GeometryCollection","geometries":[...]}`: it is read by the reader that takes `GeometryOrCollection`
  * and written by the writer that takes `CollectionView`, see `Collection.h`.
  *
  * A geometry of the type `Ring` is written as a polygon of one ring. Rings are written and read as they are:
  * they are neither closed nor reversed.
  *
  * Every function replaces the previous content of its result, keeping its memory.
  * If the reader throws an exception, the content of the geometry is unspecified.
  */

namespace DB::Geo
{

/// The bits of `options` of `writeGeoJSON`, which are the ones of `ST_AsGeoJSON`.
/// Write the member `bbox`, the bounding box.
constexpr Int64 GEOJSON_BBOX = 1;
/// Write the member `crs` with the short name of the spatial reference system, `EPSG:4326`.
constexpr Int64 GEOJSON_SHORT_CRS = 2;
/// Write the member `crs` with the long name, `urn:ogc:def:crs:EPSG::4326`. It has priority over the short one.
constexpr Int64 GEOJSON_LONG_CRS = 4;
/// Write the member `crs` with the short name unless the identifier is 4326, which is what GeoJSON means without `crs`.
constexpr Int64 GEOJSON_SHORT_CRS_UNLESS_4326 = 8;

constexpr int GEOJSON_DEFAULT_DIGITS = 9;
constexpr Int64 GEOJSON_DEFAULT_OPTIONS = GEOJSON_SHORT_CRS_UNLESS_4326;

/// The most levels of arrays and objects in the text that `readGeoJSON` takes: a value inside of that many of them
/// is an error. It is the limit of PostGIS; a geometry needs five.
constexpr size_t GEOJSON_MAX_DEPTH = 32;

/// GeoJSON as `ST_AsGeoJSON(geometry, max_decimal_digits, options)` writes it:
/// `{"type":"LineString","coordinates":[[1,2],[3,4]]}`, and with all options
/// `{"type":"Point","crs":{"type":"name","properties":{"name":"EPSG:3857"}},"bbox":[1.0,2.0,1.0,2.0],"coordinates":[1,2]}`.
///
/// - The coordinates are written by `writeCoordinate` with at most `max_decimal_digits` digits after the decimal point.
///   A coordinate that is not finite is written as `NaN`, `Infinity` or `-Infinity`, which is not JSON.
/// - An empty geometry has the coordinates `[]`. An empty line of a multi-line and an empty polygon of
///   a multi-polygon are `[]` too, and a ring without points is not written.
/// - `crs` is written if `srid` is positive and `options` ask for it. The name is `EPSG:<srid>`, which is what
///   PostGIS writes for an identifier of the EPSG registry (it writes another authority, or raises an error,
///   for the other ones).
/// - The numbers of `bbox` are written as `printf` does it with `%.*f`: always with `max_decimal_digits` digits
///   after the decimal point (six if `max_decimal_digits` is negative, and at most 1074, which is the longest
///   fraction of a `Float64`: PostGIS writes the zeros after it too). As in PostGIS, the box
///   of a polygon is the box of its exterior ring, and the box of an empty geometry is four zeros.
void writeGeoJSON(
    const GeometryView & geometry,
    String & out,
    int max_decimal_digits = GEOJSON_DEFAULT_DIGITS,
    Int64 options = GEOJSON_DEFAULT_OPTIONS,
    Int32 srid = 0);

/// The same for a geometry that can be a collection:
/// `{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[1,2]},...]}`.
/// The members `crs` and `bbox` are written for the collection only and not for its members. As in PostGIS:
/// - the box is the one of the members that are not empty, four zeros if all the members are empty, and it is
///   not written for a collection without members;
/// - a member that is empty is written with the coordinates `[]`, but a collection of empty members only
///   is written without them: `{"type":"GeometryCollection","geometries":[]}`.
void writeCollectionGeoJSON(
    const CollectionView & collection,
    String & out,
    int max_decimal_digits = GEOJSON_DEFAULT_DIGITS,
    Int64 options = GEOJSON_DEFAULT_OPTIONS,
    Int32 srid = 0);

/** Reads a geometry from a GeoJSON geometry object as `ST_GeomFromGeoJSON` does it.
  *
  * The text must be one value of JSON by its grammar (RFC 8259) with nothing but whitespace around it, nested not
  * deeper than `GEOJSON_MAX_DEPTH`; the bytes of strings above 0x7F are not checked to be UTF-8.
  * PostGIS takes more than that (comments, single quotes, a comma after the last element, `NaN`, any text after
  * the value): it is an error here.
  *
  * What is taken from the object is what PostGIS takes, found by experiments:
  * - The members `type`, `coordinates` and `crs` are found by their names in any letter case, and the name of
  *   the type is in any letter case too. If the object has several of them, the first spelling of the name is
  *   the one that counts, and its last value. A member that is `null` is a missing one.
  *   The other members are skipped.
  * - `coordinates` is an array of the depth of the type. A position is an array of two or more elements
  *   (the ones after the second are dropped); an empty array in the place of a position is skipped.
  *   A coordinate that is not a number is read as json-c converts it: a string as its number (`"1.5"`; zero if
  *   it is not a number), `true` as 1, anything else as 0.
  * - An empty line of a `MultiLineString` and an empty polygon of a `MultiPolygon` are kept, unless the whole
  *   geometry is empty. A ring without positions is skipped, and a polygon whose first ring has no positions
  *   is empty. An element of the `coordinates` of a `MultiPolygon` that is not an array is skipped.
  * - `crs` is not used, but an empty object in its place is an error, as in PostGIS.
  *
  * A line of one point and a ring of any number of points that is not closed are read as they are written,
  * which PostGIS does too.
  *
  * One difference in the numbers: an integer that does not fit in 64 bits is read as the number it is,
  * while PostGIS reads 2^64 (or -2^63) in its place.
  *
  * Throws an exception with the code `CANNOT_PARSE_TEXT` if the text is not JSON or not a geometry object, and
  * `BAD_ARGUMENTS` if it is a `GeometryCollection`, a `Feature` or a `FeatureCollection`.
  */
void readGeoJSON(std::string_view text, Geometry & geometry);

/** The same for a text that can be a `GeometryCollection`: an object with the member `geometries`, an array
  * of geometry objects. The members of a collection inside a collection are added in its place, in their order;
  * a collection inside a collection is two levels of the nesting of the text, which `GEOJSON_MAX_DEPTH` limits.
  * The function above throws an exception for a collection.
  *
  * As in PostGIS:
  * - `geometries` is found as the other members are, and the member `coordinates` of a collection is skipped;
  * - a collection without `geometries` (or with `null` in its place) is an error;
  * - a member is an object that is a geometry by the rules above: anything else in its place, also `null`,
  *   is an error;
  * - a member with empty `coordinates` is kept as an empty geometry, unless all the members of its collection
  *   are empty: then the collection, also one inside a collection, has no members (see `EmptyCollections`).
  *   It is so if no position of the text has a third element; with one, the empty members are kept;
  * - `crs` of a member is not looked at at all.
  *
  * Unlike PostGIS, `geometries` that is not an array is an error (PostGIS reads a collection without members).
  */
void readGeoJSON(std::string_view text, GeometryOrCollection & result);

/** The collections whose members are all empty, for the readers of GeoJSON and of GML.
  *
  * PostGIS reads the geometries of these formats as the ones with three coordinates, and makes the result
  * two-dimensional then if the positions tell so. A collection of empty members only, also one inside a collection,
  * loses its members by that: it becomes a collection without members. The readers do the same: they tell here
  * which members of the result were the members of such a collection, and remove them at the end if PostGIS
  * makes the geometry two-dimensional.
  */
class EmptyCollections
{
public:
    /// The members `[begin, end)` of the result are all the members of one collection, and all of them are empty.
    /// The collections inside of a collection are told before it.
    void add(size_t begin, size_t end);

    /// Removes the members that were told from the result, which is a collection.
    void removeFrom(GeometryOrCollection & result) const;

private:
    /// In the order of the members. The range of a collection has the ranges of the collections inside of it.
    Vector<std::pair<size_t, size_t>> ranges;
};

/// A number as the function `strtod` of C reads it, if the whole text is such a number: a decimal number (`1.5e3`,
/// `.5`, `5.`), a hexadecimal one (`0x1.8p3`), the infinity (`inf`, `infinity`) or `nan` (`nan(...)`), in any letter
/// case, after an optional sign. Returns false if the text is something else. A number that is too large is the
/// infinity, which `is_overflow` tells from the infinity that is written; a number that is too small is zero or
/// a subnormal number. The readers of GeoJSON and of KML read the numbers that PostGIS reads with `strtod` this way.
bool parseNumberOfC(std::string_view text, Float64 & value, bool & is_overflow);


/// The same as functions of SQL, see `Formats.h`: `srid` is the identifier of the geometry before it
/// and not an argument of the function of SQL.

/// `ST_AsGeoJSON(geometry)`, `ST_AsGeoJSON(geometry, max_decimal_digits)`,
/// `ST_AsGeoJSON(geometry, max_decimal_digits, options)`
void asGeoJSON(const CollectionView & geometry, Int32 srid, String & out);
void asGeoJSONWithDigits(const CollectionView & geometry, Int32 srid, Int64 max_decimal_digits, String & out);
void asGeoJSONWithOptions(const CollectionView & geometry, Int32 srid, Int64 max_decimal_digits, Int64 options, String & out);

/// `ST_GeomFromGeoJSON(text)`
void geomFromGeoJSON(std::string_view text, GeometryOrCollection & result);

}
