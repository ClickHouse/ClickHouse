#pragma once

#include <Common/Geometry/Collection.h>
#include <Common/Geometry/Geometry.h>

#include <string_view>

/** Reading and writing of geometries of any type in the text and binary formats of OGC and PostGIS.
  *
  * The readers accept what PostGIS accepts and the writers produce what PostGIS produces (`ST_AsText`, `ST_AsBinary`
  * and so on) character for character, which differs in details from the reader of `WKT.h` that follows Boost.Geometry.
  *
  * There are no Z and M coordinates and no spatial reference identifiers in the geometry types: the readers skip Z, M
  * and the identifier, and throw an exception for the curved types. A collection of geometries of different types
  * (`GEOMETRYCOLLECTION`) is read by the functions that take `GeometryOrCollection` and written by the ones
  * that take `CollectionView`, see `Collection.h`; a reader of one geometry throws an exception for a collection.
  *
  * What a reader takes and PostGIS does not: a line of one point, a ring of fewer than four points and a ring that
  * is not closed. They are geometries that the data types can hold, so they are read as they are written.
  * What cannot be held: an empty point inside of a multi-point (`MULTIPOINT(EMPTY, 1 2)`) and a ring without points
  * inside of a polygon. They are skipped by the readers, and the writers do not write a ring without points.
  * An empty line inside of a multi-line and an empty polygon inside of a multi-polygon are kept and written
  * as PostGIS writes them: `MULTILINESTRING(EMPTY,(1 2,3 4))`, `MULTIPOLYGON(((0 0,1 0,1 1,0 0)),EMPTY)`.
  *
  * A geometry of the type `Ring` is written as a polygon of one ring, and an empty `Point` as `POINT EMPTY`.
  * Rings are written as they are stored: the writers neither close nor reverse them.
  *
  * Every function replaces the previous content of its result (`String & out`, `Geometry &`), keeping its memory;
  * only `writeCoordinate` appends. If a reader throws an exception, the content of the geometry is unspecified.
  *
  * The input of the readers is not trusted: a count inside of binary data is checked against the size of the data
  * before anything is allocated.
  */

namespace DB::Geo
{

/// Appends a number the way PostGIS writes coordinates in all its text formats (`ST_AsText(geometry, max_decimal_digits)`).
/// The digits are the shortest ones that convert back to the same `Float64`; they are rounded, half to even on the decimal
/// digits, to at most `max_decimal_digits` digits after the decimal point, and the zeros at the end of the fraction
/// are dropped: `0.333333333333333` for 1/3 with 15 digits, `0.3` for 0.1 + 0.2, `123456789.12345679`.
/// A number whose magnitude is at least 1e15, or at most 1e-8, is written with an exponent, and `max_decimal_digits`
/// limits the digits of its mantissa: `1e+15`, `1.234567890123457e+19`, `1e-8`, `1.5e-20`; the mantissa is not
/// renormalized after the rounding (9.9996e20 with three digits is `10e+20`).
/// A number that is rounded to zero is `0`, also a negative one; the others are `NaN`, `Infinity`, `-Infinity`.
/// A negative `max_decimal_digits` is zero.
void writeCoordinate(Float64 value, int max_decimal_digits, String & out);

/// The longest fraction of a `Float64` in decimal digits, of the smallest number above zero: 2^-1074.
/// Every digit after it is a zero, for every number.
constexpr size_t MAX_FRACTION_DIGITS = 1074;

/// Appends a number as `printf` writes it with `%.*f`: with `digits_after_point` digits after the decimal point,
/// whatever their number is. They are the digits of the binary value, and the last one is rounded (a half to even).
/// A number that is not finite is `inf`, `-inf` or `nan`.
void writeFixedNotation(Float64 value, size_t digits_after_point, String & out);

/// The spatial reference identifier as PostGIS keeps it: zero (unknown) for a non-positive one,
/// and a number from 999000 to 999998 for one above 999999.
Int32 normalizeSRID(Int32 srid);


/// WKT and EWKT.

/// Reads a geometry in WKT or EWKT, the text formats of OGC and PostGIS: `POINT(1 2)`, `SRID=4326;POINT(1 2)`,
/// `POINT Z (1 2 3)`, `POINTM(1 2 3)`, `POLYGON EMPTY`, `MULTIPOINT(1 2, 3 4)`, `MULTIPOINT((1 2), (3 4))`.
/// The spatial reference identifier is written to `srid` if it is not null (0 if the text has none).
/// Throws an exception with the code `CANNOT_PARSE_TEXT` if the text is not a geometry,
/// and `BAD_ARGUMENTS` if it is a geometry of a type that is not supported (`GEOMETRYCOLLECTION`, `CIRCULARSTRING`, ...).
void readGeometryWKT(std::string_view text, Geometry & geometry, Int32 * srid = nullptr);

/// The same for a text that can be a collection of geometries of different types (`GEOMETRYCOLLECTION(...)`):
/// the members of a collection inside a collection are added in its place, in their order. All the members have
/// the same number of coordinates, as in PostGIS. The function above throws an exception for a collection.
void readGeometryWKT(std::string_view text, GeometryOrCollection & result, Int32 * srid = nullptr);

/// WKT as `ST_AsText` writes it: `POINT(1 2)`, `MULTIPOINT((1 2),(3 4))`, `POLYGON((0 0,1 0,1 1,0 0))`, `POINT EMPTY`.
void writeGeometryWKT(const GeometryView & geometry, String & out, int max_decimal_digits = 15);

/// EWKT as `ST_AsEWKT` writes it: with `SRID=n;` in front if `srid` is positive, and with the points of a multi-point
/// without parentheses: `SRID=4326;MULTIPOINT(1 2,3 4)`.
void writeGeometryEWKT(const GeometryView & geometry, String & out, int max_decimal_digits = 15, Int32 srid = 0);

/// The same for a geometry that can be a collection: `GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))`,
/// `GEOMETRYCOLLECTION EMPTY`.
void writeCollectionWKT(const CollectionView & collection, String & out, int max_decimal_digits = 15);
void writeCollectionEWKT(const CollectionView & collection, String & out, int max_decimal_digits = 15, Int32 srid = 0);


/// WKB, EWKB and HEXEWKB.

/// Reads a geometry in WKB (ISO, with the type codes of Z, M and ZM geometries) or in EWKB (PostGIS, with the flags
/// of Z, M and of the spatial reference identifier in the type code), of either byte order.
/// A point whose both coordinates are NaN is an empty point. Bytes after the geometry are ignored, as PostGIS does.
/// Throws an exception with the code `INCORRECT_DATA` if the data is not a geometry,
/// and `BAD_ARGUMENTS` if it is a geometry of a type that is not supported.
void readGeometryWKB(std::string_view data, Geometry & geometry, Int32 * srid = nullptr);

/// The same for WKB or EWKB in hexadecimal digits of either letter case, as PostGIS shows geometries.
void readGeometryHexWKB(std::string_view text, Geometry & geometry, Int32 * srid = nullptr);

/// The same for data that can be a collection of geometries of different types (the type 7): the members
/// of a collection inside a collection are added in its place, in their order. A member has the same coordinates
/// (Z, M) as the collection. The functions above throw an exception for a collection.
void readGeometryWKB(std::string_view data, GeometryOrCollection & result, Int32 * srid = nullptr);
void readGeometryHexWKB(std::string_view text, GeometryOrCollection & result, Int32 * srid = nullptr);

/// WKB of the standard as `ST_AsBinary` writes it. An empty point is a point with NaN coordinates;
/// a geometry without points is written without members (`MULTIPOLYGON(EMPTY)` is the same as `MULTIPOLYGON EMPTY`).
void writeGeometryWKB(const GeometryView & geometry, String & out, bool little_endian = true);

/// EWKB as `ST_AsEWKB` writes it: with the spatial reference identifier if `srid` is positive,
/// and with the empty members of multi-geometries.
void writeGeometryEWKB(const GeometryView & geometry, String & out, bool little_endian = true, Int32 srid = 0);

/// EWKB in hexadecimal digits (upper case) as `ST_AsHEXEWKB` writes it.
void writeGeometryHexEWKB(const GeometryView & geometry, String & out, bool little_endian = true, Int32 srid = 0);

/// The same for a geometry that can be a collection: the members are written one after another, each with a header
/// of its own and without a spatial reference identifier.
void writeCollectionWKB(const CollectionView & collection, String & out, bool little_endian = true);
void writeCollectionEWKB(const CollectionView & collection, String & out, bool little_endian = true, Int32 srid = 0);
void writeCollectionHexEWKB(const CollectionView & collection, String & out, bool little_endian = true, Int32 srid = 0);


/// TWKB ("tiny WKB", https://github.com/TWKB/Specification).

/// Reads a geometry as `ST_GeomFromTWKB` does. The bounding box, the size and the identifiers are skipped,
/// Z and M are dropped, and the bytes after the geometry are ignored. A ring that is not closed is closed,
/// as PostGIS does it. Throws `INCORRECT_DATA` if the data is not a geometry (also if a coordinate does not fit
/// in 64 bits), and `BAD_ARGUMENTS` for a collection.
void readGeometryTWKB(std::string_view data, Geometry & geometry);

/// The same for data that can be a collection of geometries of different types (the type 7): the members
/// of a collection inside a collection are added in its place, in their order. A member is a geometry with a header
/// of its own: it has its own precision, and its points do not continue the ones of the member before it.
/// As in PostGIS, a member has the same coordinates (Z, M) as the collection (`INCORRECT_DATA` otherwise).
/// The collections can be nested up to `MAX_GEOMETRY_COLLECTION_NESTING_DEPTH` levels (`TOO_DEEP_RECURSION` otherwise).
/// The function above throws an exception for a collection.
void readGeometryTWKB(std::string_view data, GeometryOrCollection & result);

/// TWKB as `ST_AsTWKB(geometry, precision, 0, 0, with_sizes, with_boxes)` writes it. `precision` is the number of
/// decimal digits that are kept, from -7 to 7 (`BAD_ARGUMENTS` otherwise). As in PostGIS, a point of a line or of
/// a ring that is equal to the previous one after the rounding is not written while the line keeps two points and
/// the ring four. Throws `BAD_ARGUMENTS` if a coordinate multiplied by 10^precision is 2^62 or more
/// (PostGIS writes a wrong number then).
void writeGeometryTWKB(
    const GeometryView & geometry, String & out, Int64 precision = 0, bool with_sizes = false, bool with_boxes = false);

/// The same for a geometry that can be a collection: the number of the members and the members one after another,
/// each as a geometry of its own, with its size and its bounding box if they are asked for. The bounding box
/// of the collection is the one of all its points. As in PostGIS, a collection of empty members only is written
/// as an empty collection, without the members.
void writeCollectionTWKB(
    const CollectionView & collection, String & out, Int64 precision = 0, bool with_sizes = false, bool with_boxes = false);


/// GeoHash.

/// The GeoHash of a geometry as `ST_GeoHash(geometry, max_chars)` gives it: of the point, or of the centre of the
/// bounding box of another geometry. With `max_chars <= 0` the length is 20 for a point, and for other geometries
/// as many characters as the bounding box fits a cell of the hash: none for a large geometry, and at most 20,
/// which is the length for a bounding box that is a point. Returns false for an empty geometry.
/// Throws `BAD_ARGUMENTS` if a point is not inside of [-180, 180] x [-90, 90] (a NaN is not),
/// or if `max_chars` is above `MAX_GEOHASH_LENGTH`.
bool geoHash(const GeometryView & geometry, Int64 max_chars, String & out);

constexpr Int64 MAX_GEOHASH_LENGTH = 1000;

/// The cell of a GeoHash (`ST_Box2dFromGeoHash`): of its first `precision` characters, or of all of them if
/// `precision` is negative or larger than the length. The hash is in any letter case.
/// Throws `BAD_ARGUMENTS` for a character that is not of the alphabet.
Box boxFromGeoHash(std::string_view hash, Int64 precision = -1);

/// The cell as a polygon (`ST_GeomFromGeoHash`) and its centre (`ST_PointFromGeoHash`). As in PostGIS, the cell of
/// a hash so long that the cell has no width or no height is a `LineString` of two points, or a `Point`.
void geomFromGeoHash(std::string_view hash, Int64 precision, Geometry & result);
void pointFromGeoHash(std::string_view hash, Int64 precision, Point & result);


/// Encoded polyline (https://developers.google.com/maps/documentation/utilities/polylinealgorithm).

/// As `ST_AsEncodedPolyline`: of a `LineString` or a `MultiPoint` (`BAD_ARGUMENTS` for the other types);
/// `x` is the longitude and `y` is the latitude. A negative `precision` is 5.
/// Throws `BAD_ARGUMENTS` if a coordinate, or a difference of two consecutive coordinates, multiplied by 10^precision
/// is not a number of 32 bits: the format holds no more. (PostGIS writes a wrong text then,
/// and also for a difference outside of [-2^30, 2^30), which is written here as the format defines it.)
void writeEncodedPolyline(const GeometryView & geometry, Int64 precision, String & out);

/// As `ST_LineFromEncodedPolyline`: reads a `LineString`; a point that is equal to the previous one is skipped.
/// Throws `BAD_ARGUMENTS` if the text is not an encoded polyline, or if a coordinate is not a number of 32 bits.
void readEncodedPolyline(std::string_view text, Int64 precision, Geometry & geometry);


/// Other text formats. `false` is returned where PostGIS returns NULL: for an empty geometry.
/// A member without points (an empty line of a multi-line, an empty polygon of a multi-polygon) is not written.

/// The path data of SVG as `ST_AsSVG(geometry, relative, max_decimal_digits)` writes it; `y` is negated.
/// Absolute: `M 0 0 L 10 0 10 -10 Z`, a point is `cx="1" cy="-2"`. Relative: `M 0 0 l 10 0 0 -10 z`, a point is
/// `x="1" y="-2"`; the coordinates of a relative path are rounded to `max_decimal_digits` digits first, a half away
/// from zero, and a difference is the rounded coordinate minus the sum of the differences written before it,
/// as in PostGIS. The lines and the rings are separated by a space, the points of a multi-point by a comma.
/// An empty geometry is an empty string.
void writeSVGPath(const GeometryView & geometry, bool relative, int max_decimal_digits, String & out);

/// The same for a geometry that can be a collection: the members that are not empty, separated by a semicolon,
/// `cx="1" cy="-2";M 0 0 L 1 -1`. A relative path of a member starts with its own absolute point.
void writeCollectionSVGPath(const CollectionView & collection, bool relative, int max_decimal_digits, String & out);

/// KML as `ST_AsKML(geometry, max_decimal_digits)` writes it: `<Point><coordinates>1,2</coordinates></Point>`;
/// a multi-geometry is a `MultiGeometry`.
bool writeKML(const GeometryView & geometry, int max_decimal_digits, String & out);

/// The same for a geometry that can be a collection. KML has no element for a collection of geometries
/// of different types, and `ST_AsKML` raises an error for it: `BAD_ARGUMENTS` is thrown, unless the collection
/// is empty, for which `false` is returned, as PostGIS returns NULL.
bool writeCollectionKML(const CollectionView & collection, int max_decimal_digits, String & out);

/// GML as `ST_AsGML(version, geometry, max_decimal_digits)` writes it with the default options:
/// `<gml:Point><gml:coordinates>1,2</gml:coordinates></gml:Point>` of the version 2,
/// `<gml:Point><gml:pos srsDimension="2">1 2</gml:pos></gml:Point>` of the version 3.
/// With a positive `srid` the outermost element has the attribute `srsName="EPSG:<srid>"`, which is what PostGIS
/// writes for an identifier of the EPSG registry (it writes another authority, or no attribute, for the other ones).
/// Throws `BAD_ARGUMENTS` if `version` is not 2 or 3.
bool writeGML(const GeometryView & geometry, int version, int max_decimal_digits, String & out, Int32 srid = 0);

/// The same for a geometry that can be a collection, in both versions:
/// `<gml:MultiGeometry><gml:geometryMember><gml:Point>...</gml:Point></gml:geometryMember>...</gml:MultiGeometry>`.
/// The attribute `srsName` is written for the `MultiGeometry` only. A member that is empty is an element without
/// content, `<gml:Point/>` (`<gml:Curve/>`, `<gml:MultiCurve/>` and `<gml:MultiSurface/>` for a line, a multi-line and
/// a multi-polygon of the version 3), as PostGIS writes it; `false` is returned if all the members are empty.
bool writeCollectionGML(const CollectionView & collection, int version, int max_decimal_digits, String & out, Int32 srid = 0);

/// The degrees, minutes and seconds of a point as `ST_AsLatLonText(point, format)` writes them: the latitude (`y`),
/// a space, the longitude (`x`), both in the same format; `2°19'29.928"S 3°14'3.243"W` in the default format,
/// `D°M'S.SSS"C`, which an empty `format` means.
///
/// In a format, `D`, `M` and `S` are the degrees, the minutes and the seconds, and `C` is the letter of the direction
/// (N, S, E, W); the other characters are written as they are. The count of the letters is the least width of
/// the number, and the letters after a point are its decimal digits: `DDD.DDDD`. A format must have `D`; with `M`
/// the degrees are whole, with `S` the minutes are whole too. Without `C` the degrees of a southern latitude and
/// of a western longitude are negative.
///
/// A latitude outside of [-90, 90] and a longitude outside of [-180, 180] are brought into the range, as PostGIS does.
/// Throws `BAD_ARGUMENTS` if the geometry is not a point, if it is empty, if a coordinate is not finite,
/// and if the format is wrong.
void writeLatLonText(const GeometryView & point, std::string_view format, String & out);


/** The same as functions of SQL: one function for every overload of a function of PostGIS, with the parameters
  * in the order of its arguments, to be registered as they are.
  *
  * The geometry of a function that writes the spatial reference identifier is followed by `srid`: the identifier
  * of that geometry, which is not an argument of the function of SQL (zero if the geometry has none).
  */

/// `ST_AsText(geometry)`, `ST_AsText(geometry, max_decimal_digits)`
void asText(const CollectionView & geometry, String & out);
void asTextWithDigits(const CollectionView & geometry, Int64 max_decimal_digits, String & out);

/// `ST_AsEWKT(geometry)`, `ST_AsEWKT(geometry, max_decimal_digits)`
void asEWKT(const CollectionView & geometry, Int32 srid, String & out);
void asEWKTWithDigits(const CollectionView & geometry, Int32 srid, Int64 max_decimal_digits, String & out);

/// `ST_AsBinary(geometry)`, `ST_AsBinary(geometry, byte_order)`: the big-endian byte order if `byte_order` starts with
/// `XDR` in any letter case, and the little-endian one otherwise, as in PostGIS.
void asBinary(const CollectionView & geometry, String & out);
void asBinaryWithByteOrder(const CollectionView & geometry, std::string_view byte_order, String & out);

/// `ST_AsEWKB(geometry)`, `ST_AsEWKB(geometry, byte_order)`
void asEWKB(const CollectionView & geometry, Int32 srid, String & out);
void asEWKBWithByteOrder(const CollectionView & geometry, Int32 srid, std::string_view byte_order, String & out);

/// `ST_AsHEXEWKB(geometry)`, `ST_AsHEXEWKB(geometry, byte_order)`
void asHexEWKB(const CollectionView & geometry, Int32 srid, String & out);
void asHexEWKBWithByteOrder(const CollectionView & geometry, Int32 srid, std::string_view byte_order, String & out);

/// `ST_AsTWKB(geometry)`, `ST_AsTWKB(geometry, precision)`,
/// `ST_AsTWKB(geometry, precision, precision_z, precision_m, with_sizes, with_boxes)`: the precisions of Z and M
/// are not used and not checked, as PostGIS does for a geometry without Z and M.
void asTWKB(const CollectionView & geometry, String & out);
void asTWKBWithPrecision(const CollectionView & geometry, Int64 precision, String & out);
void asTWKBWithOptions(
    const CollectionView & geometry, Int64 precision, Int64 precision_z, Int64 precision_m, bool with_sizes, bool with_boxes, String & out);

/// `ST_GeomFromText(text)` and `ST_GeomFromEWKT(text)`; `ST_GeomFromWKB(data)` and `ST_GeomFromEWKB(data)`;
/// a geometry from hexadecimal digits; `ST_GeomFromTWKB(data)`
void geomFromText(std::string_view text, GeometryOrCollection & result);
void geomFromWKB(std::string_view data, GeometryOrCollection & result);
void geomFromHexWKB(std::string_view text, GeometryOrCollection & result);
void geomFromTWKB(std::string_view data, GeometryOrCollection & result);

/// `ST_GeoHash(geometry)`, `ST_GeoHash(geometry, max_chars)`
bool geoHashFull(const GeometryView & geometry, String & out);
bool geoHashWithLength(const GeometryView & geometry, Int64 max_chars, String & out);

/// `ST_GeomFromGeoHash(hash)`, `ST_GeomFromGeoHash(hash, precision)`
void geomFromGeoHashFull(std::string_view hash, Geometry & result);
void geomFromGeoHashWithPrecision(std::string_view hash, Int64 precision, Geometry & result);

/// `ST_Box2dFromGeoHash(hash)`, `ST_Box2dFromGeoHash(hash, precision)`: there is no type of a box, so the cell
/// is returned as the polygon of its corners, `(xmin ymin, xmin ymax, xmax ymax, xmax ymin, xmin ymin)`:
/// always a polygon, also for a cell without a width or a height.
void box2dFromGeoHashFull(std::string_view hash, Geometry & result);
void box2dFromGeoHashWithPrecision(std::string_view hash, Int64 precision, Geometry & result);

/// `ST_PointFromGeoHash(hash)`, `ST_PointFromGeoHash(hash, precision)`
void pointFromGeoHashFull(std::string_view hash, Point & result);
void pointFromGeoHashWithPrecision(std::string_view hash, Int64 precision, Point & result);

/// `ST_AsEncodedPolyline(geometry)`, `ST_AsEncodedPolyline(geometry, precision)`
void asEncodedPolyline(const GeometryView & geometry, String & out);
void asEncodedPolylineWithPrecision(const GeometryView & geometry, Int64 precision, String & out);

/// `ST_LineFromEncodedPolyline(text)`, `ST_LineFromEncodedPolyline(text, precision)`
void lineFromEncodedPolyline(std::string_view text, Geometry & result);
void lineFromEncodedPolylineWithPrecision(std::string_view text, Int64 precision, Geometry & result);

/// `ST_AsSVG(geometry)`, `ST_AsSVG(geometry, relative)`, `ST_AsSVG(geometry, relative, max_decimal_digits)`:
/// the path is relative if `relative` is not zero.
void asSVG(const CollectionView & geometry, String & out);
void asSVGRelative(const CollectionView & geometry, Int64 relative, String & out);
void asSVGWithDigits(const CollectionView & geometry, Int64 relative, Int64 max_decimal_digits, String & out);

/// `ST_AsKML(geometry)`, `ST_AsKML(geometry, max_decimal_digits)`
bool asKML(const CollectionView & geometry, String & out);
bool asKMLWithDigits(const CollectionView & geometry, Int64 max_decimal_digits, String & out);

/// `ST_AsGML(geometry)`, `ST_AsGML(geometry, max_decimal_digits)`: GML 2;
/// `ST_AsGML(version, geometry)`, `ST_AsGML(version, geometry, max_decimal_digits)`
bool asGML(const CollectionView & geometry, Int32 srid, String & out);
bool asGMLWithDigits(const CollectionView & geometry, Int32 srid, Int64 max_decimal_digits, String & out);
bool asGMLOfVersion(Int64 version, const CollectionView & geometry, Int32 srid, String & out);
bool asGMLOfVersionWithDigits(Int64 version, const CollectionView & geometry, Int32 srid, Int64 max_decimal_digits, String & out);

/// `ST_AsLatLonText(point)`, `ST_AsLatLonText(point, format)`
void asLatLonText(const GeometryView & point, String & out);
void asLatLonTextWithFormat(const GeometryView & point, std::string_view format, String & out);

}
