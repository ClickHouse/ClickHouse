#pragma once

#include <Common/Geometry/Collection.h>
#include <Common/Geometry/Geometry.h>

#include <string_view>

/** Reading of geometries from GML (Geography Markup Language, versions 2.1.2 and 3.1.1) and from KML (Keyhole Markup
  * Language), as `ST_GeomFromGML` and `ST_GeomFromKML` of PostGIS do it. The readers read what `asGML` and `asKML`
  * of `Formats.h` write, and the other forms of the two-dimensional geometries that PostGIS reads.
  *
  * There are no Z and M coordinates and no spatial reference identifiers in the geometry types, as in `Formats.h`:
  * the third coordinate is checked and dropped, and the attribute `srsName` is not used. A collection of geometries
  * of different types is read by the readers that take `GeometryOrCollection`, see `Collection.h`; the readers
  * of one geometry throw an exception for it.
  *
  * The document is read by a small reader of XML of this file: elements, attributes, character data, the predefined
  * entities and the references to characters, `CDATA` sections, comments, processing instructions and the XML
  * declaration. The document must be well-formed. A document type declaration is not supported, so there are no
  * other entities. The names of the elements are compared without their namespace prefixes, and the namespaces are
  * not checked. The elements can be nested up to 257 levels, as in PostGIS.
  *
  * The bytes of the document are read as they are. So the encoding in the XML declaration, if there is one, must be
  * UTF-8, ASCII, or one of the encodings where the characters of ASCII are the same bytes and these bytes are not
  * parts of the other characters (ISO 8859, the code pages 1250 to 1258 of Windows, KOI8, EUC); PostGIS reads
  * the documents in the other encodings too. The bytes are not checked to be valid in the encoding.
  *
  * The readers do not recurse deeper than the limit of the nesting, and allocate memory in proportion to the
  * size of the document.
  */

namespace DB::Geo
{

/** Reads a geometry from an element of GML.
  *
  * The elements (the prefix `gml:` is optional):
  * - `Point` with one position;
  * - `LineString` with two or more positions; `Curve` with `segments` of `LineStringSegment`, each of which starts
  *   where the one before it ends;
  * - `Polygon` with `outerBoundaryIs` or `exterior`, and `innerBoundaryIs` or `interior` elements, of `LinearRing`:
  *   a ring has four or more positions, and the last one is the same as the first one; `LinearRing` alone, which
  *   is a polygon; `Surface` with `patches` of one `PolygonPatch`;
  * - `MultiPoint` with `pointMember` and `pointMembers`; `MultiLineString` with `lineStringMember`; `MultiCurve`
  *   with `curveMember` and `curveMembers`; `MultiPolygon` with `polygonMember`; `MultiSurface` with `surfaceMember`
  *   and `surfaceMembers`.
  *
  * The positions are in `coordinates` (`1,2 3,4`; the attributes `cs`, `ts` and `decimal` change the separators),
  * `pos` and `posList` (`1 2 3 4`; the attribute `srsDimension` is the number of the coordinates of a position, 2 or
  * 3), `coord` with `X` and `Y`, and `pointProperty` or `pointRep` with a `Point`, in any combination. The elements
  * that are not known are skipped. An element `Point`, `LineString` or `Polygon` without content is an empty geometry,
  * and so is a multi-geometry without members.
  *
  * The texts of the positions are read exactly as PostGIS reads them, with what is not obvious in it: a number is
  * `[+-]digits[.digits][e[+-]digits]`, a number is separated from the next one in `pos` and `posList` by one space
  * and can have other whitespace around it, there is no whitespace inside of a position in `coordinates`, what has
  * no digits at the end of a text is ignored, and so are the numbers at the end of `posList` that are fewer than
  * a position if a space or such a text follows them.
  *
  * What differs from PostGIS:
  * - `srsName` is not read, so an unknown name is not an error, the coordinates are not swapped for the geographic
  *   systems with the names of the form `urn:ogc:def:crs:EPSG::4326`, and the parts with their own `srsName` are not
  *   converted;
  * - an element in a namespace other than the one of GML is read by its name;
  * - an empty point in a `MultiPoint` is skipped;
  * - a geometry that refers to another element of the document with `xlink:href`, which PostGIS reads in its place,
  *   is an error;
  * - the character data and the comments between the elements of `pointMembers` are skipped, while PostGIS reads
  *   the next point one more time for each of them, or fails if there is no next point.
  *
  * Throws an exception with the code `CANNOT_PARSE_TEXT` if the text is not XML or not a geometry of GML, and
  * `BAD_ARGUMENTS` if it is a `MultiGeometry`, a `Triangle`, a `Tin` or a `PolyhedralSurface`, or has a reference.
  */
void readGML(std::string_view text, Geometry & geometry);

/** The same for a document that can be a collection of geometries of different types, `MultiGeometry`:
  * `<gml:MultiGeometry><gml:geometryMember><gml:Point>...</gml:Point></gml:geometryMember>...</gml:MultiGeometry>`.
  * The members of a `MultiGeometry` inside of it are added in its place, in their order, and the collections can be
  * nested up to `MAX_GEOMETRY_COLLECTION_NESTING_DEPTH` levels (`TOO_DEEP_RECURSION` otherwise). The function above
  * throws an exception for a collection.
  *
  * As PostGIS reads it:
  * - a member is the first element inside of `geometryMember`, and also of `pointMember`, `lineStringMember` and
  *   `polygonMember`, whatever its type is: any geometry that is read alone; the other elements are skipped;
  * - the members are read up to an element of a member without content (`<gml:geometryMember/>`): the ones
  *   after it are not read; an element of a member with content and without an element in it is an error;
  * - an element `Point`, `LineString` or `Polygon` without content is an empty member, but it is an error
  *   if no position of the document is without the third coordinate (also for such an element inside
  *   of a multi-geometry that is a member);
  * - with such a position, a `MultiGeometry` whose members are all empty has no members (see `EmptyCollections`
  *   of `FormatsJSON.h`): the empty members of a `MultiGeometry` inside of another one are not added then.
  *
  * What differs from PostGIS, besides the above: a `MultiGeometry` with a reference (`xlink:href`) is an error,
  * while PostGIS reads it as a collection without members.
  */
void readGML(std::string_view text, GeometryOrCollection & result);

/** Reads a geometry from an element of KML: `Point`, `LineString`, `Polygon` with `outerBoundaryIs` and
  * `innerBoundaryIs` of `LinearRing`, and `MultiGeometry` of them (also nested). The positions are in `coordinates`:
  * `1,2 3,4`, or `1,2,100 3,4,200` with the altitude, which is dropped.
  *
  * A `MultiGeometry` of one geometry is that geometry, and a `MultiGeometry` of several geometries of one type is
  * a `MultiPoint`, a `MultiLineString` or a `MultiPolygon`. A ring that is not closed is closed.
  *
  * As in PostGIS: the numbers that are too large or too small for `Float64` are errors, the last position is
  * ignored if a comma is at the end of the text, and a `MultiGeometry` ends at its first member without content.
  *
  * Throws an exception with the code `CANNOT_PARSE_TEXT` if the text is not XML or not a geometry of KML, and
  * `BAD_ARGUMENTS` if it is a `MultiGeometry` without geometries or with geometries of different types, which is a
  * geometry collection.
  */
void readKML(std::string_view text, Geometry & geometry);

/** The same for a document that can be a collection of geometries of different types: a `MultiGeometry`
  * with geometries of different types, or without geometries, which is a collection without members.
  * The function above throws an exception for them.
  *
  * As in PostGIS, the geometries of a `MultiGeometry`, with the ones of the `MultiGeometry` elements inside of it,
  * are put together by their types: the result is a collection of the points, the lines and the polygons, in this
  * order whatever their order in the document is, and each of the three is a geometry if there is one of the type,
  * and a multi-geometry if there are several: `GEOMETRYCOLLECTION(MULTIPOINT((1 2),(3 4)),LINESTRING(0 0,1 1))`.
  */
void readKML(std::string_view text, GeometryOrCollection & result);


/// The same as functions of SQL, see `Formats.h`.

/// `ST_GeomFromGML(text)`, `ST_GeomFromGML(text, srid)`: the identifier is not used.
void geomFromGML(std::string_view text, GeometryOrCollection & result);
void geomFromGMLWithSRID(std::string_view text, Int64 srid, GeometryOrCollection & result);

/// `ST_GeomFromKML(text)`
void geomFromKML(std::string_view text, GeometryOrCollection & result);

}
