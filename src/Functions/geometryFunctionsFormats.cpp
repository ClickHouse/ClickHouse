#include <Functions/geometryFunctions.h>

#include <Common/Geometry/Formats.h>

/// The functions that write a geometry in a text or a binary format, and the ones that read it, with the names
/// and the behaviour of PostGIS: `ST_AsText`, `ST_AsBinary`, `ST_GeomFromText`, `ST_GeoHash` and so on.

namespace DB
{

namespace
{

/// The values of the geometry data types do not keep a spatial reference identifier: only a string with EWKT
/// or EWKB has one. The functions that write it get it with `GeometrySRID`.

void asEWKT(const Geo::CollectionView & geometry, GeometrySRID srid, String & result)
{
    Geo::asEWKT(geometry, srid.value, result);
}

void asEWKTWithDigits(const Geo::CollectionView & geometry, GeometrySRID srid, Int64 max_decimal_digits, String & result)
{
    Geo::asEWKTWithDigits(geometry, srid.value, max_decimal_digits, result);
}

void asEWKB(const Geo::CollectionView & geometry, GeometrySRID srid, String & result)
{
    Geo::asEWKB(geometry, srid.value, result);
}

void asEWKBWithByteOrder(const Geo::CollectionView & geometry, GeometrySRID srid, std::string_view byte_order, String & result)
{
    Geo::asEWKBWithByteOrder(geometry, srid.value, byte_order, result);
}

void asHexEWKB(const Geo::CollectionView & geometry, GeometrySRID srid, String & result)
{
    Geo::asHexEWKB(geometry, srid.value, result);
}

void asHexEWKBWithByteOrder(const Geo::CollectionView & geometry, GeometrySRID srid, std::string_view byte_order, String & result)
{
    Geo::asHexEWKBWithByteOrder(geometry, srid.value, byte_order, result);
}

bool asGML(const Geo::CollectionView & geometry, GeometrySRID srid, String & result)
{
    return Geo::asGML(geometry, srid.value, result);
}

bool asGMLWithDigits(const Geo::CollectionView & geometry, GeometrySRID srid, Int64 max_decimal_digits, String & result)
{
    return Geo::asGMLWithDigits(geometry, srid.value, max_decimal_digits, result);
}

bool asGMLOfVersion(Int64 version, const Geo::CollectionView & geometry, GeometrySRID srid, String & result)
{
    return Geo::asGMLOfVersion(version, geometry, srid.value, result);
}

bool asGMLOfVersionWithDigits(
    Int64 version, const Geo::CollectionView & geometry, GeometrySRID srid, Int64 max_decimal_digits, String & result)
{
    return Geo::asGMLOfVersionWithDigits(version, geometry, srid.value, max_decimal_digits, result);
}

/// `ST_AsTWKB` of PostGIS has default values for all arguments after the geometry.

void asTWKBWithPrecisionZ(const Geo::CollectionView & geometry, Int64 precision, Int64 precision_z, String & result)
{
    Geo::asTWKBWithOptions(geometry, precision, precision_z, 0, false, false, result);
}

void asTWKBWithPrecisionM(const Geo::CollectionView & geometry, Int64 precision, Int64 precision_z, Int64 precision_m, String & result)
{
    Geo::asTWKBWithOptions(geometry, precision, precision_z, precision_m, false, false, result);
}

void asTWKBWithSizes(
    const Geo::CollectionView & geometry, Int64 precision, Int64 precision_z, Int64 precision_m, bool with_sizes, String & result)
{
    Geo::asTWKBWithOptions(geometry, precision, precision_z, precision_m, with_sizes, false, result);
}

/// The result of a reader is a value of a geometry data type, which does not keep a spatial reference identifier:
/// the argument with it is taken, as PostGIS has it, and not used.

void geometryFromTextWithSRID(std::string_view text, Int64 /*srid*/, Geo::GeometryOrCollection & result)
{
    Geo::geomFromText(text, result);
}

void geometryFromWKB(std::string_view data, Geo::GeometryOrCollection & result)
{
    /// WKB starts with the byte of the byte order, 0 or 1, which no hexadecimal digit is.
    if (!data.empty() && (data[0] == '\0' || data[0] == '\1'))
        Geo::geomFromWKB(data, result);
    else
        Geo::geomFromHexWKB(data, result);
}

void geometryFromWKBWithSRID(std::string_view data, Int64 /*srid*/, Geo::GeometryOrCollection & result)
{
    geometryFromWKB(data, result);
}

}

REGISTER_FUNCTION(GeometryFunctionsFormatsWellKnown)
{
    /// The functions that write a geometry only read its coordinates: the rings are written as they are stored,
    /// and a coordinate that is not finite is written as PostGIS writes it, or refused by the format.
    GeometryFunctionOptions writer;
    writer.correction = RingCorrection::None;
    writer.check_finite = false;

    registerGeometryFunction<&Geo::asText, &Geo::asTextWithDigits>(
        factory,
        "asText",
        geometryFunctionDocumentation(
            R"(
Returns a geometry in the Well-Known Text (WKT) format, the same as `ST_AsText` of PostGIS: `POINT(1 2)`, `LINESTRING(1 2,3 4)`, `POLYGON((0 0,1 0,1 1,0 0))`, `MULTIPOINT((1 2),(3 4))`, and so on. An empty geometry is written as `POINT EMPTY`, `POLYGON EMPTY`, and so on.

A coordinate is written with the shortest digits that identify the number, rounded to at most `max_decimal_digits` digits after the decimal point (15 by default). A number whose magnitude is at least 1e15, or at most 1e-8, is written with an exponent, such as `1e+20`.

A `Ring` is written as a polygon of one ring. The rings are written as they are stored: they are neither closed nor reversed.

The spatial reference identifier (SRID) of the geometry is not written: use `asEWKT` for that.
)",
            "asText(geometry[, max_decimal_digits])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"max_decimal_digits", "The largest number of digits after the decimal point. Optional, 15 by default.", {"(U)Int*"}}},
            {"The geometry in the WKT format.", {"String"}},
            {{"A polygon", "SELECT asText('POLYGON((0 0, 10 0, 10 10, 0 10, 0 0))')", "POLYGON((0 0,10 0,10 10,0 10,0 0))"},
             {"A value of a geometry data type", "SELECT asText(CAST((1.5, 2.5) AS Point))", "POINT(1.5 2.5)"},
             {"Three digits after the decimal point", "SELECT asText('POINT(1.23456789 2.5)', 3)", "POINT(1.235 2.5)"},
             {"The SRID is not written", "SELECT asText('SRID=4326;MULTIPOINT(1 2,3 4)')", "MULTIPOINT((1 2),(3 4))"}}),
        writer);
    registerPostGISAliases(factory, "asText", {"ST_AsText"});

    registerGeometryFunction<&asEWKT, &asEWKTWithDigits>(
        factory,
        "asEWKT",
        geometryFunctionDocumentation(
            R"(
Returns a geometry in the Extended Well-Known Text (EWKT) format, the same as `ST_AsEWKT` of PostGIS: the WKT with `SRID=<srid>;` in front of it if the geometry has a spatial reference identifier (SRID).

The values of the geometry data types do not keep an SRID, so only a geometry that is given as a `String` with EWKT or EWKB, such as the result of `setSRID`, has one. For any other geometry the result is the WKT alone.

The text differs from the one of `asText` in one more detail, as it does in PostGIS: the points of a `MultiPoint` are written without parentheses, `MULTIPOINT(1 2,3 4)`.

A coordinate is written with at most `max_decimal_digits` digits after the decimal point (15 by default), as `asText` writes it. A `Ring` is written as a polygon of one ring.
)",
            "asEWKT(geometry[, max_decimal_digits])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"max_decimal_digits", "The largest number of digits after the decimal point. Optional, 15 by default.", {"(U)Int*"}}},
            {"The geometry in the EWKT format.", {"String"}},
            {{"A geometry with an SRID", "SELECT asEWKT('SRID=4326;POINT(1 2)')", "SRID=4326;POINT(1 2)"},
             {"A geometry without an SRID", "SELECT asEWKT('MULTIPOINT((1 2),(3 4))')", "MULTIPOINT(1 2,3 4)"},
             {"The SRID set by setSRID", "SELECT asEWKT(setSRID('POINT(1.23456789 2.5)', 3857), 3)", "SRID=3857;POINT(1.235 2.5)"}}),
        writer);
    registerPostGISAliases(factory, "asEWKT", {"ST_AsEWKT"});

    registerGeometryFunction<&Geo::asBinary, &Geo::asBinaryWithByteOrder>(
        factory,
        "asBinary",
        geometryFunctionDocumentation(
            R"(
Returns a geometry in the Well-Known Binary (WKB) format of the OGC standard, the same as `ST_AsBinary` of PostGIS. The result is a `String` of bytes: print it with `hex`.

The numbers are written in the little-endian byte order, unless `byte_order` is `'XDR'`, which is the big-endian one. `'NDR'`, and any other value, is the little-endian order.

An empty `Point` is written as a point with NaN coordinates, and an empty geometry of another type as a geometry of zero parts. A `Ring` is written as a polygon of one ring.

The spatial reference identifier (SRID) of the geometry is not written: use `asEWKB` for that.
)",
            "asBinary(geometry[, byte_order])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"byte_order", "`'NDR'` for the little-endian byte order (the default), `'XDR'` for the big-endian one. Optional.", {"String"}}},
            {"The geometry in the WKB format.", {"String"}},
            {{"A point", "SELECT hex(asBinary('POINT(1 2)'))", "0101000000000000000000F03F0000000000000040"},
             {"The big-endian byte order", "SELECT hex(asBinary('POINT(1 2)', 'XDR'))", "00000000013FF00000000000004000000000000000"}}),
        writer);
    registerPostGISAliases(factory, "asBinary", {"ST_AsBinary"});

    registerGeometryFunction<&asEWKB, &asEWKBWithByteOrder>(
        factory,
        "asEWKB",
        geometryFunctionDocumentation(
            R"(
Returns a geometry in the Extended Well-Known Binary (EWKB) format, the same as `ST_AsEWKB` of PostGIS: the WKB with the spatial reference identifier (SRID) of the geometry, if it has one. The result is a `String` of bytes: print it with `hex`, or use `asHEXEWKB`.

The values of the geometry data types do not keep an SRID, so only a geometry that is given as a `String` with EWKT or EWKB, such as the result of `setSRID`, has one.

The numbers are written in the little-endian byte order, unless `byte_order` is `'XDR'`, which is the big-endian one. An empty `Point` is written as a point with NaN coordinates. A `Ring` is written as a polygon of one ring.
)",
            "asEWKB(geometry[, byte_order])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"byte_order", "`'NDR'` for the little-endian byte order (the default), `'XDR'` for the big-endian one. Optional.", {"String"}}},
            {"The geometry in the EWKB format.", {"String"}},
            {{"A point with an SRID", "SELECT hex(asEWKB('SRID=4326;POINT(1 2)'))", "0101000020E6100000000000000000F03F0000000000000040"},
             {"The big-endian byte order",
              "SELECT hex(asEWKB('SRID=4326;POINT(1 2)', 'XDR'))",
              "0020000001000010E63FF00000000000004000000000000000"},
             {"A point without an SRID", "SELECT hex(asEWKB('POINT(1 2)'))", "0101000000000000000000F03F0000000000000040"}}),
        writer);
    registerPostGISAliases(factory, "asEWKB", {"ST_AsEWKB"});

    registerGeometryFunction<&asHexEWKB, &asHexEWKBWithByteOrder>(
        factory,
        "asHEXEWKB",
        geometryFunctionDocumentation(
            R"(
Returns a geometry in the Extended Well-Known Binary (EWKB) format as a text of hexadecimal digits in upper case, the same as `ST_AsHEXEWKB` of PostGIS. It is the form in which PostGIS shows a geometry, and every function that takes a geometry takes such a `String`.

The spatial reference identifier (SRID) of the geometry is written if it has one, which only a geometry that is given as a `String` with EWKT or EWKB has.

The numbers are written in the little-endian byte order, unless `byte_order` is `'XDR'`, which is the big-endian one.
)",
            "asHEXEWKB(geometry[, byte_order])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"byte_order", "`'NDR'` for the little-endian byte order (the default), `'XDR'` for the big-endian one. Optional.", {"String"}}},
            {"The hexadecimal digits of the geometry in the EWKB format.", {"String"}},
            {{"A point with an SRID", "SELECT asHEXEWKB('SRID=4326;POINT(1 2)')", "0101000020E6100000000000000000F03F0000000000000040"},
             {"The big-endian byte order",
              "SELECT asHEXEWKB('SRID=4326;POINT(1 2)', 'XDR')",
              "0020000001000010E63FF00000000000004000000000000000"},
             {"A line without an SRID",
              "SELECT asHEXEWKB('LINESTRING(1 2,3 4)')",
              "010200000002000000000000000000F03F000000000000004000000000000008400000000000001040"}}),
        writer);
    registerPostGISAliases(factory, "asHEXEWKB", {"ST_AsHEXEWKB"});

    registerGeometryFunction<
        &Geo::asTWKB, &Geo::asTWKBWithPrecision, &asTWKBWithPrecisionZ, &asTWKBWithPrecisionM, &asTWKBWithSizes, &Geo::asTWKBWithOptions>(
        factory,
        "asTWKB",
        geometryFunctionDocumentation(
            R"(
Returns a geometry in the TWKB ("Tiny Well-Known Binary") format, the same as `ST_AsTWKB` of PostGIS for one geometry. It is a compact format: the coordinates are rounded to `precision` decimal digits and written as the differences of consecutive integers in a variable number of bytes. The result is a `String` of bytes: print it with `hex`.

`precision` is from -7 to 7, and 0 by default: the coordinates are rounded to integers. With `with_sizes` the size of the geometry in bytes is written, and with `with_boxes` its bounding box. `precision_z` and `precision_m` are taken for compatibility and not used: the geometries have no Z and M coordinates.

A point of a line or of a ring that is equal to the previous one after the rounding is not written, as long as the line keeps two points and the ring four. A `Ring` is written as a polygon of one ring.

A geometry collection is written as the number of its members and the members one after another, each as a geometry of its own, with its size and its bounding box if they are asked for; the bounding box of the collection is the one of all its points. A collection whose members are all empty is written as an empty collection, without the members.

An exception is thrown if `precision` is out of range, and if a coordinate is too large to be written with the precision.
)",
            "asTWKB(geometry[, precision[, precision_z[, precision_m[, with_sizes[, with_boxes]]]]])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"precision", "The number of decimal digits of the coordinates, from -7 to 7. Optional, 0 by default.", {"(U)Int*"}},
             {"precision_z", "Not used. Optional.", {"(U)Int*"}},
             {"precision_m", "Not used. Optional.", {"(U)Int*"}},
             {"with_sizes", "Write the size of the geometry. Optional, `false` by default.", {"Bool"}},
             {"with_boxes", "Write the bounding box of the geometry. Optional, `false` by default.", {"Bool"}}},
            {"The geometry in the TWKB format.", {"String"}},
            {{"A line", "SELECT hex(asTWKB('LINESTRING(1 1,5 5)'))", "02000202020808"},
             {"Two decimal digits", "SELECT hex(asTWKB('LINESTRING(1.25 1.5,5.75 5.5)', 2))", "420002FA01AC028407A006"},
             {"With the size and the bounding box",
              "SELECT hex(asTWKB('LINESTRING(1 1,5 5)', 0, 0, 0, true, true))",
              "020309020802080202020808"},
             {"A geometry collection",
              "SELECT hex(asTWKB('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(5 5,7 8))'))",
              "070002010002040200020A0A0406"}}),
        writer);
    registerPostGISAliases(factory, "asTWKB", {"ST_AsTWKB"});

    registerGeometryFunction<&Geo::geomFromText, &geometryFromTextWithSRID>(
        factory,
        "geometryFromText",
        geometryFunctionDocumentation(
            R"(
Reads a geometry from the Well-Known Text (WKT) or the Extended Well-Known Text (EWKT) format, the same as `ST_GeomFromText` and `ST_GeomFromEWKT` of PostGIS: `POINT(1 2)`, `SRID=4326;LINESTRING(1 2, 3 4)`, `MULTIPOINT((1 2), (3 4))`, `POLYGON EMPTY`.

The result is a value of the `Geometry` data type. Such a value does not keep a spatial reference identifier (SRID), so the SRID of the text and the argument `srid` are not used: use `setSRID` for a geometry with an SRID. The Z and M coordinates of the text are skipped.

Every function that takes a geometry also takes a `String` with WKT, so this function is only needed to get a value of the `Geometry` data type, for example to store it in a table.

A geometry collection (`GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))`) is read as the `GeometryCollection` alternative of `Geometry`; the members of a collection inside a collection are added in its place, in their order.

An exception is thrown if the text is not a geometry, and if it is a curve, which the geometry data types cannot hold. Unlike PostGIS, a line of one point and a ring that is not closed or has fewer than four points are read as they are written.
)",
            "geometryFromText(text[, srid])",
            {{"text", "A geometry in the WKT or the EWKT format.", {"String"}},
             {"srid", "Not used: a spatial reference identifier. Optional.", {"(U)Int*"}}},
            {"The geometry.", {"Geometry"}},
            {{"A line", "SELECT asText(geometryFromText('SRID=4326;LINESTRING(1 2, 3 4)'))", "LINESTRING(1 2,3 4)"},
             {"With an SRID", "SELECT asText(geometryFromText('POLYGON((0 0, 1 0, 1 1, 0 0))', 4326))", "POLYGON((0 0,1 0,1 1,0 0))"}}));
    registerPostGISAliases(factory, "geometryFromText", {"ST_GeomFromText", "ST_GeometryFromText", "ST_GeomFromEWKT", "ST_WKTToSQL"});

    registerGeometryFunction<&geometryFromWKB, &geometryFromWKBWithSRID>(
        factory,
        "geometryFromWKB",
        geometryFunctionDocumentation(
            R"(
Reads a geometry from the Well-Known Binary (WKB) or the Extended Well-Known Binary (EWKB) format of either byte order, the same as `ST_GeomFromWKB` and `ST_GeomFromEWKB` of PostGIS. The argument is a `String` with the bytes, or with their hexadecimal digits, which is the form in which PostGIS shows a geometry.

The result is a value of the `Geometry` data type. Such a value does not keep a spatial reference identifier (SRID), so the SRID of the data and the argument `srid` are not used: use `setSRID` for a geometry with an SRID. The Z and M coordinates of the data are skipped, and the bytes after the geometry are ignored.

A geometry collection is read as the `GeometryCollection` alternative of `Geometry`; the members of a collection inside a collection are added in its place, in their order.

An exception is thrown if the data is not a geometry, and if it is a curve, which the geometry data types cannot hold.
)",
            "geometryFromWKB(data[, srid])",
            {{"data", "A geometry in the WKB or the EWKB format: the bytes or their hexadecimal digits.", {"String"}},
             {"srid", "Not used: a spatial reference identifier. Optional.", {"(U)Int*"}}},
            {"The geometry.", {"Geometry"}},
            {{"The bytes of WKB",
              "SELECT asText(geometryFromWKB(unhex('0101000000000000000000F03F0000000000000040')))",
              "POINT(1 2)"},
             {"The hexadecimal digits of EWKB",
              "SELECT asText(geometryFromWKB('0101000020E6100000000000000000F03F0000000000000040'))",
              "POINT(1 2)"}}));
    registerPostGISAliases(factory, "geometryFromWKB", {"ST_GeomFromWKB", "ST_GeomFromEWKB", "ST_WKBToSQL"});

    registerGeometryFunction<&Geo::geomFromTWKB>(
        factory,
        "geometryFromTWKB",
        geometryFunctionDocumentation(
            R"(
Reads a geometry from the TWKB ("Tiny Well-Known Binary") format, the same as `ST_GeomFromTWKB` of PostGIS. It reads what `asTWKB` writes.

The result is a value of the `Geometry` data type. The size, the bounding box and the identifiers of the data are skipped, as well as the Z and M coordinates, and the bytes after the geometry are ignored. A ring that is not closed is closed.

A geometry collection is read as the `GeometryCollection` alternative of `Geometry`; the members of a collection inside a collection are added in its place, in their order. As in PostGIS, every member has its own precision, and it must have the same coordinates (Z, M) as the collection.

An exception is thrown if the data is not a geometry.
)",
            "geometryFromTWKB(data)",
            {{"data", "The bytes of a geometry in the TWKB format.", {"String"}}},
            {"The geometry.", {"Geometry"}},
            {{"A line", "SELECT asText(geometryFromTWKB(unhex('02000202020808')))", "LINESTRING(1 1,5 5)"},
             {"What asTWKB writes",
              "SELECT asText(geometryFromTWKB(asTWKB('LINESTRING(1.25 1.5,5.75 5.5)', 2)))",
              "LINESTRING(1.25 1.5,5.75 5.5)"},
             {"A geometry collection",
              "SELECT asText(geometryFromTWKB(unhex('070002010002040200020A0A0406')))",
              "GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(5 5,7 8))"}}));
    registerPostGISAliases(factory, "geometryFromTWKB", {"ST_GeomFromTWKB"});
}

REGISTER_FUNCTION(GeometryFunctionsFormatsGeoHash)
{
    GeometryFunctionOptions writer;
    writer.correction = RingCorrection::None;
    writer.check_finite = false;

    registerGeometryFunction<&Geo::geoHashFull, &Geo::geoHashWithLength>(
        factory,
        "geoHash",
        geometryFunctionDocumentation(
            R"(
Returns the GeoHash of a geometry, the same as `ST_GeoHash` of PostGIS: of a point, or of the centre of the bounding box of a geometry of another type, which for a geometry collection is the bounding box of all its members. `x` is the longitude, from -180 to 180, and `y` is the latitude, from -90 to 90: an exception is thrown for a geometry outside of this range.

With `max_chars` the hash has that many characters (at most 1000: an exception is thrown for more). Without it, or if it is zero or negative, the hash of a point has 20 characters, and the hash of another geometry has as many characters as the cell that contains the whole bounding box: the larger the geometry, the shorter the hash, down to an empty string, and at most 20 characters.

Returns NULL for an empty geometry (an empty string if the argument has a geometry data type, such as `LineString`, whose result is not `Nullable`).

Unlike `geohashEncode`, which takes a longitude and a latitude, this function takes a geometry of any type.
)",
            "geoHash(geometry[, max_chars])",
            {{"geometry", "A geometry with the coordinates in degrees: the longitude and the latitude.", {"Geometry", "String"}},
             {"max_chars", "The number of characters of the hash. Optional.", {"(U)Int*"}}},
            {"The GeoHash.", {"String"}},
            {{"A point", "SELECT geoHash('POINT(-126 48)')", "c0w3hf1s70w3hf1s70w3"},
             {"Five characters", "SELECT geoHash('POINT(-126 48)', 5)", "c0w3h"},
             {"The cell that contains a line", "SELECT geoHash('LINESTRING(-126 48,-125.9 48.1)')", "c0w3"},
             {"A geometry collection", "SELECT geoHash('GEOMETRYCOLLECTION(POINT(-126 48),POINT(-125.9 48.1))', 10)", "c0w3mgnp83"}}),
        withCollections(writer, GeometryCollectionPolicy::Points));
    registerPostGISAliases(factory, "geoHash", {"ST_GeoHash"});

    registerGeometryFunction<&Geo::geomFromGeoHashFull, &Geo::geomFromGeoHashWithPrecision>(
        factory,
        "geometryFromGeoHash",
        geometryFunctionDocumentation(
            R"(
Returns the cell of a GeoHash as a polygon, the same as `ST_GeomFromGeoHash` of PostGIS: the rectangle `POLYGON((xmin ymin,xmin ymax,xmax ymax,xmax ymin,xmin ymin))`, where `x` is the longitude and `y` is the latitude.

With `precision` only that many first characters of the hash are used; all of them are used if it is omitted, negative, or larger than the length of the hash. The cell of an empty hash, or with the precision 0, is the whole range of the coordinates. The letters of the hash can be in any case.

The cell of a hash that is so long that the cell has no width or no height is returned as a `LineString` of two points or as a `Point`, as PostGIS does, so the data type of the result is `Geometry`.

An exception is thrown if the hash has a character that is not of the alphabet of GeoHash.
)",
            "geometryFromGeoHash(geohash[, precision])",
            {{"geohash", "A GeoHash.", {"String"}},
             {"precision", "The number of the first characters of the hash to use. Optional.", {"(U)Int*"}}},
            {"The cell of the hash.", {"Geometry"}},
            {{"A cell",
              "SELECT asText(geometryFromGeoHash('c0w3h'))",
              "POLYGON((-126.03515625 47.98828125,-126.03515625 48.0322265625,-125.9912109375 48.0322265625,"
              "-125.9912109375 47.98828125,-126.03515625 47.98828125))"},
             {"The first two characters",
              "SELECT asText(geometryFromGeoHash('c0w3h', 2))",
              "POLYGON((-135 45,-135 50.625,-123.75 50.625,-123.75 45,-135 45))"}}));
    registerPostGISAliases(factory, "geometryFromGeoHash", {"ST_GeomFromGeoHash"});

    registerGeometryFunction<&Geo::pointFromGeoHashFull, &Geo::pointFromGeoHashWithPrecision>(
        factory,
        "pointFromGeoHash",
        geometryFunctionDocumentation(
            R"(
Returns the centre of the cell of a GeoHash, the same as `ST_PointFromGeoHash` of PostGIS: `x` is the longitude and `y` is the latitude.

With `precision` only that many first characters of the hash are used; all of them are used if it is omitted, negative, or larger than the length of the hash. The centre of an empty hash, or with the precision 0, is the point `(0, 0)`. The letters of the hash can be in any case.

An exception is thrown if the hash has a character that is not of the alphabet of GeoHash.
)",
            "pointFromGeoHash(geohash[, precision])",
            {{"geohash", "A GeoHash.", {"String"}},
             {"precision", "The number of the first characters of the hash to use. Optional.", {"(U)Int*"}}},
            {"The centre of the cell of the hash.", {"Point"}},
            {{"The centre of a cell", "SELECT asText(pointFromGeoHash('c0w3h'))", "POINT(-126.01318359375 48.01025390625)"},
             {"The first two characters", "SELECT asText(pointFromGeoHash('c0w3h', 2))", "POINT(-129.375 47.8125)"}}));
    registerPostGISAliases(factory, "pointFromGeoHash", {"ST_PointFromGeoHash"});

    GeometryFunctionOptions returns_polygon;
    returns_polygon.result_kind = GeometryKind::Polygon;

    registerGeometryFunction<&Geo::box2dFromGeoHashFull, &Geo::box2dFromGeoHashWithPrecision>(
        factory,
        "box2dFromGeoHash",
        geometryFunctionDocumentation(
            R"(
Returns the cell of a GeoHash as its bounding box, as `ST_Box2dFromGeoHash` of PostGIS does. There is no data type of a box, so the box is returned as a `Polygon` with the ring `(xmin ymin,xmin ymax,xmax ymax,xmax ymin,xmin ymin)`, where `x` is the longitude and `y` is the latitude.

With `precision` only that many first characters of the hash are used; all of them are used if it is omitted, negative, or larger than the length of the hash. The box of an empty hash, or with the precision 0, is the whole range of the coordinates. The letters of the hash can be in any case.

Unlike `geometryFromGeoHash`, the result is always a `Polygon`: also for a hash that is so long that its cell has no width or no height.

An exception is thrown if the hash has a character that is not of the alphabet of GeoHash.
)",
            "box2dFromGeoHash(geohash[, precision])",
            {{"geohash", "A GeoHash.", {"String"}},
             {"precision", "The number of the first characters of the hash to use. Optional.", {"(U)Int*"}}},
            {"The cell of the hash.", {"Polygon"}},
            {{"A cell",
              "SELECT asText(box2dFromGeoHash('c0w3h'))",
              "POLYGON((-126.03515625 47.98828125,-126.03515625 48.0322265625,-125.9912109375 48.0322265625,"
              "-125.9912109375 47.98828125,-126.03515625 47.98828125))"},
             {"The first two characters",
              "SELECT asText(box2dFromGeoHash('c0w3h', 2))",
              "POLYGON((-135 45,-135 50.625,-123.75 50.625,-123.75 45,-135 45))"}}),
        returns_polygon);
    registerPostGISAliases(factory, "box2dFromGeoHash", {"ST_Box2dFromGeoHash"});

    registerGeometryFunction<&Geo::asEncodedPolyline, &Geo::asEncodedPolylineWithPrecision>(
        factory,
        "asEncodedPolyline",
        geometryFunctionDocumentation(
            R"(
Returns a `LineString` or a `MultiPoint` in the Encoded Polyline Algorithm Format, the text format of lines of Google Maps and of many routing services, the same as `ST_AsEncodedPolyline` of PostGIS. `x` is the longitude and `y` is the latitude.

`precision` is the number of decimal digits of the coordinates that are kept: 5 by default, and also if it is negative. Some services use 6.

The result for an empty geometry is an empty string. An exception is thrown for a geometry of another type, also for a geometry collection, as in PostGIS, if a coordinate is too large to be written with the precision, and if the precision is greater than 308 (ten to that power is not a number of `Float64`).

Unlike PostGIS, which only takes a geometry with the SRID 4326, this function does not check the spatial reference identifier.
)",
            "asEncodedPolyline(geometry[, precision])",
            {{"geometry", "A line or a multi-point.", {"Geometry", "String", "LineString", "MultiPoint"}},
             {"precision", "The number of decimal digits of the coordinates. Optional, 5 by default.", {"(U)Int*"}}},
            {"The encoded polyline.", {"String"}},
            {{"A line",
              "SELECT asEncodedPolyline('LINESTRING(-120.2 38.5,-120.95 40.7,-126.453 43.252)')",
              "_p~iF~ps|U_ulLnnqC_mqNvxq`@"},
             {"Six decimal digits",
              "SELECT asEncodedPolyline('LINESTRING(-120.2 38.5,-120.95 40.7,-126.453 43.252)', 6)",
              "_izlhA~rlgdF_{geC~ywl@_kwzCn`{nI"}}),
        writer);
    registerPostGISAliases(factory, "asEncodedPolyline", {"ST_AsEncodedPolyline"});

    GeometryFunctionOptions returns_line;
    returns_line.result_kind = GeometryKind::LineString;

    registerGeometryFunction<&Geo::lineFromEncodedPolyline, &Geo::lineFromEncodedPolylineWithPrecision>(
        factory,
        "lineFromEncodedPolyline",
        geometryFunctionDocumentation(
            R"(
Reads a line from the Encoded Polyline Algorithm Format, the text format of lines of Google Maps and of many routing services, the same as `ST_LineFromEncodedPolyline` of PostGIS. It reads what `asEncodedPolyline` writes: `x` of the result is the longitude and `y` is the latitude.

`precision` is the number of decimal digits of the coordinates in the text: 5 by default, and also if it is negative. It must be the precision the text was written with.

The result for an empty string is an empty line. A point that is equal to the previous one is skipped. An exception is thrown if the text is not an encoded polyline, and if the precision is greater than 308.
)",
            "lineFromEncodedPolyline(polyline[, precision])",
            {{"polyline", "An encoded polyline.", {"String"}},
             {"precision", "The number of decimal digits of the coordinates. Optional, 5 by default.", {"(U)Int*"}}},
            {"The line.", {"LineString"}},
            {{"A line",
              "SELECT asText(lineFromEncodedPolyline('_p~iF~ps|U_ulLnnqC_mqNvxq`@'))",
              "LINESTRING(-120.2 38.5,-120.95 40.7,-126.453 43.252)"},
             {"Six decimal digits",
              "SELECT asText(lineFromEncodedPolyline('_izlhA~rlgdF_{geC~ywl@_kwzCn`{nI', 6))",
              "LINESTRING(-120.2 38.5,-120.95 40.7,-126.453 43.252)"}}),
        returns_line);
    registerPostGISAliases(factory, "lineFromEncodedPolyline", {"ST_LineFromEncodedPolyline"});
}

REGISTER_FUNCTION(GeometryFunctionsFormatsMarkup)
{
    GeometryFunctionOptions writer;
    writer.correction = RingCorrection::None;
    writer.check_finite = false;

    registerGeometryFunction<&Geo::asKML, &Geo::asKMLWithDigits>(
        factory,
        "asKML",
        geometryFunctionDocumentation(
            R"(
Returns a geometry as an element of KML (Keyhole Markup Language), the same as `ST_AsKML` of PostGIS: `<Point>`, `<LineString>` or `<Polygon>`, and `<MultiGeometry>` of them for a multi-geometry. The points are written as `x,y`, which KML takes for the longitude and the latitude, with at most `max_decimal_digits` digits after the decimal point (15 by default).

Unlike PostGIS, which only takes a geometry with a spatial reference identifier and converts its coordinates to WGS 84, this function writes the coordinates as they are: convert them with `geometryTransform` first if they are not longitudes and latitudes.

Returns NULL for an empty geometry (an empty string if the argument has a geometry data type, such as `Polygon`, whose result is not `Nullable`).

KML has no element for a collection of geometries of different types: an exception is thrown for a geometry collection, as `ST_AsKML` of PostGIS raises an error for it, unless the collection is empty, for which the result is NULL.
)",
            "asKML(geometry[, max_decimal_digits])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"max_decimal_digits", "The largest number of digits after the decimal point. Optional, 15 by default.", {"(U)Int*"}}},
            {"The geometry as an element of KML.", {"String"}},
            {{"A polygon",
              "SELECT asKML('POLYGON((0 0,0 1,1 1,1 0,0 0))')",
              "<Polygon><outerBoundaryIs><LinearRing><coordinates>0,0 0,1 1,1 1,0 0,0</coordinates></LinearRing></outerBoundaryIs>"
              "</Polygon>"},
             {"Three digits after the decimal point",
              "SELECT asKML('POINT(1.23456789 2.5)', 3)",
              "<Point><coordinates>1.235,2.5</coordinates></Point>"}}),
        writer);
    registerPostGISAliases(factory, "asKML", {"ST_AsKML"});

    registerGeometryFunction<&asGML, &asGMLWithDigits, &asGMLOfVersion, &asGMLOfVersionWithDigits>(
        factory,
        "asGML",
        geometryFunctionDocumentation(
            R"(
Returns a geometry as an element of GML (Geography Markup Language), the same as `ST_AsGML` of PostGIS with its default options. `version` is 2 for GML 2.1.2, which is the default, or 3 for GML 3.1.1; it is the first argument, as in PostGIS. An exception is thrown for another version.

The coordinates are written with at most `max_decimal_digits` digits after the decimal point (15 by default).

If the geometry has a spatial reference identifier (SRID), which only a geometry that is given as a `String` with EWKT or EWKB has, the outermost element gets the attribute `srsName="EPSG:<srid>"`. PostGIS writes the authority of the SRID from its table of spatial reference systems there; it is EPSG for most of them, and this function always writes EPSG.

A geometry collection is written as `<gml:MultiGeometry>` with every member in a `<gml:geometryMember>`, in both versions; a member that is empty is an element without content, such as `<gml:Point/>`.

Returns NULL for an empty geometry (an empty string if the argument has a geometry data type, such as `Polygon`, whose result is not `Nullable`), and for a geometry collection whose members are all empty.
)",
            "asGML([version, ]geometry[, max_decimal_digits])",
            {{"version", "The version of GML: 2 or 3. Optional, 2 by default.", {"(U)Int*"}},
             {"geometry", "A geometry.", {"Geometry", "String"}},
             {"max_decimal_digits", "The largest number of digits after the decimal point. Optional, 15 by default.", {"(U)Int*"}}},
            {"The geometry as an element of GML.", {"String"}},
            {{"A polygon in GML 2",
              "SELECT asGML('POLYGON((0 0,0 1,1 1,1 0,0 0))')",
              "<gml:Polygon><gml:outerBoundaryIs><gml:LinearRing><gml:coordinates>0,0 0,1 1,1 1,0 0,0</gml:coordinates>"
              "</gml:LinearRing></gml:outerBoundaryIs></gml:Polygon>"},
             {"A line in GML 3",
              "SELECT asGML(3, 'LINESTRING(1 2,3 4)')",
              R"(<gml:Curve><gml:segments><gml:LineStringSegment><gml:posList srsDimension="2">1 2 3 4</gml:posList>)"
              "</gml:LineStringSegment></gml:segments></gml:Curve>"},
             {"A point with an SRID, three digits after the decimal point",
              "SELECT asGML(3, 'SRID=4326;POINT(1.23456789 2.5)', 3)",
              R"(<gml:Point srsName="EPSG:4326"><gml:pos srsDimension="2">1.235 2.5</gml:pos></gml:Point>)"},
             {"A geometry collection",
              "SELECT asGML('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))')",
              "<gml:MultiGeometry><gml:geometryMember><gml:Point><gml:coordinates>1,2</gml:coordinates></gml:Point>"
              "</gml:geometryMember><gml:geometryMember><gml:LineString><gml:coordinates>0,0 1,1</gml:coordinates>"
              "</gml:LineString></gml:geometryMember></gml:MultiGeometry>"}}),
        writer);
    registerPostGISAliases(factory, "asGML", {"ST_AsGML"});

    registerGeometryFunction<&Geo::asSVG, &Geo::asSVGRelative, &Geo::asSVGWithDigits>(
        factory,
        "asSVG",
        geometryFunctionDocumentation(
            R"(
Returns a geometry as the path data of SVG (Scalable Vector Graphics), the same as `ST_AsSVG` of PostGIS. `y` is negated, because the vertical axis of SVG points down.

A line or a polygon is the value of the attribute `d` of the element `<path>`: `M 0 0 L 0 -1 1 -1 1 0 Z` with absolute coordinates, or, if `relative` is not zero, `M 0 0 l 0 -1 1 0 0 1 z` with relative ones. The lines of a multi-line and the rings of polygons are separated by spaces.

A point is `cx="1" cy="-2"`, the attributes of the element `<circle>`, or `x="1" y="-2"` if `relative` is not zero. The points of a multi-point are separated by commas.

The members of a geometry collection are written one after another and separated by semicolons; a member that is empty is not written.

The coordinates are written with at most `max_decimal_digits` digits after the decimal point (15 by default). The result for an empty geometry is an empty string.

A path of a geometry with finite coordinates has only numbers: a relative move that is larger than the largest number of `Float64` (between points at the two ends of its range) is written as two moves, a half of it each, which draw the same line.
)",
            "asSVG(geometry[, relative[, max_decimal_digits]])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"relative", "Write the path with relative moves if it is not zero. Optional, 0 by default.", {"(U)Int*"}},
             {"max_decimal_digits", "The largest number of digits after the decimal point. Optional, 15 by default.", {"(U)Int*"}}},
            {"The path data of SVG.", {"String"}},
            {{"A polygon", "SELECT asSVG('POLYGON((0 0,0 1,1 1,1 0,0 0))')", "M 0 0 L 0 -1 1 -1 1 0 Z"},
             {"Relative moves", "SELECT asSVG('POLYGON((0 0,0 1,1 1,1 0,0 0))', 1)", "M 0 0 l 0 -1 1 0 0 1 z"},
             {"A point, three digits after the decimal point",
              "SELECT asSVG('POINT(1.23456789 2.5)', 0, 3)",
              R"(cx="1.235" cy="-2.5")"},
             {"A geometry collection",
              "SELECT asSVG('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))')",
              R"(cx="1" cy="-2";M 0 0 L 1 -1)"}}),
        writer);
    registerPostGISAliases(factory, "asSVG", {"ST_AsSVG"});

    registerGeometryFunction<&Geo::asLatLonText, &Geo::asLatLonTextWithFormat>(
        factory,
        "asLatLonText",
        geometryFunctionDocumentation(
            R"(
Returns the degrees, minutes and seconds of a point, the same as `ST_AsLatLonText` of PostGIS: the latitude, which is `y`, a space, and the longitude, which is `x`, such as `40°44'54.240"N 73°59'8.520"W`.

`format` says how each of the two is written. In it, `D`, `M` and `S` are the degrees, the minutes and the seconds, and `C` is the letter of the direction: `N`, `S`, `E` or `W`. The other characters are written as they are. The number of the letters is the least width of the number, and the letters after a decimal point are its decimal digits: `DDD.DDDD`. A format must have `D`. With `M` the degrees are whole numbers, and with `S` the minutes are whole numbers too. Without `C` a southern latitude and a western longitude are negative. The default format, which an empty string also means, is `D°M'S.SSS"C`.

A latitude outside of the range from -90 to 90 and a longitude outside of the range from -180 to 180 are brought into the range.

An exception is thrown if the geometry is not a point, if the point is empty or has a coordinate that is not finite, and if the format is wrong or is longer than 1024 bytes, which is the limit of PostGIS too.
)",
            "asLatLonText(point[, format])",
            {{"point", "A point with the coordinates in degrees: the longitude and the latitude.", {"Geometry", "String", "Point"}},
             {"format", "The format of the latitude and of the longitude. Optional.", {"String"}}},
            {"The latitude and the longitude as a text.", {"String"}},
            {{"The default format",
              "SELECT asLatLonText('POINT(-73.9857 40.7484)') AS text",
              "┌─text─────────────────────────┐\n"
              "│ 40°44'54.240\"N 73°59'8.520\"W │\n"
              "└──────────────────────────────┘"},
             {"Decimal degrees",
              "SELECT asLatLonText('POINT(-73.9857 40.7484)', 'D.DDDD degrees C')",
              "40.7484 degrees N 73.9857 degrees W"}}),
        writer);
    registerPostGISAliases(factory, "asLatLonText", {"ST_AsLatLonText"});
}

}
