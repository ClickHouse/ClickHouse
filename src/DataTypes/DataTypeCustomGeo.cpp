#include <DataTypes/DataTypeCustomGeo.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustom.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeVariant.h>
#include <Common/typeid_cast.h>

#include <array>
#include <string_view>

namespace DB
{

bool isGeometryCollectionType(const IDataType & type)
{
    return typeid_cast<const DataTypeGeometryCollectionName *>(type.getCustomName()) != nullptr;
}

bool hasStructureOfGeometryCollectionMember(const IDataType & type)
{
    /// The deepest member is `MultiPolygon`: three levels of arrays of points.
    static constexpr size_t max_array_levels = 3;

    const IDataType * nested = &type;
    for (size_t level = 0; level < max_array_levels; ++level)
    {
        const auto * array_type = typeid_cast<const DataTypeArray *>(nested);
        if (!array_type)
            break;
        nested = array_type->getNestedType().get();
    }

    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(nested);
    if (!tuple_type)
        return false;

    const auto & elements = tuple_type->getElements();
    return elements.size() == 2 && WhichDataType(elements[0]).isFloat64() && WhichDataType(elements[1]).isFloat64();
}

bool isGeometryCollectionMemberType(const IDataType & type)
{
    const auto * variant_type = typeid_cast<const DataTypeVariant *>(&type);
    if (!variant_type)
        return false;

    /// In the order of `GeometryCollectionMemberDiscriminator`.
    static constexpr std::array<std::string_view, GEOMETRY_COLLECTION_NUM_MEMBER_TYPES> member_names
        = {"LineString", "MultiLineString", "MultiPoint", "MultiPolygon", "Point", "Polygon"};

    const auto & variants = variant_type->getVariants();
    if (variants.size() != member_names.size())
        return false;

    for (size_t i = 0; i < variants.size(); ++i)
    {
        const auto * custom_name = variants[i]->getCustomName();
        if (!custom_name || custom_name->getName() != member_names[i])
            return false;
    }

    return true;
}

void registerDataTypeDomainGeo(DataTypeFactory & factory)
{
    // Custom type for point represented as its coordinates stored as Tuple(Float64, Float64)
    factory.registerSimpleDataTypeCustom("Point", []
    {
        return std::make_pair(DataTypeFactory::instance().get("Tuple(Float64, Float64)"),
            std::make_unique<DataTypeCustomDesc>(std::make_unique<DataTypePointName>()));
    }, DataTypeFactory::Case::Sensitive, Documentation{
        .description = R"DOCS_MD(
ClickHouse supports data types for representing geographical objects — locations, lands, etc.

**See Also**
- [Representing simple geographical features](https://en.wikipedia.org/wiki/GeoJSON).

## Point {#point}

`Point` is represented by its X and Y coordinates, stored as a [Tuple](/reference/data-types/tuple)([Float64](/reference/data-types/float), [Float64](/reference/data-types/float)).

**Example**

```sql title="Query"
CREATE TABLE geo_point (p Point) ENGINE = Memory();
INSERT INTO geo_point VALUES((10, 10));
SELECT p, toTypeName(p) FROM geo_point;
```

```text title="Response"
┌─p───────┬─toTypeName(p)─┐
│ (10,10) │ Point         │
└─────────┴───────────────┘
```

## MultiPoint {#multipoint}

`MultiPoint` is a set of points stored as an array of points: [Array](/reference/data-types/array)([Point](#point)).
A `Point` can be cast to `MultiPoint`; the result contains that point as its only element.

**Example**

```sql title="Query"
CREATE TABLE geo_multipoint (mp MultiPoint) ENGINE = Memory();
INSERT INTO geo_multipoint VALUES([(0, 0), (10, 0), (10, 10), (0, 10)]);
SELECT mp, toTypeName(mp) FROM geo_multipoint;
```

```text title="Response"
┌─mp────────────────────────────┬─toTypeName(mp)─┐
│ [(0,0),(10,0),(10,10),(0,10)] │ MultiPoint     │
└───────────────────────────────┴────────────────┘
```

## Ring {#ring}

`Ring` is a simple polygon without holes stored as an array of points: [Array](/reference/data-types/array)([Point](#point)).

**Example**

```sql title="Query"
CREATE TABLE geo_ring (r Ring) ENGINE = Memory();
INSERT INTO geo_ring VALUES([(0, 0), (10, 0), (10, 10), (0, 10)]);
SELECT r, toTypeName(r) FROM geo_ring;
```

```text title="Response"
┌─r─────────────────────────────┬─toTypeName(r)─┐
│ [(0,0),(10,0),(10,10),(0,10)] │ Ring          │
└───────────────────────────────┴───────────────┘
```

## LineString {#linestring}

`LineString` is a line stored as an array of points: [Array](/reference/data-types/array)([Point](#point)).

**Example**

```sql title="Query"
CREATE TABLE geo_linestring (l LineString) ENGINE = Memory();
INSERT INTO geo_linestring VALUES([(0, 0), (10, 0), (10, 10), (0, 10)]);
SELECT l, toTypeName(l) FROM geo_linestring;
```

```text title="Response"
┌─l─────────────────────────────┬─toTypeName(l)─┐
│ [(0,0),(10,0),(10,10),(0,10)] │ LineString    │
└───────────────────────────────┴───────────────┘
```

## MultiLineString {#multilinestring}

`MultiLineString` is multiple lines stored as an array of `LineString`: [Array](/reference/data-types/array)([LineString](#linestring)).
A `LineString` can be cast to `MultiLineString`; the result contains that line as its only element.

**Example**

```sql title="Query"
CREATE TABLE geo_multilinestring (l MultiLineString) ENGINE = Memory();
INSERT INTO geo_multilinestring VALUES([[(0, 0), (10, 0), (10, 10), (0, 10)], [(1, 1), (2, 2), (3, 3)]]);
SELECT l, toTypeName(l) FROM geo_multilinestring;
```

```text title="Response"
┌─l───────────────────────────────────────────────────┬─toTypeName(l)───┐
│ [[(0,0),(10,0),(10,10),(0,10)],[(1,1),(2,2),(3,3)]] │ MultiLineString │
└─────────────────────────────────────────────────────┴─────────────────┘
```

## Polygon {#polygon}

`Polygon` is a polygon with holes stored as an array of rings: [Array](/reference/data-types/array)([Ring](#ring)). First element of outer array is the outer shape of polygon and all the following elements are holes.

**Example**

This is a polygon with one hole:

```sql title="Query"
CREATE TABLE geo_polygon (pg Polygon) ENGINE = Memory();
INSERT INTO geo_polygon VALUES([[(20, 20), (50, 20), (50, 50), (20, 50)], [(30, 30), (50, 50), (50, 30)]]);
SELECT pg, toTypeName(pg) FROM geo_polygon;
```

```text title="Response"
┌─pg────────────────────────────────────────────────────────────┬─toTypeName(pg)─┐
│ [[(20,20),(50,20),(50,50),(20,50)],[(30,30),(50,50),(50,30)]] │ Polygon        │
└───────────────────────────────────────────────────────────────┴────────────────┘
```

## MultiPolygon {#multipolygon}

`MultiPolygon` consists of multiple polygons and is stored as an array of polygons: [Array](/reference/data-types/array)([Polygon](#polygon)).
A `Polygon` can be cast to `MultiPolygon`; the result contains that polygon as its only element.

**Example**

This multipolygon consists of two separate polygons — the first one without holes, and the second with one hole:

```sql title="Query"
CREATE TABLE geo_multipolygon (mpg MultiPolygon) ENGINE = Memory();
INSERT INTO geo_multipolygon VALUES([[[(0, 0), (10, 0), (10, 10), (0, 10)]], [[(20, 20), (50, 20), (50, 50), (20, 50)],[(30, 30), (50, 50), (50, 30)]]]);
SELECT mpg, toTypeName(mpg) FROM geo_multipolygon;
```

```text title="Response"
┌─mpg─────────────────────────────────────────────────────────────────────────────────────────────┬─toTypeName(mpg)─┐
│ [[[(0,0),(10,0),(10,10),(0,10)]],[[(20,20),(50,20),(50,50),(20,50)],[(30,30),(50,50),(50,30)]]] │ MultiPolygon    │
└─────────────────────────────────────────────────────────────────────────────────────────────────┴─────────────────┘
```

## GeometryCollection {#geometrycollection}

`GeometryCollection` is a collection of geometries of different types. It is stored as an array of the geometries: [Array](/reference/data-types/array)([Variant](/reference/data-types/variant)(`LineString`, `MultiLineString`, `MultiPoint`, `MultiPolygon`, `Point`, `Polygon`)).

- The members keep the order of the input.
- A collection can be empty.
- A collection does not contain other collections. When a nested collection is read from WKB, WKT or GeoJSON, its members are put in its place.
- A `Ring` cannot be a member of a collection.

The functions that read and write geometries (`readWKT`, `readWKB`, `wkt`, `wkb`) support `GeometryCollection`.
So do the formats that carry the types of geometries: `GeoJSON` and `Parquet` read and write it, and `Arrow` reads it.
Most of the other functions for geometries do not accept it.

The text of a value, as written by the text formats such as `JSONEachRow`, `TabSeparated` or `Values`, does not carry the types of the members.
When such a text is read, a member is read as the first type that fits: an array of points becomes a `LineString` rather than a `MultiPoint`, and an array of arrays of points becomes a `MultiLineString` rather than a `Polygon`.

The text does not tell a collection from the other types either. When it is read into a `Geometry` column, `GeometryCollection` is the last type that is tried, so that a text is read as a collection only if no other type accepts it: `[(1,2),[(0,0),(1,1)]]` is a collection of a point and a line string, while `[(1,2),(3,4)]` is a `LineString`, as it was before `GeometryCollection` was added.
So a collection that was written as such a text is read back as a collection if no other type has the same text: if its members differ in the depth of nesting, like a point and a line string, or if they are multipolygons.
Otherwise it is read back as another type: a collection of points as a `LineString`, a collection of arrays of points (`LineString`, `MultiPoint`) as a `MultiLineString`, a collection of arrays of arrays of points (`Polygon`, `MultiLineString`) as a `MultiPolygon`, and an empty collection as an empty `MultiPolygon`.
Use WKT, WKB or `GeoJSON` to transfer collections without loss.

**Example**

```sql title="Query"
CREATE TABLE geo_collection (gc GeometryCollection) ENGINE = Memory();
INSERT INTO geo_collection VALUES (readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))'));
SELECT gc, toTypeName(gc), wkt(gc) FROM geo_collection;
```

```text title="Response"
┌─gc────────────────────┬─toTypeName(gc)─────┬─wkt(gc)────────────────────────────────────────────┐
│ [(1,2),[(0,0),(1,1)]] │ GeometryCollection │ GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1)) │
└───────────────────────┴────────────────────┴────────────────────────────────────────────────────┘
```

## Geometry {#geometry}

`Geometry` is a common type for all the types above. It is equivalent to a Variant of those types.

<Note>
`GeometryCollection` became a member of `Geometry` in version 27.1. It changed the representation of every `Geometry` column in the `Native` format, which is also the format of the native protocol (see the [format specification](/resources/develop-contribute/native-protocol/format#type-aliases)), whether the column contains collections or not.

- Tables of the `MergeTree` family written by the versions before 27.1 are read, merged and mutated as before. The `RowBinary` format and the text formats did not change.
- A version before 27.1 and a version since 27.1 cannot exchange `Geometry` columns in the `Native` format. It applies to the files in this format, to the tables with the `StripeLog` engine, and to the data sent between a client and a server or between the servers of a cluster with different versions (a `SELECT` or an `INSERT` of such a column, a distributed query that transfers it). The reader usually reports an error. A version before 27.1 can also read wrong values from the data of a newer version without an error, so do not let it read such data.
- A version before 27.1 cannot read a data part in the compact format that has a `Geometry` column and was written by a version since 27.1 (it reports an error), and it cannot read a column that contains a collection. A part in the wide format without collections is read.

If the tables have `Geometry` columns, upgrade the clients together with the servers, do not query these columns through a cluster while it runs different versions, and transfer the data between the versions in another format, such as `RowBinary` or `Parquet`.
</Note>

**Example**

```sql title="Query"
CREATE TABLE IF NOT EXISTS geo (geom Geometry) ENGINE = Memory();
INSERT INTO geo VALUES ((1, 2));
SELECT * FROM geo;
```

```text title="Response"
┌─geom──┐
│ (1,2) │
└───────┘
```

```sql title="Query"
CREATE TABLE IF NOT EXISTS geo_dst (geom Geometry) ENGINE = Memory();

CREATE TABLE IF NOT EXISTS geo (geom String, id Int) ENGINE = Memory();
INSERT INTO geo VALUES ('POLYGON((1 0,10 0,10 10,0 10,1 0),(4 4,5 4,5 5,4 5,4 4))', 1);
INSERT INTO geo VALUES ('POINT(0 0)', 2);
INSERT INTO geo VALUES ('MULTIPOLYGON(((1 0,10 0,10 10,0 10,1 0),(4 4,5 4,5 5,4 5,4 4)),((-10 -10,-10 -9,-9 10,-10 -10)))', 3);
INSERT INTO geo VALUES ('LINESTRING(1 0,10 0,10 10,0 10,1 0)', 4);
INSERT INTO geo VALUES ('MULTILINESTRING((1 0,10 0,10 10,0 10,1 0),(4 4,5 4,5 5,4 5,4 4))', 5);
INSERT INTO geo_dst SELECT readWKT(geom) FROM geo ORDER BY id;

SELECT * FROM geo_dst;
```

```text title="Response"
┌─geom─────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│ [[(1,0),(10,0),(10,10),(0,10),(1,0)],[(4,4),(5,4),(5,5),(4,5),(4,4)]]                                            │
│ (0,0)                                                                                                            │
│ [[[(1,0),(10,0),(10,10),(0,10),(1,0)],[(4,4),(5,4),(5,5),(4,5),(4,4)]],[[(-10,-10),(-10,-9),(-9,10),(-10,-10)]]] │
│ [(1,0),(10,0),(10,10),(0,10),(1,0)]                                                                              │
│ [[(1,0),(10,0),(10,10),(0,10),(1,0)],[(4,4),(5,4),(5,5),(4,5),(4,4)]]                                            │
└──────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

## Related Content {#related-content}

- [Exploring massive, real-world data sets: 100+ Years of Weather Records in ClickHouse](https://clickhouse.com/blog/real-world-data-noaa-climate-data)
)DOCS_MD",
        .syntax = "Point",
        .examples = {},
        .related = {"Ring", "Polygon", "LineString"},
    });

    // Custom type for a set of points stored as Array(Point)
    factory.registerSimpleDataTypeCustom("MultiPoint", []
    {
        return std::make_pair(DataTypeFactory::instance().get("Array(Point)"),
            std::make_unique<DataTypeCustomDesc>(std::make_unique<DataTypeMultiPointName>()));
    }, DataTypeFactory::Case::Sensitive, Documentation{
        .description = R"DOCS_MD(A `MultiPoint` is a set of points, stored as an `Array(Point)`.)DOCS_MD",
        .syntax = "MultiPoint",
        .examples = {},
        .related = {"Point"},
    });

    // Custom type for simple line which consists from several segments.
    factory.registerSimpleDataTypeCustom("LineString", []
    {
        return std::make_pair(DataTypeFactory::instance().get("Array(Point)"),
            std::make_unique<DataTypeCustomDesc>(std::make_unique<DataTypeLineStringName>()));
    }, DataTypeFactory::Case::Sensitive, Documentation{
        .description = R"DOCS_MD(A `LineString` is a line consisting of several segments, stored as an `Array(Point)`.)DOCS_MD",
        .syntax = "LineString",
        .examples = {},
        .related = {"Point"},
    });

    // Custom type for multiple lines stored as Array(LineString)
    factory.registerSimpleDataTypeCustom("MultiLineString", []
    {
        return std::make_pair(DataTypeFactory::instance().get("Array(LineString)"),
            std::make_unique<DataTypeCustomDesc>(std::make_unique<DataTypeMultiLineStringName>()));
    }, DataTypeFactory::Case::Sensitive, Documentation{
        .description = R"DOCS_MD(A `MultiLineString` is multiple lines, stored as an `Array(LineString)`.)DOCS_MD",
        .syntax = "MultiLineString",
        .examples = {},
        .related = {"Point"},
    });

    // Custom type for simple polygon without holes stored as Array(Point)
    factory.registerSimpleDataTypeCustom("Ring", []
    {
        return std::make_pair(DataTypeFactory::instance().get("Array(Point)"),
            std::make_unique<DataTypeCustomDesc>(std::make_unique<DataTypeRingName>()));
    }, DataTypeFactory::Case::Sensitive, Documentation{
        .description = R"DOCS_MD(A `Ring` is a simple polygon without holes, stored as an `Array(Point)` (the sequence of vertices).)DOCS_MD",
        .syntax = "Ring",
        .examples = {},
        .related = {"Point"},
    });

    // Custom type for polygon with holes stored as Array(Ring)
    // First element of outer array is outer shape of polygon and all the following are holes
    factory.registerSimpleDataTypeCustom("Polygon", []
    {
        return std::make_pair(DataTypeFactory::instance().get("Array(Ring)"),
            std::make_unique<DataTypeCustomDesc>(std::make_unique<DataTypePolygonName>()));
    }, DataTypeFactory::Case::Sensitive, Documentation{
        .description = R"DOCS_MD(A `Polygon` is a polygon with holes, stored as an `Array(Ring)`. The first element of the outer array is the outer shape of the polygon and all subsequent elements are holes.)DOCS_MD",
        .syntax = "Polygon",
        .examples = {},
        .related = {"Point"},
    });

    // Custom type for multiple polygons with holes stored as Array(Polygon)
    factory.registerSimpleDataTypeCustom("MultiPolygon", []
    {
        return std::make_pair(DataTypeFactory::instance().get("Array(Polygon)"),
            std::make_unique<DataTypeCustomDesc>(std::make_unique<DataTypeMultiPolygonName>()));
    }, DataTypeFactory::Case::Sensitive, Documentation{
        .description = R"DOCS_MD(A `MultiPolygon` consists of multiple polygons, stored as an `Array(Polygon)`.)DOCS_MD",
        .syntax = "MultiPolygon",
        .examples = {},
        .related = {"Point"},
    });

    /// Custom type for a collection of geometries of different types, stored as Array(Variant(...)) of the other geo types.
    factory.registerSimpleDataTypeCustom("GeometryCollection", []
    {
        const auto & type_factory = DataTypeFactory::instance();

        /// The order defines the discriminators of the members (`GeometryCollectionMemberDiscriminator`), which are persisted
        /// in data. It is the order of the names, the same as a `Variant` of these types has without the fixed order.
        /// For backward compatibility, a new kind of member is appended at the end.
        /// A `Ring` is not a member (there is no such geometry in WKB, WKT and GeoJSON), and a collection is not a member either:
        /// a `Variant` cannot contain itself, so the readers flatten nested collections.
        DataTypes member_types
        {
            type_factory.get(DataTypeLineStringName().getName()),      /// 0
            type_factory.get(DataTypeMultiLineStringName().getName()), /// 1
            type_factory.get(DataTypeMultiPointName().getName()),      /// 2
            type_factory.get(DataTypeMultiPolygonName().getName()),    /// 3
            type_factory.get(DataTypePointName().getName()),           /// 4
            type_factory.get(DataTypePolygonName().getName()),         /// 5
        };

        auto member_type = make_intrusive<DataTypeVariant>(member_types, DataTypeVariant::FixedDiscriminatorOrder{});

        /// The serialization is the one of a plain `Array(Variant(...))`: the `Variant` of the members has a prefix
        /// (the mode of its discriminators), which is written also for a column without rows. So when this type was added
        /// to `Geometry`, every `Geometry` column got eight more bytes in the `Native` format, and this format is not
        /// compatible with the versions before that. The parts of `MergeTree` tables written before are read as they were
        /// (a part lists its substreams), and the `RowBinary` format has no prefixes.
        return std::make_pair(DataTypePtr(make_intrusive<DataTypeArray>(member_type)),
            std::make_unique<DataTypeCustomDesc>(std::make_unique<DataTypeGeometryCollectionName>()));
    }, DataTypeFactory::Case::Sensitive, Documentation{
        .description = R"DOCS_MD(A `GeometryCollection` is a collection of geometries of different types, stored as an `Array(Variant(LineString, MultiLineString, MultiPoint, MultiPolygon, Point, Polygon))`.)DOCS_MD",
        .syntax = "GeometryCollection",
        .examples = {},
        .related = {"Geometry"},
    });

    factory.registerSimpleDataTypeCustom("Geometry", []
    {
        const auto & type_factory = DataTypeFactory::instance();

        /// The order defines the global discriminators of the Variant, which are persisted
        /// in data. For backward compatibility, new geo types are appended at the end.
        DataTypes geo_types
        {
            type_factory.get(DataTypeLineStringName().getName()),      /// 0
            type_factory.get(DataTypeMultiLineStringName().getName()), /// 1
            type_factory.get(DataTypeMultiPolygonName().getName()),    /// 2
            type_factory.get(DataTypePointName().getName()),           /// 3
            type_factory.get(DataTypePolygonName().getName()),         /// 4
            type_factory.get(DataTypeRingName().getName()),            /// 5
            type_factory.get(DataTypeMultiPointName().getName()),      /// 6
            type_factory.get(DataTypeGeometryCollectionName().getName()), /// 7
        };

        auto variant_type = make_intrusive<DataTypeVariant>(geo_types, DataTypeVariant::FixedDiscriminatorOrder{});

        return std::make_pair(variant_type,
            std::make_unique<DataTypeCustomDesc>(std::make_unique<DataTypeGeometryName>()));
    }, DataTypeFactory::Case::Sensitive, Documentation{
        .description = R"DOCS_MD(`Geometry` is a `Variant` type that can hold any of the geometric data types: `Point`, `MultiPoint`, `LineString`, `MultiLineString`, `Polygon`, `MultiPolygon`, `Ring`, or `GeometryCollection`.)DOCS_MD",
        .syntax = "Geometry",
        .examples = {},
        .related = {"Point"},
    });

    factory.registerAlias("GEOMETRY", "Geometry"); /// For MySQL

}

bool isGeoDataTypeCustomName(std::string_view name)
{
    return name == "Point"
        || name == "MultiPoint"
        || name == "LineString"
        || name == "MultiLineString"
        || name == "Ring"
        || name == "Polygon"
        || name == "MultiPolygon"
        || name == "GeometryCollection"
        || name == "Geometry";
}

bool isGeoDataType(const IDataType & type)
{
    const auto * custom_name = type.getCustomName();
    return custom_name && isGeoDataTypeCustomName(custom_name->getName());
}

bool haveDistinctGeoTypesAtSamePosition(const IDataType & lhs, const IDataType & rhs)
{
    const DataTypePtr left_ptr = removeNullable(lhs.getPtr());
    const DataTypePtr right_ptr = removeNullable(rhs.getPtr());
    const IDataType & left = *left_ptr;
    const IDataType & right = *right_ptr;

    const bool left_is_geo = isGeoDataType(left);
    const bool right_is_geo = isGeoDataType(right);
    if (left_is_geo && right_is_geo)
        return left.getCustomName()->getName() != right.getCustomName()->getName();
    if (left_is_geo || right_is_geo)
        return false;

    if (const auto * left_array = typeid_cast<const DataTypeArray *>(&left))
    {
        const auto * right_array = typeid_cast<const DataTypeArray *>(&right);
        return right_array && haveDistinctGeoTypesAtSamePosition(*left_array->getNestedType(), *right_array->getNestedType());
    }

    if (const auto * left_tuple = typeid_cast<const DataTypeTuple *>(&left))
    {
        const auto * right_tuple = typeid_cast<const DataTypeTuple *>(&right);
        if (!right_tuple || left_tuple->getElements().size() != right_tuple->getElements().size())
            return false;
        for (size_t i = 0; i < left_tuple->getElements().size(); ++i)
            if (haveDistinctGeoTypesAtSamePosition(*left_tuple->getElement(i), *right_tuple->getElement(i)))
                return true;
        return false;
    }

    if (const auto * left_map = typeid_cast<const DataTypeMap *>(&left))
    {
        const auto * right_map = typeid_cast<const DataTypeMap *>(&right);
        return right_map
            && (haveDistinctGeoTypesAtSamePosition(*left_map->getKeyType(), *right_map->getKeyType())
                || haveDistinctGeoTypesAtSamePosition(*left_map->getValueType(), *right_map->getValueType()));
    }

    return false;
}

}
