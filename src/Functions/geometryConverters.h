#pragma once

#include <Core/ColumnWithTypeAndName.h>
#include <Core/Types.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/Geometry/Types.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/DataTypeCustomGeo.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/IDataType.h>

#include <array>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/// The geometry data types. A column of every type but `Point` is a (nested) array of points.
using GeometryKind = Geo::GeometryType;

inline bool isAreal(GeometryKind kind)
{
    return kind == GeometryKind::Ring || kind == GeometryKind::Polygon || kind == GeometryKind::MultiPolygon;
}

/// The kind of geometry of a data type.
/// `MultiPoint`, `LineString` and `Ring` are all arrays of points, and `MultiLineString` and `Polygon` are arrays of them,
/// so these are told apart by the name of the type; an array without a geometry type name is a `Ring` or a `Polygon`.
///
/// A type that is no geometry at all raises `ILLEGAL_TYPE_OF_ARGUMENT`, the code
/// `FunctionBaseVariantAdaptor` reads as "this alternative does not fit", so a `Variant`
/// alternative a geometry function refuses is skipped instead of failing the whole query.
/// A `GeometryCollection` is not a kind: the functions that support it check `isGeometryCollection` first,
/// and for the other ones this function throws `ILLEGAL_TYPE_OF_ARGUMENT`.
GeometryKind getGeometryKind(const DataTypePtr & type);

/// Whether the type is `GeometryCollection`: by its name, like the other geo types.
bool isGeometryCollection(const DataTypePtr & type);

/// The kinds of the members of a `GeometryCollection` by their discriminators.
inline constexpr std::array<GeometryKind, GEOMETRY_COLLECTION_NUM_MEMBER_TYPES> geometry_collection_member_kinds
{
    GeometryKind::LineString,
    GeometryKind::MultiLineString,
    GeometryKind::MultiPoint,
    GeometryKind::MultiPolygon,
    GeometryKind::Point,
    GeometryKind::Polygon,
};

/// The checks below state a function's accepted argument domain. Call them from
/// `getReturnTypeImpl`, so a refusal happens during analysis, uniformly with every other
/// function. One raised from `executeImpl` instead is bound to the data path rather than to the
/// query plan, so anything that removes every row -- an empty part, a constant-false filter,
/// primary-key or skip-index pruning, or the `input_rows_count == 0` early return that
/// `useDefaultImplementationForNulls` takes for a `Nullable` argument -- silently suppresses it
/// and the function answers as if the argument had been valid.

/// Throws unless the type is one of the geometry types `getGeometryKind` recognises.
/// `GeometryCollection` is not one of them: a function that supports it checks `isGeometryCollection` first.
void checkGeometryArgumentIsGeometry(const DataTypePtr & type);

/// The functions of polygons do not take points and lines: throws if a kind is not a ring, a polygon or a multi-polygon.
void checkGeometryArgumentIsAreal(GeometryKind kind, const String & function_name);

/// Throws if one of the two arguments is not a ring, a polygon or a multi-polygon.
void checkGeometryArgumentsAreAreal(GeometryKind left, GeometryKind right, const String & function_name);

/// Throws if the argument is `Point`.
void checkGeometryArgumentIsNotPoint(GeometryKind kind, const String & function_name);

/// Throws if one of the two arguments is `Point`.
void checkGeometryArgumentsAreNotPoints(GeometryKind left, GeometryKind right, const String & function_name);

/// How the rings of areal geometries are brought to the form the algorithms expect: closed, the exterior rings clockwise
/// and the interior ones counterclockwise. The orientation of a ring is found from the sign of its area,
/// which depends on the coordinate system.
/// With `Close` the rings are only closed and keep their orientation: for the algorithms that take rings of any orientation.
enum class RingCorrection : UInt8
{
    None,
    Cartesian,
    Spherical,
    Close,
};

template <typename CoordinateSystem>
constexpr RingCorrection ringCorrectionFor()
{
    if constexpr (std::is_same_v<CoordinateSystem, Geo::Cartesian>)
        return RingCorrection::Cartesian;
    else
        return RingCorrection::Spherical;
}

/** The geometries of the rows of a column, to be passed to the algorithms of `Common/Geometry`.
  *
  * A column keeps x and y separately, and the algorithms take points, so the coordinates of a row are copied
  * into an array of points when the row is asked for, and the row is a `Geo::GeometryView` into it.
  * The array is reused for the next row: no memory is allocated per row or per ring, and the points of the row
  * being processed stay in the cache whatever the size of the column is. Rings are corrected while they are copied.
  *
  * A constant column is converted once and gives the same view for every row.
  */
class ColumnGeometries
{
public:
    /// `rows` is the number of rows of the block: a constant column of an empty block is not converted,
    /// so that an invalid constant does not throw when there is nothing to calculate.
    /// With `check_finite`, throws if a coordinate of any row is NaN or infinite.
    /// With `skip_empty_rings_`, a ring without points of a polygon does not exist: the first ring that has points
    /// is the exterior one. The reader of WKB and the writers of WKT and WKB leave such rings out, as PostGIS does, and
    /// the functions that are compatible with PostGIS take a value in the same way, so that a value and what is written
    /// from it are the same geometry. The functions that existed before keep such a ring where it is.
    ColumnGeometries(
        const ColumnPtr & column,
        GeometryKind kind_,
        RingCorrection correction_,
        size_t rows,
        bool check_finite = true,
        bool skip_empty_rings_ = false);

    ColumnGeometries(const ColumnGeometries &) = delete;
    ColumnGeometries & operator=(const ColumnGeometries &) = delete;

    /// The view is valid until the next call for another row.
    Geo::GeometryView get(size_t row)
    {
        if (is_const)
            row = 0;
        if (row != converted_row)
        {
            if (kind == GeometryKind::Point)
            {
                /// A point is the same part of one point in every row (see the constructor): only the coordinates change.
                points[0] = Geo::Point(x[row], y[row]);
                converted_row = row;
            }
            else
            {
                convert(row);
            }
        }
        return Geo::GeometryView{dimension, std::span<const Geo::Part>(parts.data(), parts.size()), kind};
    }

private:
    GeometryKind kind;
    Geo::Dimension dimension;
    RingCorrection correction;
    bool skip_empty_rings;
    bool is_const = false;

    /// The nesting of arrays above the points: the offsets from the outermost to the innermost.
    std::optional<IColumn::OffsetsView> polygon_offsets; /// rows of a multi-polygon -> polygons
    std::optional<IColumn::OffsetsView> ring_offsets;    /// polygons -> rings, or rows of a multi-line -> lines
    std::optional<IColumn::OffsetsView> point_offsets;   /// rings / lines / point sets -> points
    const Float64 * x = nullptr;
    const Float64 * y = nullptr;

    /// The row that `points` and `parts` hold now.
    size_t converted_row = static_cast<size_t>(-1);
    Geo::Vector<Geo::Point> points;
    Geo::Vector<Geo::Part> parts;

    void convert(size_t row);
};

/** The geometry collections of the rows of a column of the type `GeometryCollection`.
  * The members of all rows are numbered in a row: the members of a row are a range of these numbers.
  * A constant column is not expected: convert it to a full one.
  */
class ColumnGeometryCollections
{
public:
    /// With `check_finite`, throws if a coordinate of any member of any row is NaN or infinite.
    explicit ColumnGeometryCollections(const IColumn & column, RingCorrection correction = RingCorrection::None, bool check_finite = true);

    [[nodiscard]] size_t memberBegin(size_t row) const { return (*offsets)[static_cast<ssize_t>(row) - 1]; }
    [[nodiscard]] size_t memberEnd(size_t row) const { return (*offsets)[row]; }

    /// Throws if the member is NULL: the element type of the array allows it, but it is not a geometry.
    [[nodiscard]] GeometryKind memberKind(size_t member) const;

    /// The view is valid until the next call for another member of the same kind.
    Geo::GeometryView getMember(size_t member);

private:
    std::optional<IColumn::OffsetsView> offsets;
    const ColumnVariant * members = nullptr;
    std::array<std::optional<ColumnGeometries>, GEOMETRY_COLLECTION_NUM_MEMBER_TYPES> geometries;

    [[nodiscard]] ColumnVariant::Discriminator discriminatorOf(size_t member) const;
};


/// Converters of a column to the owning geometry types, one geometry per row: for the code that needs the geometries
/// as objects. They are (x, y) in case of Cartesian coordinates and (longitude, latitude) in case of spherical ones.
/// Throw if a coordinate is NaN or infinite.

struct ColumnToPointsConverter
{
    static VectorWithMemoryTracking<Geo::Point> convert(ColumnPtr col);
};

struct ColumnToMultiPointsConverter
{
    static VectorWithMemoryTracking<Geo::MultiPoint> convert(ColumnPtr col);
};

struct ColumnToLineStringsConverter
{
    static VectorWithMemoryTracking<Geo::LineString> convert(ColumnPtr col);
};

struct ColumnToMultiLineStringsConverter
{
    static VectorWithMemoryTracking<Geo::MultiLineString> convert(ColumnPtr col);
};

struct ColumnToRingsConverter
{
    static VectorWithMemoryTracking<Geo::Ring> convert(ColumnPtr col);
};

struct ColumnToPolygonsConverter
{
    static VectorWithMemoryTracking<Geo::Polygon> convert(ColumnPtr col);
};

struct ColumnToMultiPolygonsConverter
{
    static VectorWithMemoryTracking<Geo::MultiPolygon> convert(ColumnPtr col);
};


/// To serialize a point (a pair of numbers).
class PointSerializer
{
public:
    PointSerializer()
        : first(ColumnFloat64::create())
        , second(ColumnFloat64::create())
        , first_container(first->getData())
        , second_container(second->getData())
    {}

    void add(const Geo::Point & point)
    {
        first_container.push_back(point.x);
        second_container.push_back(point.y);
    }

    void add(Geo::PointsView points)
    {
        const size_t old_size = first_container.size();
        first_container.resize(old_size + points.size());
        second_container.resize(old_size + points.size());
        Float64 * x = first_container.data() + old_size;
        Float64 * y = second_container.data() + old_size;
        for (size_t i = 0; i < points.size(); ++i)
        {
            x[i] = points[i].x;
            y[i] = points[i].y;
        }
    }

    ColumnPtr finalize()
    {
        Columns columns(2);
        columns[0] = std::move(first);
        columns[1] = std::move(second);

        return ColumnTuple::create(columns);
    }

private:
    ColumnFloat64::MutablePtr first;
    ColumnFloat64::MutablePtr second;

    ColumnFloat64::Container & first_container;
    ColumnFloat64::Container & second_container;
};

/// Serializes a sequence of points as an array: a `MultiPoint`, a `LineString` or a `Ring`.
class PointSequenceSerializer
{
public:
    PointSequenceSerializer()
        : offsets(ColumnUInt64::create())
    {}

    void add(Geo::PointsView points)
    {
        size += points.size();
        offsets->insertValue(size);
        point_serializer.add(points);
    }

    ColumnPtr finalize()
    {
        return ColumnArray::create(point_serializer.finalize(), std::move(offsets));
    }

private:
    size_t size = 0;
    PointSerializer point_serializer;
    ColumnUInt64::MutablePtr offsets;
};

using MultiPointSerializer = PointSequenceSerializer;
using LineStringSerializer = PointSequenceSerializer;
using RingSerializer = PointSequenceSerializer;

class MultiLineStringSerializer
{
public:
    MultiLineStringSerializer()
        : offsets(ColumnUInt64::create())
    {}

    void add(const Geo::MultiLineString & multilinestring)
    {
        size += multilinestring.size();
        offsets->insertValue(size);
        for (const auto & linestring : multilinestring)
            linestring_serializer.add(linestring);
    }

    void add(const Geo::FlatMultiLineString & multilinestring)
    {
        size += multilinestring.lineCount();
        offsets->insertValue(size);
        for (size_t i = 0; i < multilinestring.lineCount(); ++i)
            linestring_serializer.add(multilinestring.line(i));
    }

    ColumnPtr finalize()
    {
        return ColumnArray::create(linestring_serializer.finalize(), std::move(offsets));
    }

private:
    size_t size = 0;
    LineStringSerializer linestring_serializer;
    ColumnUInt64::MutablePtr offsets;
};

/// Serialize Ring, Polygon as Polygon
class PolygonSerializer
{
public:
    PolygonSerializer()
        : offsets(ColumnUInt64::create())
    {}

    void add(const Geo::Ring & ring)
    {
        size++;
        offsets->insertValue(size);
        ring_serializer.add(ring);
    }

    void add(const Geo::Polygon & polygon)
    {
        /// Outer ring + all inner rings (holes).
        size += 1 + polygon.inners.size();
        offsets->insertValue(size);
        ring_serializer.add(polygon.outer);
        for (const auto & ring : polygon.inners)
            ring_serializer.add(ring);
    }

    /// The polygon number `polygon` of a multi-polygon.
    void add(const Geo::FlatMultiPolygon & multi_polygon, size_t polygon)
    {
        size_t ring_begin = multi_polygon.ringBegin(polygon);
        size_t ring_end = multi_polygon.ringEnd(polygon);
        size += ring_end - ring_begin;
        offsets->insertValue(size);
        for (size_t ring = ring_begin; ring < ring_end; ++ring)
            ring_serializer.add(multi_polygon.ring(ring));
    }

    ColumnPtr finalize()
    {
        return ColumnArray::create(ring_serializer.finalize(), std::move(offsets));
    }

private:
    size_t size = 0;
    RingSerializer ring_serializer;
    ColumnUInt64::MutablePtr offsets;
};

/// Serialize Ring, Polygon, MultiPolygon as MultiPolygon
class MultiPolygonSerializer
{
public:
    MultiPolygonSerializer()
        : offsets(ColumnUInt64::create())
    {}

    void add(const Geo::Ring & ring)
    {
        size++;
        offsets->insertValue(size);
        polygon_serializer.add(ring);
    }

    void add(const Geo::Polygon & polygon)
    {
        size++;
        offsets->insertValue(size);
        polygon_serializer.add(polygon);
    }

    void add(const Geo::MultiPolygon & multi_polygon)
    {
        size += multi_polygon.size();
        offsets->insertValue(size);
        for (const auto & polygon : multi_polygon)
            polygon_serializer.add(polygon);
    }

    void add(const Geo::FlatMultiPolygon & multi_polygon)
    {
        size += multi_polygon.polygonCount();
        offsets->insertValue(size);
        for (size_t polygon = 0; polygon < multi_polygon.polygonCount(); ++polygon)
            polygon_serializer.add(multi_polygon, polygon);
    }

    ColumnPtr finalize()
    {
        return ColumnArray::create(polygon_serializer.finalize(), std::move(offsets));
    }

private:
    size_t size = 0;
    PolygonSerializer polygon_serializer;
    ColumnUInt64::MutablePtr offsets;
};


/// Serializes a geometry collection as an array of a variant of its members.
class GeometryCollectionSerializer
{
public:
    GeometryCollectionSerializer()
        : discriminators(ColumnVariant::ColumnDiscriminators::create())
        , offsets(ColumnUInt64::create())
    {}

    void add(const Geo::GeometryCollection & collection)
    {
        size += collection.size();
        offsets->insertValue(size);
        for (const auto & member : collection)
        {
            /// The index of the alternative is the discriminator of the member, see the checks below.
            discriminators->insertValue(static_cast<ColumnVariant::Discriminator>(member.index()));
            std::visit([&](const auto & geometry) { addMember(geometry); }, member);
        }
    }

    ColumnPtr finalize()
    {
        Columns members(GEOMETRY_COLLECTION_NUM_MEMBER_TYPES);
        members[static_cast<size_t>(GeometryCollectionMemberDiscriminator::LineString)] = line_string_serializer.finalize();
        members[static_cast<size_t>(GeometryCollectionMemberDiscriminator::MultiLineString)] = multi_line_string_serializer.finalize();
        members[static_cast<size_t>(GeometryCollectionMemberDiscriminator::MultiPoint)] = multi_point_serializer.finalize();
        members[static_cast<size_t>(GeometryCollectionMemberDiscriminator::MultiPolygon)] = multi_polygon_serializer.finalize();
        members[static_cast<size_t>(GeometryCollectionMemberDiscriminator::Point)] = point_serializer.finalize();
        members[static_cast<size_t>(GeometryCollectionMemberDiscriminator::Polygon)] = polygon_serializer.finalize();
        return ColumnArray::create(ColumnVariant::create(std::move(discriminators), members), std::move(offsets));
    }

private:
    template <GeometryCollectionMemberDiscriminator discriminator, typename Member>
    static constexpr bool is_member_at
        = std::is_same_v<std::variant_alternative_t<static_cast<size_t>(discriminator), Geo::GeometryCollectionMember>, Member>;

    static_assert(std::variant_size_v<Geo::GeometryCollectionMember> == GEOMETRY_COLLECTION_NUM_MEMBER_TYPES);
    static_assert(is_member_at<GeometryCollectionMemberDiscriminator::LineString, Geo::LineString>);
    static_assert(is_member_at<GeometryCollectionMemberDiscriminator::MultiLineString, Geo::MultiLineString>);
    static_assert(is_member_at<GeometryCollectionMemberDiscriminator::MultiPoint, Geo::MultiPoint>);
    static_assert(is_member_at<GeometryCollectionMemberDiscriminator::MultiPolygon, Geo::MultiPolygon>);
    static_assert(is_member_at<GeometryCollectionMemberDiscriminator::Point, Geo::Point>);
    static_assert(is_member_at<GeometryCollectionMemberDiscriminator::Polygon, Geo::Polygon>);

    void addMember(const Geo::LineString & geometry) { line_string_serializer.add(geometry); }
    void addMember(const Geo::MultiLineString & geometry) { multi_line_string_serializer.add(geometry); }
    void addMember(const Geo::MultiPoint & geometry) { multi_point_serializer.add(geometry); }
    void addMember(const Geo::MultiPolygon & geometry) { multi_polygon_serializer.add(geometry); }
    void addMember(const Geo::Point & geometry) { point_serializer.add(geometry); }
    void addMember(const Geo::Polygon & geometry) { polygon_serializer.add(geometry); }

    size_t size = 0;
    LineStringSerializer line_string_serializer;
    MultiLineStringSerializer multi_line_string_serializer;
    MultiPointSerializer multi_point_serializer;
    MultiPolygonSerializer multi_polygon_serializer;
    PointSerializer point_serializer;
    PolygonSerializer polygon_serializer;
    ColumnVariant::ColumnDiscriminators::MutablePtr discriminators;
    ColumnUInt64::MutablePtr offsets;
};


template <typename PType>
struct ConverterType
{
    using Type = PType;
};

/// Calls `f` with `ConverterType<Converter>` for the converter of the data type.
template <typename F>
static void callOnGeometryDataType(DataTypePtr type, F && f)
{
    switch (getGeometryKind(type))
    {
        case GeometryKind::Point: return f(ConverterType<ColumnToPointsConverter>());
        case GeometryKind::MultiPoint: return f(ConverterType<ColumnToMultiPointsConverter>());
        case GeometryKind::LineString: return f(ConverterType<ColumnToLineStringsConverter>());
        case GeometryKind::MultiLineString: return f(ConverterType<ColumnToMultiLineStringsConverter>());
        case GeometryKind::Ring: return f(ConverterType<ColumnToRingsConverter>());
        case GeometryKind::Polygon: return f(ConverterType<ColumnToPolygonsConverter>());
        case GeometryKind::MultiPolygon: return f(ConverterType<ColumnToMultiPolygonsConverter>());
        case GeometryKind::Box: break;
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "A box is not a geometry data type");
}

}
