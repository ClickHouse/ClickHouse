#include <Functions/geometryFunctions.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/Geometry/Formats.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/Measures.h>
#include <Common/Geometry/TopologyScaling.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustom.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/IFunction.h>
#include <Functions/geometry.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>
#include <mutex>

namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace
{

constexpr size_t geometry_kind_count = 7;

/// The names of the geometry data types, by `GeometryKind`.
constexpr std::array<const char *, geometry_kind_count> geometry_kind_names
    = {"Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"};

/// The kinds of the alternatives of `Geometry`, by their discriminators.
constexpr std::array<GeometryKind, geometry_kind_count> geometry_variant_order
    = {GeometryKind::LineString, GeometryKind::MultiLineString, GeometryKind::MultiPolygon, GeometryKind::Point,
       GeometryKind::Polygon, GeometryKind::Ring, GeometryKind::MultiPoint};

constexpr size_t no_row = static_cast<size_t>(-1);

const char * kindName(GeometryKind kind)
{
    const size_t index = static_cast<size_t>(kind);
    if (index >= geometry_kind_count)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A box is not a geometry data type");
    return geometry_kind_names[index];
}

UInt8 kindMask(GeometryKind kind)
{
    return static_cast<UInt8>(1U << static_cast<UInt8>(kind));
}

/// `Point, LineString or Polygon`.
String describeKinds(UInt8 mask)
{
    VectorWithMemoryTracking<const char *> names;
    for (size_t i = 0; i < geometry_kind_count; ++i)
        if (mask & (1U << i))
            names.push_back(geometry_kind_names[i]);

    String res;
    for (size_t i = 0; i < names.size(); ++i)
    {
        if (i != 0)
            res += i + 1 == names.size() ? " or " : ", ";
        res += names[i];
    }
    return res;
}

/// The names of the data types that a geometry of a kind is made of, from the type itself to the type of its points:
/// a `Polygon` is an array of `Ring`, which is an array of `Point`.
struct GeometryTypeNames
{
    GeometryKind kind = GeometryKind::Point;
    size_t depth = 0;
    std::array<std::string_view, 4> names;
};

constexpr std::array<GeometryTypeNames, geometry_kind_count> geometry_type_names = {{
    {GeometryKind::Point, 1, {"Point"}},
    {GeometryKind::MultiPoint, 2, {"MultiPoint", "Point"}},
    {GeometryKind::LineString, 2, {"LineString", "Point"}},
    {GeometryKind::MultiLineString, 3, {"MultiLineString", "LineString", "Point"}},
    {GeometryKind::Ring, 2, {"Ring", "Point"}},
    {GeometryKind::Polygon, 3, {"Polygon", "Ring", "Point"}},
    {GeometryKind::MultiPolygon, 4, {"MultiPolygon", "Polygon", "Ring", "Point"}},
}};

/// The kinds of geometries that a data type can be, as a mask of `kindMask`: zero if it is not a type of a geometry.
///
/// A geometry data type is a name of arrays of pairs of numbers, and the name is all that tells a `LineString`
/// from a `Ring` or a `MultiPoint`. A function that does not keep the name returns the type without it: `arrayReverse`
/// of a `LineString` is `Array(Point)`. Such a type can be every geometry data type that is made of the same arrays
/// and has the names that are left inside the type: `Array(Point)` can be a `MultiPoint`, a `LineString` or a `Ring`,
/// and `Array(LineString)` can only be a `MultiLineString`.
UInt8 kindsOfDataType(const DataTypePtr & type)
{
    std::array<String, 4> names;
    size_t depth = 0;
    const IDataType * current = type.get();
    while (true)
    {
        if (depth == names.size())
            return 0;
        if (const auto * custom_name = current->getCustomName())
            names[depth] = custom_name->getName();
        ++depth;

        const auto * array = typeid_cast<const DataTypeArray *>(current);
        if (!array)
            break;
        current = array->getNestedType().get();
    }

    const auto * point = typeid_cast<const DataTypeTuple *>(current);
    if (!point || point->getElements().size() != 2 || !WhichDataType(point->getElements()[0]).isFloat64()
        || !WhichDataType(point->getElements()[1]).isFloat64())
        return 0;

    UInt8 res = 0;
    for (const GeometryTypeNames & candidate : geometry_type_names)
    {
        if (candidate.depth != depth)
            continue;
        bool same_names = true;
        for (size_t i = 0; i < depth; ++i)
            same_names &= names[i].empty() || names[i] == candidate.names[i];
        if (same_names)
            res |= kindMask(candidate.kind);
    }
    return res;
}

/// The kind of the geometries of a data type, if the type says it: see `kindsOfDataType`.
/// With `unnamed_arrays_are_areas`, see `GeometryFunctionOptions`.
std::optional<GeometryKind> kindOfDataType(const DataTypePtr & type, bool unnamed_arrays_are_areas)
{
    if (unnamed_arrays_are_areas)
    {
        if (const auto column_type = getGeometryColumnTypeFromDataType(type))
            return toGeometryKind(*column_type);
        return {};
    }

    const UInt32 kinds = kindsOfDataType(type);
    if (!std::has_single_bit(kinds))
        return {};
    return static_cast<GeometryKind>(std::countr_zero(kinds));
}

bool isNaNPoint(const Geo::Point & point)
{
    return std::isnan(point.x) || std::isnan(point.y);
}

/// The same exception as of the functions of geometries that are not of this family: a function gets a collection
/// in a row of `Geometry`, so it is a type that the function does not take and not a bad value.
[[noreturn]] void throwGeometryCollectionIsNotSupported(const String & function_name)
{
    throw Exception(
        ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Function {} does not support the geometry type GeometryCollection", function_name);
}

[[noreturn]] void throwNotFinite()
{
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "A coordinate of a geometry must not be NaN or infinite");
}

/// The absolute value of a coordinate as the bits of the number. Numbers without a sign are in the order of their bits,
/// the infinity is above all of them and every NaN is above the infinity: so the largest of the bits of the coordinates
/// says both whether all of them are finite and how large they are, and it is found for several of them at once.
constexpr UInt64 without_sign = ~(1ULL << 63);
constexpr UInt64 infinity_bits = 0x7FFULL << 52;

inline UInt64 magnitudeOfCoordinate(Float64 value)
{
    return std::bit_cast<UInt64>(value) & without_sign;
}

/// The largest coordinates of a row that a function with `GeometryFunctionScaling` computes as it is:
/// see `usual_exponent_of_two`.
constexpr UInt64 least_usual_magnitude = static_cast<UInt64>(1023 + Geo::TopologyDetail::least_usual_exponent_of_two) << 52;
constexpr UInt64 usual_magnitude_end = static_cast<UInt64>(1023 + Geo::TopologyDetail::usual_exponent_of_two + 1) << 52;

/// A row of zeros and of empty geometries has no magnitude: it is computed as it is.
inline bool isOfUsualMagnitude(UInt64 magnitude)
{
    return (magnitude >= least_usual_magnitude && magnitude < usual_magnitude_end) || magnitude == 0;
}

/// Closes and orients the rings of an areal geometry. `buffer` is the memory for the corrected geometry.
void correctRings(Geo::Geometry & geometry, Geo::Geometry & buffer, RingCorrection correction);

/// Brings a geometry that was read from a string to the form the geometries of columns are given in:
/// a point with a NaN coordinate is an empty point, the coordinates are finite, the rings are corrected.
/// `buffer` is the memory for the corrected geometry. Returns the largest absolute value of the coordinates
/// (see `magnitudeOfCoordinate`) if they are checked, and zero if they are not.
UInt64 prepareParsedGeometry(Geo::Geometry & geometry, Geo::Geometry & buffer, RingCorrection correction, bool check_finite)
{
    if (geometry.type == GeometryKind::Point && !geometry.points.empty() && isNaNPoint(geometry.points[0]))
        geometry.points.clear();

    UInt64 magnitude = 0;
    if (check_finite)
    {
        UInt64 largest_x = 0;
        UInt64 largest_y = 0;
        Geo::forEachWithInterrupt(geometry.points, [&](const Geo::Point & point)
        {
            largest_x = std::max(largest_x, magnitudeOfCoordinate(point.x));
            largest_y = std::max(largest_y, magnitudeOfCoordinate(point.y));
        });
        magnitude = std::max(largest_x, largest_y);
        if (magnitude >= infinity_bits)
            throwNotFinite();
    }

    correctRings(geometry, buffer, correction);
    return magnitude;
}

void correctRings(Geo::Geometry & geometry, Geo::Geometry & buffer, RingCorrection correction)
{
    if (correction == RingCorrection::None || !isAreal(geometry.type) || geometry.points.empty())
        return;

    buffer.clear(geometry.type);
    buffer.points.reserve(geometry.points.size() + geometry.partCount());

    auto copy_ring = [&](size_t begin, size_t end, bool is_exterior)
    {
        const Geo::PointsView ring(geometry.points.data() + begin, end - begin);

        Geo::RingCorrection decision;
        if (correction == RingCorrection::Close)
            decision.append_first = ring.size() > 2 && !(ring.front() == ring.back());
        else if (correction == RingCorrection::Cartesian)
            decision = Geo::ringCorrection<Geo::Cartesian>(ring, is_exterior);
        else
            decision = Geo::ringCorrection<Geo::Spherical>(ring, is_exterior);

        const size_t start = buffer.points.size();
        buffer.add(ring);
        if (decision.append_first)
            buffer.add(ring.front());
        if (decision.reverse)
            Geo::reverseWithInterrupt(buffer.points.data() + start, buffer.points.data() + buffer.points.size());
    };

    if (geometry.type == GeometryKind::Ring)
    {
        copy_ring(0, geometry.points.size(), true);
    }
    else
    {
        const size_t polygon_count = geometry.polygonCount();
        for (size_t polygon = 0; polygon < polygon_count; ++polygon)
        {
            const size_t ring_begin = geometry.polygonBegin(polygon);
            const size_t ring_end = geometry.polygonEnd(polygon);
            for (size_t ring = ring_begin; ring < ring_end; ++ring)
            {
                Geo::checkInterrupt();
                copy_ring(geometry.partBegin(ring), geometry.partEnd(ring), ring == ring_begin);
                buffer.endPart();
            }
            if (geometry.type == GeometryKind::MultiPolygon)
                buffer.endPolygon();
        }
    }

    std::swap(geometry, buffer);
}

}


std::optional<GeometryArgument::Type> GeometryArgument::classify(const DataTypePtr & type, bool unnamed_arrays_are_areas)
{
    Type res;
    res.can_be_null = type->isNullable();
    const DataTypePtr nested = removeNullable(type);

    if (isString(nested))
    {
        res.is_text = true;
        return res;
    }

    if (const auto * variant = typeid_cast<const DataTypeVariant *>(nested.get()))
    {
        if (variant->getVariants().empty())
            return {};
        /// A `String` alternative is a geometry as well: a WKT or a WKB, as a `String` argument is.
        /// `Geometry` has the `GeometryCollection` alternative, which these functions do not support:
        /// the type is taken, and a row that is a collection is rejected when it is met, see `get`.
        for (const DataTypePtr & alternative : variant->getVariants())
            if (!isString(alternative) && !isGeometryCollection(alternative) && !kindOfDataType(alternative, unnamed_arrays_are_areas))
                return {};
        res.can_be_null = true;
        return res;
    }

    res.kind = kindOfDataType(nested, unnamed_arrays_are_areas);
    if (!res.kind)
        return {};
    return res;
}

String GeometryArgument::describeAmbiguity(const DataTypePtr & type)
{
    const UInt8 kinds = kindsOfDataType(removeNullable(type));
    if (std::popcount(static_cast<UInt32>(kinds)) < 2)
        return {};
    return describeKinds(kinds);
}

struct GeometryArgument::Impl
{
    RingCorrection correction = RingCorrection::None;
    bool check_finite = true;
    bool empty_string_is_null = false;

    /// The column without `ColumnConst` and `ColumnNullable` around it.
    ColumnPtr column;
    ColumnPtr nullable_holder;
    std::optional<NullMapView> null_map;
    bool is_const = false;

    /// A geometry data type.
    std::optional<ColumnGeometries> geometries;

    /// A `Variant` of geometry data types and of `String`: its alternatives by the global discriminator.
    /// The kind of a `String` alternative is not known, and its column is in `alternative_strings`.
    const ColumnVariant * variant = nullptr;
    VectorWithMemoryTracking<std::optional<GeometryKind>> alternative_kinds;
    VectorWithMemoryTracking<std::unique_ptr<ColumnGeometries>> alternatives;
    VectorWithMemoryTracking<const ColumnString *> alternative_strings;
    /// The alternatives that are `GeometryCollection`: a row of such an alternative is not supported.
    VectorWithMemoryTracking<UInt8> alternative_is_collection;
    String function_name;

    /// Strings: the column of a `String` argument, or of the row of a `Variant` that is a `String`.
    const ColumnString * strings = nullptr;
    /// Whether the geometry that the last call returned was parsed from a string.
    bool last_is_parsed = false;
    Geo::Geometry parsed;
    Geo::Geometry buffer;
    Geo::Vector<Geo::Part> parsed_parts;
    Geo::GeometryView parsed_view;
    Int32 parsed_srid = 0;
    size_t parsed_row = no_row;

    /// The only part of an empty point.
    Geo::Part empty_part;

    /// The row of a column whose coordinates were checked last: a constant is checked once.
    /// The coordinates of a column are checked here and not while the column is converted,
    /// so that the exception is the same for every form of a geometry argument.
    size_t checked_row = no_row;

    /// The largest absolute value of the coordinates of the last geometry, which the check finds.
    UInt64 magnitude = 0;
};

GeometryArgument::GeometryArgument(
    const ColumnWithTypeAndName & argument, const GeometryFunctionOptions & options, size_t rows, const String & function_name)
    : impl(std::make_unique<Impl>())
{
    const auto type = classify(argument.type, options.unnamed_arrays_are_areas);
    if (!type)
    {
        if (isGeometryCollection(removeNullable(argument.type)))
            throwGeometryCollectionIsNotSupported(function_name);
        if (const String ambiguity = describeAmbiguity(argument.type); !ambiguity.empty())
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "An argument of function {} has the type {}, which can be {}: cast it to one of these data types",
                function_name,
                argument.type->getName(),
                ambiguity);
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "An argument of function {} must be a geometry: a value of a geometry data type, of Geometry, "
            "or a String with WKT or WKB, got {}",
            function_name,
            argument.type->getName());
    }

    Impl & state = *impl;
    state.correction = options.correction;
    state.check_finite = options.check_finite;
    state.empty_string_is_null = options.empty_string_is_null;
    state.function_name = function_name;

    state.column = argument.column;
    if (const auto * column_const = typeid_cast<const ColumnConst *>(state.column.get()))
    {
        state.is_const = true;
        state.column = column_const->getDataColumnPtr();
    }
    if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(state.column.get()))
    {
        state.nullable_holder = state.column;
        state.null_map = column_nullable->tryGetNullMapData();
        state.column = column_nullable->getNestedColumnPtr();
    }

    /// A constant of an empty block is not looked at, so that an invalid constant does not throw
    /// when there is nothing to calculate.
    if (state.is_const && rows == 0)
        return;

    const DataTypePtr nested_type = removeNullable(argument.type);

    if (type->is_text)
    {
        state.strings = &typeid_cast<const ColumnString &>(*state.column);
    }
    else if (const auto * variant_type = typeid_cast<const DataTypeVariant *>(nested_type.get()))
    {
        state.variant = &typeid_cast<const ColumnVariant &>(*state.column);
        const auto & alternative_types = variant_type->getVariants();
        state.alternative_strings.resize(alternative_types.size());
        state.alternative_is_collection.resize(alternative_types.size());
        for (size_t i = 0; i < alternative_types.size(); ++i)
        {
            if (isString(alternative_types[i]))
            {
                state.alternative_kinds.push_back(std::nullopt);
                state.alternative_strings[i] = &typeid_cast<const ColumnString &>(state.variant->getVariantByGlobalDiscriminator(i));
            }
            else if (isGeometryCollection(alternative_types[i]))
            {
                state.alternative_kinds.push_back(std::nullopt);
                state.alternative_is_collection[i] = true;
            }
            else
                state.alternative_kinds.push_back(kindOfDataType(alternative_types[i], options.unnamed_arrays_are_areas));
        }
        state.alternatives.resize(state.alternative_kinds.size());
    }
    else
    {
        state.geometries.emplace(
            state.column, *type->kind, state.correction, state.column->size(), /* check_finite= */ false, /* skip_empty_rings_= */ true);
    }
}

GeometryArgument::~GeometryArgument() = default;

bool GeometryArgument::get(size_t row, Geo::GeometryView & view)
{
    Impl & state = *impl;

    if (state.is_const)
        row = 0;
    state.last_is_parsed = false;
    if (state.null_map && (*state.null_map)[row])
        return false;

    /// The geometry of the row `row` of the argument from the string `string_row` of `strings`.
    auto parse = [&](const ColumnString & strings, size_t string_row)
    {
        if (state.empty_string_is_null && strings.getDataAt(string_row).empty())
            return false;

        if (row != state.parsed_row)
        {
            state.parsed_row = no_row;
            readGeometryFromString(strings.getDataAt(string_row), state.parsed, &state.parsed_srid);

            /// The geometry of a text of hundreds of megabytes is gone through a few times more. Every pass is
            /// linear and has no look at the query in its loop, so the query is looked at between the passes.
            const size_t parsed_size
                = state.parsed.points.size() + state.parsed.part_ends.size() + state.parsed.polygon_ends.size();
            Geo::checkInterruptAfterPass(parsed_size);
            state.magnitude = prepareParsedGeometry(state.parsed, state.buffer, state.correction, state.check_finite);
            Geo::checkInterruptAfterPass(parsed_size);
            state.parsed_view = state.parsed.view(state.parsed_parts);
            Geo::checkInterruptAfterPass(parsed_size);
            state.parsed_row = row;
        }
        view = state.parsed_view;
        state.last_is_parsed = true;
        return true;
    };

    if (state.strings)
        return parse(*state.strings, row);

    if (state.variant)
    {
        const auto discriminator = state.variant->globalDiscriminatorAt(row);
        if (discriminator == ColumnVariant::NULL_DISCRIMINATOR)
            return false;
        if (discriminator >= state.alternatives.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown type of geometry {}", static_cast<UInt32>(discriminator));

        if (const ColumnString * alternative_strings = state.alternative_strings[discriminator])
            return parse(*alternative_strings, state.variant->offsetAt(row));

        if (state.alternative_is_collection[discriminator])
            throwGeometryCollectionIsNotSupported(state.function_name);

        auto & alternative = state.alternatives[discriminator];
        if (!alternative)
        {
            /// An alternative is a column of its own with only the rows of this alternative:
            /// its geometries are prepared when the first row of the alternative is met.
            const GeometryKind kind = *state.alternative_kinds[discriminator];
            const ColumnPtr & column = state.variant->getVariantPtrByGlobalDiscriminator(discriminator);
            alternative = std::make_unique<ColumnGeometries>(
                column, kind, state.correction, column->size(), /* check_finite= */ false, /* skip_empty_rings_= */ true);
        }
        view = alternative->get(state.variant->offsetAt(row));
    }
    else
    {
        view = state.geometries->get(row);
    }

    if (view.type == GeometryKind::Point)
    {
        const Geo::Point & point = view.parts[0].data[0];
        if (isNaNPoint(point))
        {
            view.parts = std::span<const Geo::Part>(&state.empty_part, 1);
            state.magnitude = 0;
        }
        else if (state.check_finite)
        {
            state.magnitude = std::max(magnitudeOfCoordinate(point.x), magnitudeOfCoordinate(point.y));
            if (state.magnitude >= infinity_bits)
                throwNotFinite();
        }
    }
    else if (state.check_finite && row != state.checked_row)
    {
        UInt64 largest_x = 0;
        UInt64 largest_y = 0;
        for (const Geo::Part & part : view.parts)
        {
            for (size_t i = 0; i < part.size; ++i)
            {
                largest_x = std::max(largest_x, magnitudeOfCoordinate(part.data[i].x));
                largest_y = std::max(largest_y, magnitudeOfCoordinate(part.data[i].y));
            }
        }
        state.magnitude = std::max(largest_x, largest_y);
        if (state.magnitude >= infinity_bits)
            throwNotFinite();
        state.checked_row = row;
    }
    return true;
}


Int32 GeometryArgument::getSRID() const
{
    return impl->last_is_parsed ? impl->parsed_srid : 0;
}

UInt64 GeometryArgument::getMagnitude() const
{
    return impl->magnitude;
}


void readGeometryFromString(std::string_view data, Geo::Geometry & geometry, Int32 * srid)
{
    /// WKB starts with the byte order: 0 or 1. Neither the hexadecimal form of it nor these bytes
    /// can start a text: it starts with the name of a type or with `SRID`.
    if (!data.empty() && (data[0] == '\0' || data[0] == '\1'))
        Geo::readGeometryWKB(data, geometry, srid);
    else if (data.size() >= 2 && data[0] == '0' && (data[1] == '0' || data[1] == '1'))
        Geo::readGeometryHexWKB(data, geometry, srid);
    else
        Geo::readGeometryWKT(data, geometry, srid);
}


namespace
{

/// Builds a column of one geometry data type from geometries.
class GeometryColumnBuilder
{
public:
    explicit GeometryColumnBuilder(GeometryKind kind_)
        : kind(kind_)
        , x(ColumnFloat64::create())
        , y(ColumnFloat64::create())
    {
        switch (kind)
        {
            case GeometryKind::Point:
                depth = 0;
                break;
            case GeometryKind::MultiPoint:
            case GeometryKind::LineString:
            case GeometryKind::Ring:
                depth = 1;
                break;
            case GeometryKind::MultiLineString:
            case GeometryKind::Polygon:
                depth = 2;
                break;
            case GeometryKind::MultiPolygon:
                depth = 3;
                break;
            case GeometryKind::Box:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "A box is not a geometry data type");
        }
        for (size_t level = 0; level < depth; ++level)
            offsets[level] = ColumnArray::ColumnOffsets::create();
    }

    /// An empty geometry; the point with NaN coordinates for `Point`, which has no empty value.
    void addEmpty()
    {
        if (depth == 0)
            addPoint(Geo::Point(std::numeric_limits<Float64>::quiet_NaN(), std::numeric_limits<Float64>::quiet_NaN()));
        else
            endElement(depth - 1);
    }

    void addPoint(const Geo::Point & point)
    {
        if (depth != 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A point is not a {}", kindName(kind));
        x->insertValue(point.x);
        y->insertValue(point.y);
    }

    void add(const Geo::Geometry & geometry)
    {
        const GeometryKind type = geometry.type;

        if (geometry.points.empty())
        {
            addEmpty();
            return;
        }

        if (!accepts(type))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A geometry of type {} is not a {}", kindName(type), kindName(kind));

        const size_t point_count = geometry.points.size();
        const size_t ring_count = geometry.part_ends.size();
        const bool has_parts = geometry.hasParts();

        if (kind == GeometryKind::Ring && type == GeometryKind::Polygon && ring_count != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A polygon of {} rings is not a Ring", ring_count);

        if ((depth == 0 && point_count != 1)
            || (has_parts && (ring_count == 0 || geometry.part_ends.back() != point_count))
            || (type == GeometryKind::MultiPolygon && (geometry.polygon_ends.empty() || geometry.polygon_ends.back() != ring_count)))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A geometry of type {} is not finished", kindName(type));

        const size_t point_base = x->size();
        auto & x_data = x->getData();
        auto & y_data = y->getData();
        /// An array of tens of millions of small geometries makes columns of gigabytes one geometry after another.
        /// A column that is full moves to a new memory as a whole, so it takes the memory here, twice what it has,
        /// with looks at the query, and not inside `resize` or `push_back`.
        Geo::reserveMoreWithInterrupt(x_data, point_count);
        Geo::reserveMoreWithInterrupt(y_data, point_count);
        x_data.resize(point_base + point_count);
        y_data.resize(point_base + point_count);
        /// A geometry of millions of points is copied in blocks, with a look at the query between them.
        /// The arrays do not move in the loop, so their memory is taken once: the loop is a load and two stores.
        const Geo::Point * const source = geometry.points.data();
        Float64 * const x_out = x_data.data() + point_base;
        Float64 * const y_out = y_data.data() + point_base;
        Geo::forEachIndexWithInterrupt(0, point_count, [&](size_t i)
        {
            x_out[i] = source[i].x;
            y_out[i] = source[i].y;
        });

        if (depth == 0)
            return;

        if (depth >= 2)
        {
            /// The lines or the rings.
            auto & point_offsets = offsets[0]->getData();
            const size_t ring_base = point_offsets.size();
            if (has_parts)
            {
                Geo::reserveMoreWithInterrupt(point_offsets, geometry.part_ends.size());
                for (const UInt64 end : geometry.part_ends)
                    point_offsets.push_back(point_base + end);
                Geo::checkInterruptAfterPass(geometry.part_ends.size());
            }
            else
            {
                Geo::reserveMoreWithInterrupt(point_offsets, 1);
                point_offsets.push_back(point_base + point_count);
            }

            if (depth == 3)
            {
                /// The polygons.
                auto & ring_offsets = offsets[1]->getData();
                if (type == GeometryKind::MultiPolygon)
                {
                    Geo::reserveMoreWithInterrupt(ring_offsets, geometry.polygon_ends.size());
                    for (const UInt64 end : geometry.polygon_ends)
                        ring_offsets.push_back(ring_base + end);
                    Geo::checkInterruptAfterPass(geometry.polygon_ends.size());
                }
                else
                {
                    Geo::reserveMoreWithInterrupt(ring_offsets, 1);
                    ring_offsets.push_back(point_offsets.size());
                }
            }
        }

        endElement(depth - 1);
    }

    MutableColumnPtr finalize()
    {
        MutableColumns coordinates;
        coordinates.push_back(std::move(x));
        coordinates.push_back(std::move(y));
        MutableColumnPtr column = ColumnTuple::create(std::move(coordinates));
        for (size_t level = 0; level < depth; ++level)
            column = ColumnArray::create(std::move(column), std::move(offsets[level]));
        return column;
    }

private:
    GeometryKind kind;
    /// The number of arrays above the points; `offsets` are from the innermost to the outermost.
    size_t depth = 0;
    ColumnFloat64::MutablePtr x;
    ColumnFloat64::MutablePtr y;
    std::array<ColumnArray::ColumnOffsets::MutablePtr, 3> offsets;

    /// Finishes an array of the level with all the elements that are below it by now.
    void endElement(size_t level)
    {
        const size_t size_below = level == 0 ? x->size() : offsets[level - 1]->size();
        Geo::reserveMoreWithInterrupt(offsets[level]->getData(), 1);
        offsets[level]->insertValue(size_below);
    }

    /// A column of a multi-geometry also takes its single counterpart.
    [[nodiscard]] bool accepts(GeometryKind type) const
    {
        if (type == kind)
            return true;
        switch (kind)
        {
            case GeometryKind::MultiPoint: return type == GeometryKind::Point;
            case GeometryKind::MultiLineString: return type == GeometryKind::LineString;
            /// A polygon of one ring, which is what a function returns for a `Ring`.
            case GeometryKind::Ring: return type == GeometryKind::Polygon;
            case GeometryKind::Polygon: return type == GeometryKind::Ring;
            case GeometryKind::MultiPolygon: return type == GeometryKind::Polygon || type == GeometryKind::Ring;
            default: return false;
        }
    }
};

}

struct GeometryResultColumn::Impl
{
    std::optional<GeometryKind> kind;
    /// One builder, or the builders of the alternatives of `Geometry` by their discriminators.
    VectorWithMemoryTracking<GeometryColumnBuilder> builders;
    ColumnVariant::ColumnDiscriminators::MutablePtr discriminators;
    std::array<UInt8, geometry_kind_count> discriminator_of_kind{};

    void addToAlternative(GeometryKind type)
    {
        const size_t index = static_cast<size_t>(type);
        if (index >= geometry_kind_count)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A box is not a geometry data type");
        discriminators->insertValue(discriminator_of_kind[index]);
    }
};

GeometryResultColumn::GeometryResultColumn(std::optional<GeometryKind> kind)
    : impl(std::make_unique<Impl>())
{
    impl->kind = kind;
    if (kind)
    {
        impl->builders.emplace_back(*kind);
    }
    else
    {
        impl->discriminators = ColumnVariant::ColumnDiscriminators::create();
        impl->builders.reserve(geometry_kind_count);
        for (size_t discriminator = 0; discriminator < geometry_kind_count; ++discriminator)
        {
            impl->builders.emplace_back(geometry_variant_order[discriminator]);
            impl->discriminator_of_kind[static_cast<size_t>(geometry_variant_order[discriminator])] = static_cast<UInt8>(discriminator);
        }
    }
}

void GeometryFunctionDetail::checkIntegerArgumentIsInRange(const IColumn & column, size_t row)
{
    if (column.getDataType() == TypeIndex::UInt64)
        throw Exception(
            ErrorCodes::ARGUMENT_OUT_OF_BOUND,
            "The value {} of an integer argument is too large: the maximum is {}",
            column.getUInt(row),
            std::numeric_limits<Int64>::max());
}

GeometryResultColumn::~GeometryResultColumn() = default;

DataTypePtr GeometryResultColumn::getDataType(std::optional<GeometryKind> kind)
{
    return DataTypeFactory::instance().get(kind ? kindName(*kind) : "Geometry");
}

void GeometryResultColumn::addNull()
{
    if (impl->kind)
        impl->builders[0].addEmpty();
    else
        impl->discriminators->insertValue(ColumnVariant::NULL_DISCRIMINATOR);
}

void GeometryResultColumn::add(const Geo::Geometry & geometry)
{
    if (impl->kind)
    {
        impl->builders[0].add(geometry);
    }
    else
    {
        impl->addToAlternative(geometry.type);
        impl->builders[impl->discriminator_of_kind[static_cast<size_t>(geometry.type)]].add(geometry);
    }
}

void GeometryResultColumn::addPoint(const Geo::Point & point)
{
    if (impl->kind)
    {
        impl->builders[0].addPoint(point);
    }
    else
    {
        impl->addToAlternative(GeometryKind::Point);
        impl->builders[impl->discriminator_of_kind[static_cast<size_t>(GeometryKind::Point)]].addPoint(point);
    }
}

ColumnPtr GeometryResultColumn::finalize()
{
    if (impl->kind)
        return impl->builders[0].finalize();

    /// The alternatives of `Geometry` by their discriminators: the geometry data types, then `GeometryCollection`,
    /// which these functions do not return, so it has no rows.
    MutableColumns variants;
    variants.reserve(geometry_kind_count + 1);
    for (GeometryColumnBuilder & builder : impl->builders)
        variants.push_back(builder.finalize());
    variants.push_back(DataTypeFactory::instance().get(DataTypeGeometryCollectionName().getName())->createColumn());
    return ColumnVariant::create(std::move(impl->discriminators), std::move(variants));
}


namespace
{

/// Adds the string of a result to its column. The text of a geometry of tens of millions of points is gigabytes,
/// and its copy is a pass over them: a large string is copied in blocks, with a look at the query between them.
/// If the look throws, the column has bytes without a string of them: it is the column of a result that is not returned.
void insertStringWithInterrupt(ColumnString & column, const String & value)
{
    static constexpr size_t block_size = 1 << 20;
    if (value.size() <= block_size) [[likely]]
    {
        column.insertData(value.data(), value.size());
        Geo::checkInterruptAfterPass(value.size());
        return;
    }

    auto & chars = column.getChars();
    chars.reserve(chars.size() + value.size());
    for (size_t position = 0; position < value.size(); position += block_size)
    {
        const size_t size = std::min(block_size, value.size() - position);
        chars.insert(value.data() + position, value.data() + position + size);
        Geo::checkInterruptAfterPass(size);
    }
    column.getOffsets().push_back(chars.size());
}

/// The geometries of the arrays of the rows of an argument that is an array of geometries.
class GeometryArrayArgument
{
public:
    GeometryArrayArgument(
        const ColumnWithTypeAndName & argument, const GeometryFunctionOptions & options, size_t rows, const String & function_name)
    {
        ColumnPtr column = argument.column;
        if (const auto * column_const = typeid_cast<const ColumnConst *>(column.get()))
        {
            is_const = true;
            column = column_const->getDataColumnPtr();
        }
        holder = column;

        const auto & array = typeid_cast<const ColumnArray &>(*column);
        offsets = array.getOffsets();

        null_elements_as_empty = options.null_elements_as_empty;

        const auto & array_type = typeid_cast<const DataTypeArray &>(*argument.type);
        /// For a constant of an empty block the elements are not looked at, as for a geometry.
        elements.emplace(
            ColumnWithTypeAndName(array.getDataPtr(), array_type.getNestedType(), argument.name),
            options,
            is_const && rows == 0 ? 0 : array.getData().size(),
            function_name);
        if (is_const && rows == 0)
            converted_row = 0;
    }

    /// The views are valid until the next call for another row.
    std::span<const Geo::GeometryView> get(size_t row)
    {
        if (is_const)
            row = 0;
        if (row != converted_row)
            convert(row);
        return std::span<const Geo::GeometryView>(views.data(), size);
    }

    /// The largest absolute value of the coordinates of the array that the last call returned:
    /// see `GeometryArgument::getMagnitude`.
    [[nodiscard]] UInt64 getMagnitude() const { return magnitude; }

private:
    ColumnPtr holder;
    bool is_const = false;
    bool null_elements_as_empty = false;
    std::optional<IColumn::OffsetsView> offsets;
    std::optional<GeometryArgument> elements;

    /// The geometries of the row: an element is a view into memory that the next one reuses, so they are copied.
    size_t converted_row = no_row;
    size_t size = 0;
    UInt64 magnitude = 0;
    Geo::Vector<Geo::Geometry> copies;
    Geo::Vector<Geo::Vector<Geo::Part>> parts;
    Geo::Vector<Geo::GeometryView> views;

    void convert(size_t row)
    {
        const size_t begin = row == 0 ? 0 : (*offsets)[row - 1];
        const size_t end = (*offsets)[row];

        converted_row = no_row;
        if (copies.size() < end - begin)
        {
            copies.resize(end - begin);
            Geo::checkInterruptAfterPass(end - begin);
            parts.resize(end - begin);
            Geo::checkInterruptAfterPass(end - begin);
            views.resize(end - begin);
            Geo::checkInterruptAfterPass(end - begin);
        }

        size = 0;
        magnitude = 0;
        Geo::GeometryView view;
        for (size_t i = begin; i < end; ++i)
        {
            /// An array can have millions of geometries: an element is a step.
            Geo::checkInterrupt();
            if (elements->get(i, view))
            {
                copies[size].assign(view);
                magnitude = std::max(magnitude, elements->getMagnitude());
            }
            else if (null_elements_as_empty)
                copies[size].clear(GeometryKind::Point);
            else
                continue;
            views[size] = copies[size].view(parts[size]);
            ++size;
        }
        converted_row = row;
    }
};

/// `(geometry, Float64, String)`.
String describeOverload(const GeometryFunctionOverload & overload)
{
    String res = "(";
    for (size_t i = 0; i < overload.arguments.size(); ++i)
    {
        if (i != 0)
            res += ", ";
        switch (overload.arguments[i])
        {
            case GeometryFunctionArgument::Geometry: res += "geometry"; break;
            case GeometryFunctionArgument::GeometryArray: res += "Array(geometry)"; break;
            case GeometryFunctionArgument::Float64: res += "Float64"; break;
            case GeometryFunctionArgument::Int64: res += "Int64"; break;
            case GeometryFunctionArgument::UInt64: res += "UInt64"; break;
            case GeometryFunctionArgument::Bool: res += "Bool"; break;
            case GeometryFunctionArgument::String: res += "String"; break;
        }
    }
    res += ")";
    return res;
}

/// Multiplies the coordinates of a result by a power of two, on their way back from another unit. A coordinate that
/// does not fit into a number is an exception: the result reaches further than the numbers do.
void shiftResultPoints(std::span<Geo::Point> points, int shift, const String & function_name)
{
    bool fits = true;
    Geo::forEachIndexWithInterrupt(0, points.size(), [&](size_t i)
    {
        const Geo::Point shifted(std::scalbn(points[i].x, shift), std::scalbn(points[i].y, shift));
        fits &= !std::isinf(shifted.x) && !std::isinf(shifted.y);
        points[i] = shifted;
    });
    if (!fits)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The result of function {} has coordinates that are not finite", function_name);
}

/// The same for the values of the rows `[begin, end)` of a column of the result of a function that writes it itself:
/// every `Float64` of them is a coordinate or a length. A length that does not fit is infinite.
void shiftFloatsOfColumn(IColumn & column, size_t begin, size_t end, int shift)
{
    if (auto * tuple = typeid_cast<ColumnTuple *>(&column))
    {
        for (size_t i = 0; i < tuple->tupleSize(); ++i)
            shiftFloatsOfColumn(tuple->getColumn(i), begin, end, shift);
    }
    else if (auto * array = typeid_cast<ColumnArray *>(&column))
    {
        const auto & offsets = array->getOffsets();
        shiftFloatsOfColumn(array->getData(), begin == 0 ? 0 : offsets[begin - 1], end == 0 ? 0 : offsets[end - 1], shift);
    }
    else if (auto * nullable = typeid_cast<ColumnNullable *>(&column))
    {
        shiftFloatsOfColumn(nullable->getNestedColumn(), begin, end, shift);
    }
    else if (auto * numbers = typeid_cast<ColumnFloat64 *>(&column))
    {
        auto & data = numbers->getData();
        Geo::forEachIndexWithInterrupt(begin, end, [&](size_t i) { data[i] = std::scalbn(data[i], shift); });
    }
}

/** A row of a function with `GeometryFunctionScaling` in another unit of the coordinates: the geometries and
  * the numbers of the row are copied with the coordinates, the lengths and the areas multiplied by a power of two,
  * the function is called for the copies, and the result is multiplied back.
  *
  * It is for the rows whose coordinates are far from the middle of the range of the numbers, which real data
  * does not have: so nothing here is prepared for many such rows. The function gets a state of its own that knows
  * no constant argument, as a constant is another geometry in every unit.
  */
class ShiftedRow
{
public:
    ShiftedRow(const GeometryFunctionOverload & overload_, const GeometryFunctionOptions & options_, const String & function_name_)
        : overload(overload_), options(options_), function_name(function_name_), arity(overload_.arguments.size())
    {
        geometries.resize(arity);
        parts.resize(arity);
        views.resize(arity);
        array_copies.resize(arity);
        arrays.resize(arity);
        columns.resize(arity, nullptr);

        if (overload.create_state)
        {
            state = overload.create_state();
            no_constants.resize(arity, nullptr);
            GeometryFunctionBlock block;
            block.constant_geometries = no_constants;
            state->beginBlock(block);
        }
    }

    /// Returns false if the row has no result.
    bool invoke(GeometryFunctionRow & row, int shift)
    {
        const GeometryFunctionScaling & scaling = *options.scaling;

        holders.clear();
        for (size_t position = 0; position < arity; ++position)
        {
            switch (overload.arguments[position])
            {
                case GeometryFunctionArgument::Geometry:
                    copy(row.geometries[position], shift, geometries[position]);
                    views[position] = geometries[position].view(parts[position]);
                    break;
                case GeometryFunctionArgument::GeometryArray:
                    copyArray(row.geometry_arrays[position], shift, array_copies[position]);
                    arrays[position] = std::span<const Geo::GeometryView>(array_copies[position].views);
                    break;
                case GeometryFunctionArgument::Float64:
                {
                    const GeometryQuantity quantity
                        = position < scaling.arguments.size() ? scaling.arguments[position] : GeometryQuantity::Other;
                    if (quantity == GeometryQuantity::Other)
                    {
                        holders.push_back(row.columns[position]->cut(row.row, 1));
                    }
                    else
                    {
                        const Float64 value = row.columns[position]->getFloat64(row.row);
                        const int degree = quantity == GeometryQuantity::Area ? 2 : 1;
                        holders.push_back(ColumnFloat64::create(1, Geo::TopologyDetail::shiftLength(value, degree * shift)));
                    }
                    columns[position] = holders.back().get();
                    break;
                }
                case GeometryFunctionArgument::Int64:
                case GeometryFunctionArgument::UInt64:
                case GeometryFunctionArgument::Bool:
                case GeometryFunctionArgument::String:
                    holders.push_back(row.columns[position]->cut(row.row, 1));
                    columns[position] = holders.back().get();
                    break;
            }
        }

        const Geo::GeometryView * const row_geometries = row.geometries;
        const std::span<const Geo::GeometryView> * const row_arrays = row.geometry_arrays;
        const IColumn * const * const row_columns = row.columns;
        const size_t row_number = row.row;
        GeometryFunctionState * const row_state = row.state;

        row.geometries = views.data();
        row.geometry_arrays = arrays.data();
        row.columns = columns.data();
        row.row = 0;
        row.state = state.get();

        const size_t custom_rows = row.result_column ? row.result_column->size() : 0;
        const bool has_result = overload.invoke(row);

        row.geometries = row_geometries;
        row.geometry_arrays = row_arrays;
        row.columns = row_columns;
        row.row = row_number;
        row.state = row_state;

        if (!has_result)
            return false;

        switch (overload.result)
        {
            case GeometryFunctionResult::Geometry:
                shiftResultPoints(row.result_geometry->points, -shift, function_name);
                break;
            case GeometryFunctionResult::Point:
                shiftResultPoints(std::span<Geo::Point>(&row.result_point, 1), -shift, function_name);
                break;
            case GeometryFunctionResult::GeometryArray:
                for (Geo::Geometry & geometry : *row.result_geometries)
                {
                    Geo::checkInterrupt();
                    shiftResultPoints(geometry.points, -shift, function_name);
                }
                break;
            case GeometryFunctionResult::Float64:
                if (scaling.result == GeometryQuantity::Length)
                    row.result_float64 = std::scalbn(row.result_float64, -shift);
                else if (scaling.result == GeometryQuantity::Area)
                    row.result_float64 = std::scalbn(row.result_float64, -2 * shift);
                break;
            case GeometryFunctionResult::Custom:
                shiftFloatsOfColumn(*row.result_column, custom_rows, row.result_column->size(), -shift);
                break;
            case GeometryFunctionResult::Int64:
            case GeometryFunctionResult::UInt64:
            case GeometryFunctionResult::Bool:
            case GeometryFunctionResult::String:
                break;
        }
        return true;
    }

private:
    struct ArrayCopy
    {
        Geo::Vector<Geo::Geometry> geometries;
        Geo::Vector<Geo::Vector<Geo::Part>> parts;
        Geo::Vector<Geo::GeometryView> views;
    };

    const GeometryFunctionOverload & overload;
    const GeometryFunctionOptions & options;
    const String & function_name;
    const size_t arity;

    /// By the position of the argument.
    VectorWithMemoryTracking<Geo::Geometry> geometries;
    VectorWithMemoryTracking<Geo::Vector<Geo::Part>> parts;
    VectorWithMemoryTracking<Geo::GeometryView> views;
    VectorWithMemoryTracking<ArrayCopy> array_copies;
    VectorWithMemoryTracking<std::span<const Geo::GeometryView>> arrays;
    VectorWithMemoryTracking<const IColumn *> columns;
    Columns holders;

    Geo::Geometry buffer;
    std::unique_ptr<GeometryFunctionState> state;
    VectorWithMemoryTracking<const Geo::GeometryView *> no_constants;

    /// The rings were oriented by the sign of an area that is not a number for such coordinates:
    /// they are oriented again in the unit where it is.
    void copy(const Geo::GeometryView & source, int shift, Geo::Geometry & result)
    {
        result.assign(source);
        Geo::TopologyDetail::shiftPoints(result.points, shift);
        correctRings(result, buffer, options.correction);
    }

    void copyArray(std::span<const Geo::GeometryView> source, int shift, ArrayCopy & result)
    {
        /// The views refer to the geometries and to the lists of their parts, so these do not move below.
        if (result.geometries.size() < source.size())
        {
            result.geometries.resize(source.size());
            result.parts.resize(source.size());
        }
        result.views.clear();
        result.views.reserve(source.size());
        for (size_t i = 0; i < source.size(); ++i)
        {
            Geo::checkInterrupt();
            copy(source[i], shift, result.geometries[i]);
            result.views.push_back(result.geometries[i].view(result.parts[i]));
        }
    }
};

/// Whether a row of extreme magnitude is one that the function does not multiply the coordinates of:
/// see `GeometryFunctionScaling::multiplies_from` and `GeometryFunctionScaling::only_with_positive_length`.
bool isComputedAsItIs(
    const GeometryFunctionScaling & scaling,
    const GeometryFunctionOverload & overload,
    const VectorWithMemoryTracking<size_t> & geometry_positions,
    const VectorWithMemoryTracking<size_t> & array_positions,
    const VectorWithMemoryTracking<Geo::GeometryView> & views,
    const VectorWithMemoryTracking<std::span<const Geo::GeometryView>> & arrays,
    const VectorWithMemoryTracking<const IColumn *> & columns,
    size_t row)
{
    if (scaling.multiplies_from)
    {
        const Geo::Dimension from = *scaling.multiplies_from;
        auto is_multiplied = [&](size_t position) { return position < 8 && (scaling.multiplied_positions >> position) & 1; };

        bool is_below = true;
        for (size_t j = 0; is_below && j < geometry_positions.size(); ++j)
        {
            const size_t position = geometry_positions[j];
            is_below = !is_multiplied(position) || views[position].dimension < from;
        }
        for (size_t j = 0; is_below && j < array_positions.size(); ++j)
        {
            const size_t position = array_positions[j];
            if (!is_multiplied(position))
                continue;
            for (const Geo::GeometryView & element : arrays[position])
            {
                Geo::checkInterrupt();
                is_below = is_below && element.dimension < from;
            }
        }
        if (is_below)
            return true;
    }

    if (scaling.only_with_positive_length)
    {
        for (size_t position = 0; position < overload.arguments.size() && position < scaling.arguments.size(); ++position)
        {
            if (overload.arguments[position] == GeometryFunctionArgument::Float64
                && scaling.arguments[position] != GeometryQuantity::Other
                && columns[position]->getFloat64(row) > 0)
                return false;
        }
        return true;
    }

    return false;
}

class FunctionGeometryGeneric final : public IFunction
{
public:
    explicit FunctionGeometryGeneric(std::shared_ptr<const GeometryFunctionDefinition> definition_)
        : definition(std::move(definition_))
    {
    }

    [[nodiscard]] String getName() const override { return definition->name; }
    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

    [[nodiscard]] bool isDeterministic() const override { return definition->options.is_deterministic; }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return definition->options.is_deterministic; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    /// A function that is not deterministic returns a value of its own for every row.
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return definition->options.is_deterministic; }
    [[nodiscard]] bool canBeExecutedOnLowCardinalityDictionary() const override { return definition->options.is_deterministic; }

    /// The dictionary of a `LowCardinality` column always has the default value, and the default value of a `String`
    /// is an empty string, which is not a geometry: the function is given only the values that the rows have.
    [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return false; }

    /// NULLs are handled here: the result for a NULL argument is NULL of `Geometry`, which `Nullable` cannot hold,
    /// and a string of a NULL row must not be parsed. `Geometry` is a `Variant` that is handled here as well.
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForVariant() const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        return getResultType(resolve(arguments));
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        const Resolution resolution = resolve(arguments);
        const GeometryFunctionOverload & overload = *resolution.overload;
        const GeometryFunctionOptions & options = definition->options;
        const size_t arity = arguments.size();

        /// The NULL literal: every row is NULL (or has the value of a row without a result).
        if (resolution.has_null_literal)
            return result_type->createColumn()->cloneResized(input_rows_count);

        /// The functions of an expression are executed one after another for a block, and the query is not looked at
        /// between them. So a function looks at it before it starts: a chain of functions of a large geometry stops
        /// at the next function when the query is cancelled. The long loops of the kernel look at the query themselves.
        Geo::checkInterruptNow();

        /// The arguments.
        VectorWithMemoryTracking<std::unique_ptr<GeometryArgument>> geometry_arguments(arity);
        VectorWithMemoryTracking<std::unique_ptr<GeometryArrayArgument>> array_arguments(arity);
        VectorWithMemoryTracking<Geo::GeometryView> views(arity);
        VectorWithMemoryTracking<std::span<const Geo::GeometryView>> arrays(arity);
        VectorWithMemoryTracking<Int32> srids(arity, 0);
        VectorWithMemoryTracking<const IColumn *> columns(arity, nullptr);
        VectorWithMemoryTracking<std::optional<NullMapView>> null_maps(arity);
        VectorWithMemoryTracking<UInt8> masks(arity, GeometryKinds::Any);
        Columns holders;

        VectorWithMemoryTracking<size_t> geometry_positions;
        VectorWithMemoryTracking<size_t> array_positions;
        VectorWithMemoryTracking<size_t> nullable_positions;
        bool always_null = false;

        for (size_t position = 0; position < arity; ++position)
        {
            if (overload.arguments[position] == GeometryFunctionArgument::Geometry)
            {
                if (geometry_positions.size() < options.kinds.size())
                    masks[position] = options.kinds[geometry_positions.size()];
                geometry_positions.push_back(position);
                geometry_arguments[position] = std::make_unique<GeometryArgument>(arguments[position], options, input_rows_count, getName());
                continue;
            }

            if (overload.arguments[position] == GeometryFunctionArgument::GeometryArray)
            {
                array_positions.push_back(position);
                array_arguments[position] = std::make_unique<GeometryArrayArgument>(arguments[position], options, input_rows_count, getName());
                continue;
            }

            /// A number, a Bool or a String: the column is asked for the value of a row.
            ColumnPtr column = arguments[position].column;
            bool is_const = false;
            if (const auto * column_const = typeid_cast<const ColumnConst *>(column.get()))
            {
                is_const = true;
                column = column_const->getDataColumnPtr();
            }
            if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(column.get()))
            {
                holders.push_back(column);
                /// A column without a null map has no NULLs.
                const std::optional<NullMapView> null_map = column_nullable->tryGetNullMapData();
                column = column_nullable->getNestedColumnPtr();
                if (!is_const)
                {
                    if (null_map)
                    {
                        null_maps[position] = null_map;
                        nullable_positions.push_back(position);
                    }
                }
                else if (null_map && (*null_map)[0])
                {
                    always_null = true;
                }
            }
            if (is_const)
                column = ColumnConst::create(column, input_rows_count);
            holders.push_back(column);
            columns[position] = column.get();
        }

        /// The state of the function, which is told the arguments that are the same in every row.
        /// The views of the constants are valid until the end of the block: a constant argument is converted once.
        std::unique_ptr<GeometryFunctionState> state;
        VectorWithMemoryTracking<Geo::GeometryView> constant_views;
        VectorWithMemoryTracking<const Geo::GeometryView *> constant_geometries;
        if (overload.create_state && input_rows_count != 0)
        {
            state = takeState(overload);

            constant_views.resize(arity);
            constant_geometries.resize(arity, nullptr);
            for (const size_t position : geometry_positions)
            {
                if (isColumnConst(*arguments[position].column)
                    && geometry_arguments[position]->get(0, constant_views[position])
                    && (masks[position] & kindMask(constant_views[position].type)))
                    constant_geometries[position] = &constant_views[position];
            }

            GeometryFunctionBlock block;
            block.constant_geometries = constant_geometries;
            state->beginBlock(block);
        }

        /// A constant geometry is the same in every row: it is taken once, and the rows ask only for the other ones.
        /// If it is NULL or of a type that the function does not work with, no row has a result.
        UInt64 constant_magnitude = 0;
        VectorWithMemoryTracking<size_t> varying_geometry_positions;
        varying_geometry_positions.reserve(geometry_positions.size());
        for (const size_t position : geometry_positions)
        {
            if (input_rows_count == 0 || !isColumnConst(*arguments[position].column))
            {
                varying_geometry_positions.push_back(position);
                continue;
            }
            if (always_null)
                continue;
            if (!geometry_arguments[position]->get(0, views[position]) || !(masks[position] & kindMask(views[position].type)))
                always_null = true;
            srids[position] = geometry_arguments[position]->getSRID();
            constant_magnitude = std::max(constant_magnitude, geometry_arguments[position]->getMagnitude());
        }

        /// The result.
        const GeometryFunctionResult result_kind = overload.result;
        const bool nullable = result_type->isNullable();

        std::optional<GeometryResultColumn> geometry_column;
        MutableColumnPtr result_column;
        ColumnUInt8::MutablePtr null_map_column;
        ColumnArray::ColumnOffsets::MutablePtr array_offsets;

        ColumnFloat64::Container * float64_data = nullptr;
        ColumnInt64::Container * int64_data = nullptr;
        ColumnUInt64::Container * uint64_data = nullptr;
        ColumnUInt8::Container * bool_data = nullptr;
        ColumnString * string_column = nullptr;

        switch (result_kind)
        {
            case GeometryFunctionResult::Geometry:
                geometry_column.emplace(getResultGeometryKind(resolution));
                break;
            case GeometryFunctionResult::Point:
                geometry_column.emplace(resolution.nullable ? std::optional<GeometryKind>() : GeometryKind::Point);
                break;
            case GeometryFunctionResult::GeometryArray:
                geometry_column.emplace(options.result_kind);
                array_offsets = ColumnArray::ColumnOffsets::create();
                array_offsets->reserve(input_rows_count);
                break;
            case GeometryFunctionResult::Float64:
            {
                auto column = ColumnFloat64::create();
                float64_data = &column->getData();
                float64_data->reserve(input_rows_count);
                result_column = std::move(column);
                break;
            }
            case GeometryFunctionResult::Int64:
            {
                auto column = ColumnInt64::create();
                int64_data = &column->getData();
                int64_data->reserve(input_rows_count);
                result_column = std::move(column);
                break;
            }
            case GeometryFunctionResult::UInt64:
            {
                auto column = ColumnUInt64::create();
                uint64_data = &column->getData();
                uint64_data->reserve(input_rows_count);
                result_column = std::move(column);
                break;
            }
            case GeometryFunctionResult::Bool:
            {
                auto column = ColumnUInt8::create();
                bool_data = &column->getData();
                bool_data->reserve(input_rows_count);
                result_column = std::move(column);
                break;
            }
            case GeometryFunctionResult::String:
            {
                auto column = ColumnString::create();
                string_column = column.get();
                result_column = std::move(column);
                break;
            }
            case GeometryFunctionResult::Custom:
                result_column = removeNullable(result_type)->createColumn();
                break;
        }

        if (nullable)
        {
            null_map_column = ColumnUInt8::create();
            null_map_column->reserve(input_rows_count);
        }

        Geo::Geometry result_geometry;
        Geo::Vector<Geo::Geometry> result_geometries;
        String result_string;

        GeometryFunctionRow row;
        row.geometries = views.data();
        row.srids = srids.data();
        row.geometry_arrays = arrays.data();
        row.columns = columns.data();
        row.result_geometry = &result_geometry;
        row.result_geometries = &result_geometries;
        row.result_string = &result_string;
        row.result_column = result_column.get();
        row.state = state.get();

        /// The value of a number for a row without a result, where the result cannot be NULL.
        const Float64 no_float64 = nullable ? 0 : std::numeric_limits<Float64>::quiet_NaN();

        /// The steps of the work that are not given to `Geo::checkInterrupt` yet: a row is a step,
        /// and a geometry of many parts is as many steps.
        size_t pending_steps = 0;

        /// See `GeometryFunctionScaling`.
        const bool has_scaling = options.scaling.has_value();
        std::optional<ShiftedRow> shifted_row;

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            bool has_result = !always_null;
            UInt64 magnitude = constant_magnitude;

            for (const size_t position : nullable_positions)
                has_result &= !(*null_maps[position])[i];

            for (size_t j = 0; has_result && j < varying_geometry_positions.size(); ++j)
            {
                const size_t position = varying_geometry_positions[j];
                has_result = geometry_arguments[position]->get(i, views[position])
                    && (masks[position] & kindMask(views[position].type));
                srids[position] = geometry_arguments[position]->getSRID();
                magnitude = std::max(magnitude, geometry_arguments[position]->getMagnitude());
                pending_steps += views[position].parts.size();
            }

            ++pending_steps;
            if (pending_steps >= 1024)
            {
                Geo::checkInterrupt(pending_steps);
                pending_steps = 0;
            }

            if (has_result)
            {
                for (const size_t position : array_positions)
                {
                    arrays[position] = array_arguments[position]->get(i);
                    magnitude = std::max(magnitude, array_arguments[position]->getMagnitude());
                }

                row.row = i;
                if (result_kind == GeometryFunctionResult::GeometryArray)
                    result_geometries.clear();
                else if (result_kind == GeometryFunctionResult::String)
                    result_string.clear();

                int shift = 0;
                if (has_scaling && !isOfUsualMagnitude(magnitude)) [[unlikely]]
                {
                    if (!isComputedAsItIs(*options.scaling, overload, geometry_positions, array_positions, views, arrays, columns, i))
                        shift = Geo::TopologyDetail::extremeShiftOfTwo(std::bit_cast<Float64>(magnitude));
                }

                if (shift == 0) [[likely]]
                {
                    has_result = overload.invoke(row);
                }
                else
                {
                    if (!shifted_row)
                        shifted_row.emplace(overload, options, definition->name);
                    has_result = shifted_row->invoke(row, shift);
                }
            }

            switch (result_kind)
            {
                case GeometryFunctionResult::Geometry:
                    if (has_result)
                        geometry_column->add(result_geometry);
                    else
                        geometry_column->addNull();
                    break;
                case GeometryFunctionResult::Point:
                    if (has_result)
                        geometry_column->addPoint(row.result_point);
                    else
                        geometry_column->addNull();
                    break;
                case GeometryFunctionResult::GeometryArray:
                    if (has_result)
                    {
                        /// The points or the segments of a long line are as many geometries as the line has points.
                        for (const Geo::Geometry & geometry : result_geometries)
                        {
                            geometry_column->add(geometry);
                            Geo::checkInterrupt();
                        }
                    }
                    array_offsets->insertValue((i == 0 ? 0 : array_offsets->getData().back()) + (has_result ? result_geometries.size() : 0));
                    break;
                case GeometryFunctionResult::Float64:
                    float64_data->push_back(has_result ? row.result_float64 : no_float64);
                    break;
                case GeometryFunctionResult::Int64:
                    int64_data->push_back(has_result ? row.result_int64 : 0);
                    break;
                case GeometryFunctionResult::UInt64:
                    uint64_data->push_back(has_result ? row.result_uint64 : 0);
                    break;
                case GeometryFunctionResult::Bool:
                    bool_data->push_back(has_result && row.result_bool);
                    break;
                case GeometryFunctionResult::String:
                    if (has_result)
                        insertStringWithInterrupt(*string_column, result_string);
                    else
                        string_column->insertDefault();
                    break;
                case GeometryFunctionResult::Custom:
                    if (!has_result)
                        result_column->insertDefault();
                    if (result_column->size() != i + 1)
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Function {} must add one value to its result for a row", getName());
                    break;
            }

            if (nullable)
                null_map_column->getData().push_back(!has_result);
        }

        /// After an exception the state is not used again: what it holds may be half-done.
        if (state)
            returnState(overload, std::move(state));

        switch (result_kind)
        {
            case GeometryFunctionResult::Geometry:
            case GeometryFunctionResult::Point:
                return geometry_column->finalize();
            case GeometryFunctionResult::GeometryArray:
                return ColumnArray::create(geometry_column->finalize(), std::move(array_offsets));
            default:
                break;
        }

        if (nullable)
            return ColumnNullable::create(std::move(result_column), std::move(null_map_column));
        return result_column;
    }

private:
    std::shared_ptr<const GeometryFunctionDefinition> definition;

    /// The states that are not in use now. A thread takes one for a block and puts it back, so there are as many
    /// states as there are threads that call the function at the same time.
    mutable std::mutex states_mutex;
    mutable VectorWithMemoryTracking<std::pair<const GeometryFunctionOverload *, std::unique_ptr<GeometryFunctionState>>> states;

    [[nodiscard]] std::unique_ptr<GeometryFunctionState> takeState(const GeometryFunctionOverload & overload) const
    {
        {
            std::lock_guard lock(states_mutex);
            for (size_t i = states.size(); i > 0; --i)
            {
                if (states[i - 1].first == &overload)
                {
                    std::unique_ptr<GeometryFunctionState> state = std::move(states[i - 1].second);
                    states.erase(states.begin() + static_cast<std::ptrdiff_t>(i - 1));
                    return state;
                }
            }
        }
        return overload.create_state();
    }

    void returnState(const GeometryFunctionOverload & overload, std::unique_ptr<GeometryFunctionState> state) const
    {
        std::lock_guard lock(states_mutex);
        states.emplace_back(&overload, std::move(state));
    }

    /// The function that takes the arguments, and what follows from their types.
    struct Resolution
    {
        const GeometryFunctionOverload * overload = nullptr;
        /// A row can be NULL or hold a geometry of a type that is not known from the query.
        bool nullable = false;
        /// An argument is the NULL literal.
        bool has_null_literal = false;
        /// The types of the geometry arguments, in their order, that are known from the query.
        std::array<std::optional<GeometryKind>, 4> geometry_kinds;
    };

    [[nodiscard]] Resolution resolve(const ColumnsWithTypeAndName & arguments) const
    {
        const GeometryFunctionOptions & options = definition->options;

        /// No function of this family takes a collection of geometries of different types.
        for (const ColumnWithTypeAndName & argument : arguments)
            if (isGeometryCollection(removeNullable(argument.type)))
                throwGeometryCollectionIsNotSupported(getName());

        bool arity_matches = false;
        /// A geometry of a type that an overload does not take, to say it in the message.
        size_t wrong_kind_position = no_row;
        UInt8 wrong_kind_mask = 0;
        /// An argument whose type does not say what the geometry is (or what the geometries of the array are),
        /// and what it can be, to say it in the message as well.
        size_t ambiguous_position = no_row;
        bool ambiguous_elements = false;
        String ambiguity;

        for (const GeometryFunctionOverload & overload : definition->overloads)
        {
            if (overload.arguments.size() != arguments.size())
                continue;
            arity_matches = true;

            Resolution res;
            res.overload = &overload;

            bool matches = true;
            size_t geometry_index = 0;
            for (size_t position = 0; matches && position < arguments.size(); ++position)
            {
                const DataTypePtr & type = arguments[position].type;
                const GeometryFunctionArgument expected = overload.arguments[position];

                const size_t index = geometry_index;
                if (expected == GeometryFunctionArgument::Geometry)
                    ++geometry_index;

                if (type->onlyNull())
                {
                    res.nullable = true;
                    res.has_null_literal = true;
                    continue;
                }

                if (type->isNullable())
                    res.nullable = true;
                const DataTypePtr nested = removeNullable(type);

                switch (expected)
                {
                    case GeometryFunctionArgument::Geometry:
                    {
                        const auto geometry_type = GeometryArgument::classify(type);
                        if (!geometry_type)
                        {
                            matches = false;
                            if (ambiguous_position == no_row)
                            {
                                ambiguity = GeometryArgument::describeAmbiguity(type);
                                if (!ambiguity.empty())
                                    ambiguous_position = position;
                            }
                        }
                        else if (!geometry_type->kind)
                        {
                            res.nullable = true;
                        }
                        else if (index < options.kinds.size() && !(options.kinds[index] & kindMask(*geometry_type->kind)))
                        {
                            matches = false;
                            wrong_kind_position = position;
                            wrong_kind_mask = options.kinds[index];
                        }
                        else if (index < res.geometry_kinds.size())
                        {
                            res.geometry_kinds[index] = geometry_type->kind;
                        }
                        break;
                    }
                    case GeometryFunctionArgument::GeometryArray:
                    {
                        /// A geometry data type is an array with a name: it is one geometry, not an array of them.
                        const auto * array = typeid_cast<const DataTypeArray *>(type.get());
                        matches = array && !type->hasCustomName() && GeometryArgument::classify(array->getNestedType());
                        if (!matches && array && !type->hasCustomName() && ambiguous_position == no_row)
                        {
                            ambiguity = GeometryArgument::describeAmbiguity(array->getNestedType());
                            if (!ambiguity.empty())
                            {
                                ambiguous_position = position;
                                ambiguous_elements = true;
                            }
                        }
                        break;
                    }
                    case GeometryFunctionArgument::Float64:
                        matches = isNativeNumber(nested);
                        break;
                    case GeometryFunctionArgument::Int64:
                        matches = isNativeInteger(nested);
                        break;
                    case GeometryFunctionArgument::UInt64:
                        matches = isNativeUInt(nested);
                        break;
                    case GeometryFunctionArgument::Bool:
                        matches = isUInt8(nested);
                        break;
                    case GeometryFunctionArgument::String:
                        matches = isString(nested);
                        break;
                }
            }

            if (matches)
                return res;
        }

        if (ambiguous_position != no_row)
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "The argument {} of function {} has the type {}, {} can be {}: cast {} to one of these data types",
                ambiguous_position + 1,
                getName(),
                arguments[ambiguous_position].type->getName(),
                ambiguous_elements ? "whose elements" : "which",
                ambiguity,
                ambiguous_elements ? "them" : "it");

        if (wrong_kind_position != no_row)
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "The argument {} of function {} must be {}, got {}",
                wrong_kind_position + 1,
                getName(),
                describeKinds(wrong_kind_mask),
                arguments[wrong_kind_position].type->getName());

        String taken;
        for (const GeometryFunctionOverload & overload : definition->overloads)
        {
            if (!taken.empty())
                taken += ", ";
            taken += describeOverload(overload);
        }

        String given = "(";
        for (size_t i = 0; i < arguments.size(); ++i)
        {
            if (i != 0)
                given += ", ";
            given += arguments[i].type->getName();
        }
        given += ")";

        throw Exception(
            arity_matches ? ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT : ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Function {} does not take the arguments {}. It takes {}, where a geometry is a value of a geometry data type, "
            "of Geometry, or a String with WKT or WKB",
            getName(),
            given,
            taken);
    }

    /// The type of the geometries of the result column: nothing if it is `Geometry`.
    [[nodiscard]] std::optional<GeometryKind> getResultGeometryKind(const Resolution & resolution) const
    {
        const GeometryFunctionOptions & options = definition->options;
        if (resolution.nullable)
            return {};
        if (!options.result_kind_of_overloads.empty())
        {
            const size_t index = resolution.overload - definition->overloads.data();
            if (index >= options.result_kind_of_overloads.size())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Function {} does not say the type of the result of every overload", getName());
            return options.result_kind_of_overloads[index];
        }
        if (options.result_kind)
            return options.result_kind;
        if (options.result_kind_of_argument && *options.result_kind_of_argument < resolution.geometry_kinds.size())
            return resolution.geometry_kinds[*options.result_kind_of_argument];
        return {};
    }

    [[nodiscard]] DataTypePtr getResultType(const Resolution & resolution) const
    {
        const GeometryFunctionOptions & options = definition->options;

        auto scalar = [&](DataTypePtr type) -> DataTypePtr
        {
            if (resolution.nullable && type->canBeInsideNullable())
                return make_intrusive<DataTypeNullable>(type);
            return type;
        };

        switch (resolution.overload->result)
        {
            case GeometryFunctionResult::Geometry:
                return GeometryResultColumn::getDataType(getResultGeometryKind(resolution));
            case GeometryFunctionResult::Point:
                return GeometryResultColumn::getDataType(resolution.nullable ? std::optional<GeometryKind>() : GeometryKind::Point);
            case GeometryFunctionResult::GeometryArray:
                return make_intrusive<DataTypeArray>(GeometryResultColumn::getDataType(options.result_kind));
            case GeometryFunctionResult::Float64:
                return scalar(make_intrusive<DataTypeFloat64>());
            case GeometryFunctionResult::Int64:
                return scalar(make_intrusive<DataTypeInt64>());
            case GeometryFunctionResult::UInt64:
                return scalar(make_intrusive<DataTypeUInt64>());
            case GeometryFunctionResult::Bool:
                return scalar(make_intrusive<DataTypeUInt8>());
            case GeometryFunctionResult::String:
                return scalar(make_intrusive<DataTypeString>());
            case GeometryFunctionResult::Custom:
                if (!options.custom_result_type)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Function {} does not say the type of its result", getName());
                return scalar(options.custom_result_type());
        }
        UNREACHABLE();
    }
};

}

bool isGeometryText(const DataTypePtr & type)
{
    return isString(removeNullable(type));
}

ColumnPtr parseGeometryColumn(const ColumnWithTypeAndName & argument, size_t rows, const String & function_name)
{
    GeometryFunctionOptions options;
    options.correction = RingCorrection::None;
    options.check_finite = false;
    options.empty_string_is_null = true;

    GeometryArgument geometries(argument, options, rows, function_name);
    GeometryResultColumn result{std::optional<GeometryKind>()};

    Geo::GeometryView view;
    Geo::Geometry geometry;
    for (size_t i = 0; i < rows; ++i)
    {
        if (geometries.get(i, view))
        {
            geometry.assign(view);
            result.add(geometry);
        }
        else
        {
            result.addNull();
        }
    }
    return result.finalize();
}

void registerGeometryFunction(FunctionFactory & factory, GeometryFunctionDefinition definition, FunctionDocumentation documentation)
{
    if (definition.options.scaling && !definition.options.check_finite)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Function {} with `scaling` must check that the coordinates are finite", definition.name);

    auto shared_definition = std::make_shared<const GeometryFunctionDefinition>(std::move(definition));
    const String name = shared_definition->name;
    factory.registerFunction(
        name,
        [shared_definition](ContextPtr) -> FunctionPtr { return std::make_shared<FunctionGeometryGeneric>(shared_definition); },
        std::move(documentation));
}

void registerPostGISAliases(FunctionFactory & factory, const String & name, std::initializer_list<const char *> aliases)
{
    for (const char * alias : aliases)
        factory.registerAlias(alias, name, FunctionFactory::Case::Insensitive);
}

FunctionDocumentation geometryFunctionDocumentation(
    FunctionDocumentation::Description description,
    FunctionDocumentation::Syntax syntax,
    FunctionDocumentation::Arguments arguments,
    FunctionDocumentation::ReturnedValue returned_value,
    FunctionDocumentation::Examples examples,
    const char * source)
{
    FunctionDocumentation documentation{
        std::move(description),
        std::move(syntax),
        std::move(arguments),
        {},
        std::move(returned_value),
        std::move(examples),
        {27, 1},
        FunctionDocumentation::Category::GeoPostGIS};
    documentation.source = source;
    return documentation;
}

}
