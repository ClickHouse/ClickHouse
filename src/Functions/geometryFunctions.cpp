#include <Functions/geometryFunctions.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/Geometry/Collections.h>
#include <Common/Geometry/Formats.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/Measures.h>
#include <Common/Geometry/TopologyOverlay.h>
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
    extern const int NOT_IMPLEMENTED;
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

/// The collections of the rows of a column of `GeometryCollection`: an array of a `Variant` of the geometry data types
/// that a member can be. The members of all rows are numbered in a row.
class CollectionColumn
{
public:
    CollectionColumn(const IColumn & column, RingCorrection correction_)
        : correction(correction_)
    {
        const auto & array = typeid_cast<const ColumnArray &>(column);
        offsets = array.getOffsets();
        members = &typeid_cast<const ColumnVariant &>(array.getData());
        if (members->getNumVariants() != by_type.size())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Unexpected number of types of members of a geometry collection: {}", members->getNumVariants());
    }

    [[nodiscard]] size_t memberBegin(size_t row) const { return row == 0 ? 0 : (*offsets)[row - 1]; }
    [[nodiscard]] size_t memberEnd(size_t row) const { return (*offsets)[row]; }

    /// The view is valid until the next call for a member of the same type.
    Geo::GeometryView get(size_t member)
    {
        const auto discriminator = members->globalDiscriminatorAt(member);
        /// The element type of the array allows NULL, but it is not a geometry.
        if (discriminator == ColumnVariant::NULL_DISCRIMINATOR)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A member of a geometry collection is NULL, which is not a geometry");

        auto & geometries = by_type[discriminator];
        if (!geometries)
        {
            /// The members of a type are a column of their own: it is prepared when the first of them is met.
            const ColumnPtr & column = members->getVariantPtrByGlobalDiscriminator(discriminator);
            geometries = std::make_unique<ColumnGeometries>(
                column, geometry_collection_member_kinds[discriminator], correction, column->size(),
                /* check_finite= */ false, /* skip_empty_rings_= */ true);
        }
        return geometries->get(members->offsetAt(member));
    }

private:
    RingCorrection correction;
    std::optional<IColumn::OffsetsView> offsets;
    const ColumnVariant * members = nullptr;
    std::array<std::unique_ptr<ColumnGeometries>, GEOMETRY_COLLECTION_NUM_MEMBER_TYPES> by_type;
};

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

    if (isGeometryCollection(nested))
    {
        res.is_collection = true;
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
    /// The alternatives that are `GeometryCollection`.
    VectorWithMemoryTracking<UInt8> alternative_is_collection;
    String function_name;

    /// A column of `GeometryCollection`: the argument, or the alternative of a `Variant` (prepared when the first row
    /// of the alternative is met).
    std::unique_ptr<CollectionColumn> collections;
    bool is_collection_column = false;

    /// The members of the collection of the last row that is one. A member of a column is a view into memory that
    /// the next member of its type reuses, so the members of a column are copied; the members of a string are
    /// the geometries of `parsed`.
    Geo::Vector<Geo::Geometry> member_copies;
    Geo::Vector<Geo::Vector<Geo::Part>> member_parts;
    Geo::Vector<Geo::GeometryView> member_views;
    size_t member_count = 0;
    /// The row of the argument whose collection, of a column, the members are.
    size_t collection_row = no_row;

    /// The geometry of the last row that is not a collection.
    Geo::GeometryView current_view;

    /// What a row is.
    enum class Fetched : UInt8
    {
        Null,
        /// One geometry: `current_view`.
        Geometry,
        /// A collection: `member_views`.
        Collection,
    };

    Fetched fetch(size_t row);
    Fetched parse(const ColumnString & strings_column, size_t string_row, size_t row);
    void fetchCollection(size_t column_row, size_t row);
    void reserveMembers(size_t count);

    /// Strings: the column of a `String` argument, or of the row of a `Variant` that is a `String`.
    const ColumnString * strings = nullptr;
    /// Whether the geometry that the last call returned was parsed from a string.
    bool last_is_parsed = false;
    Geo::GeometryOrCollection parsed;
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
    else if (type->is_collection)
    {
        state.collections = std::make_unique<CollectionColumn>(*state.column, state.correction);
        state.is_collection_column = true;
    }
    else
    {
        state.geometries.emplace(
            state.column, *type->kind, state.correction, state.column->size(), /* check_finite= */ false, /* skip_empty_rings_= */ true);
    }
}

GeometryArgument::~GeometryArgument() = default;

void GeometryArgument::Impl::reserveMembers(size_t count)
{
    if (member_views.size() >= count)
        return;
    member_copies.resize(count);
    Geo::checkInterruptAfterPass(count);
    member_parts.resize(count);
    Geo::checkInterruptAfterPass(count);
    member_views.resize(count);
    Geo::checkInterruptAfterPass(count);
}

/// The geometry of the row `row` of the argument from the string `string_row` of `column`.
GeometryArgument::Impl::Fetched GeometryArgument::Impl::parse(const ColumnString & strings_column, size_t string_row, size_t row)
{
    if (empty_string_is_null && strings_column.getDataAt(string_row).empty())
        return Fetched::Null;

    if (row != parsed_row)
    {
        parsed_row = no_row;
        readGeometryFromString(strings_column.getDataAt(string_row), parsed, &parsed_srid);

        /// The geometry of a text of hundreds of megabytes is gone through a few times more. Every pass is
        /// linear and has no look at the query in its loop, so the query is looked at between the passes.
        if (!parsed.is_collection)
        {
            Geo::Geometry & geometry = parsed.geometry;
            const size_t parsed_size = geometry.points.size() + geometry.part_ends.size() + geometry.polygon_ends.size();
            Geo::checkInterruptAfterPass(parsed_size);
            magnitude = prepareParsedGeometry(geometry, buffer, correction, check_finite);
            Geo::checkInterruptAfterPass(parsed_size);
            parsed_view = geometry.view(parsed_parts);
            Geo::checkInterruptAfterPass(parsed_size);
        }
        else
        {
            /// The views of the members of a collection of a column are overwritten.
            collection_row = no_row;
            reserveMembers(parsed.size);
            magnitude = 0;
            for (size_t i = 0; i < parsed.size; ++i)
            {
                Geo::Geometry & member = parsed.members[i];
                const size_t member_size = member.points.size() + member.part_ends.size() + member.polygon_ends.size();
                /// A member is a step as well: a collection can be millions of empty points.
                Geo::checkInterruptAfterPass(member_size + 1);
                magnitude = std::max(magnitude, prepareParsedGeometry(member, buffer, correction, check_finite));
                Geo::checkInterruptAfterPass(member_size);
                member_views[i] = member.view(member_parts[i]);
                Geo::checkInterruptAfterPass(member_size);
            }
            member_count = parsed.size;
        }
        parsed_row = row;
    }

    last_is_parsed = true;
    if (parsed.is_collection)
        return Fetched::Collection;
    current_view = parsed_view;
    return Fetched::Geometry;
}

/// The members of the collection of the row `column_row` of `collections`, which is the row `row` of the argument.
void GeometryArgument::Impl::fetchCollection(size_t column_row, size_t row)
{
    /// A constant is converted once.
    if (row == collection_row)
        return;

    collection_row = no_row;
    /// The views of the members of a collection of a string are overwritten.
    parsed_row = no_row;

    const size_t begin = collections->memberBegin(column_row);
    const size_t end = collections->memberEnd(column_row);
    reserveMembers(end - begin);

    magnitude = 0;
    for (size_t i = begin; i < end; ++i)
    {
        /// A collection can have millions of members: a member is a step.
        Geo::checkInterrupt();
        Geo::Geometry & member = member_copies[i - begin];
        member.assign(collections->get(i));
        /// The rings are corrected by the column already.
        magnitude = std::max(magnitude, prepareParsedGeometry(member, buffer, RingCorrection::None, check_finite));
        member_views[i - begin] = member.view(member_parts[i - begin]);
    }
    member_count = end - begin;
    collection_row = row;
}

GeometryArgument::Impl::Fetched GeometryArgument::Impl::fetch(size_t row)
{
    if (is_const)
        row = 0;
    last_is_parsed = false;
    if (null_map && (*null_map)[row])
        return Fetched::Null;

    if (strings)
        return parse(*strings, row, row);

    if (variant)
    {
        const auto discriminator = variant->globalDiscriminatorAt(row);
        if (discriminator == ColumnVariant::NULL_DISCRIMINATOR)
            return Fetched::Null;
        if (discriminator >= alternatives.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown type of geometry {}", static_cast<UInt32>(discriminator));

        if (const ColumnString * strings_of_alternative = alternative_strings[discriminator])
            return parse(*strings_of_alternative, variant->offsetAt(row), row);

        if (alternative_is_collection[discriminator])
        {
            if (!collections)
                collections = std::make_unique<CollectionColumn>(variant->getVariantByGlobalDiscriminator(discriminator), correction);
            fetchCollection(variant->offsetAt(row), row);
            return Fetched::Collection;
        }

        auto & alternative = alternatives[discriminator];
        if (!alternative)
        {
            /// An alternative is a column of its own with only the rows of this alternative:
            /// its geometries are prepared when the first row of the alternative is met.
            const GeometryKind kind = *alternative_kinds[discriminator];
            const ColumnPtr & column_of_alternative = variant->getVariantPtrByGlobalDiscriminator(discriminator);
            alternative = std::make_unique<ColumnGeometries>(
                column_of_alternative, kind, correction, column_of_alternative->size(),
                /* check_finite= */ false, /* skip_empty_rings_= */ true);
        }
        current_view = alternative->get(variant->offsetAt(row));
    }
    else if (is_collection_column)
    {
        fetchCollection(row, row);
        return Fetched::Collection;
    }
    else
    {
        current_view = geometries->get(row);
    }

    if (current_view.type == GeometryKind::Point)
    {
        const Geo::Point & point = current_view.parts[0].data[0];
        if (isNaNPoint(point))
        {
            current_view.parts = std::span<const Geo::Part>(&empty_part, 1);
            magnitude = 0;
        }
        else if (check_finite)
        {
            magnitude = std::max(magnitudeOfCoordinate(point.x), magnitudeOfCoordinate(point.y));
            if (magnitude >= infinity_bits)
                throwNotFinite();
        }
    }
    else if (check_finite && row != checked_row)
    {
        UInt64 largest_x = 0;
        UInt64 largest_y = 0;
        for (const Geo::Part & part : current_view.parts)
        {
            for (size_t i = 0; i < part.size; ++i)
            {
                largest_x = std::max(largest_x, magnitudeOfCoordinate(part.data[i].x));
                largest_y = std::max(largest_y, magnitudeOfCoordinate(part.data[i].y));
            }
        }
        magnitude = std::max(largest_x, largest_y);
        if (magnitude >= infinity_bits)
            throwNotFinite();
        checked_row = row;
    }
    return Fetched::Geometry;
}

bool GeometryArgument::get(size_t row, Geo::GeometryView & view)
{
    switch (impl->fetch(row))
    {
        case Impl::Fetched::Null:
            return false;
        case Impl::Fetched::Geometry:
            view = impl->current_view;
            return true;
        case Impl::Fetched::Collection:
            throwGeometryCollectionIsNotSupported(impl->function_name);
    }
    UNREACHABLE();
}

bool GeometryArgument::getMembers(size_t row, Geo::CollectionView & collection)
{
    switch (impl->fetch(row))
    {
        case Impl::Fetched::Null:
            return false;
        case Impl::Fetched::Geometry:
            collection.members = std::span<const Geo::GeometryView>(&impl->current_view, 1);
            collection.is_collection = false;
            return true;
        case Impl::Fetched::Collection:
            collection.members = std::span<const Geo::GeometryView>(impl->member_views.data(), impl->member_count);
            collection.is_collection = true;
            return true;
    }
    UNREACHABLE();
}


Int32 GeometryArgument::getSRID() const
{
    return impl->last_is_parsed ? impl->parsed_srid : 0;
}

UInt64 GeometryArgument::getMagnitude() const
{
    return impl->magnitude;
}


void readGeometryFromString(std::string_view data, Geo::GeometryOrCollection & result, Int32 * srid)
{
    /// WKB starts with the byte order: 0 or 1. Neither the hexadecimal form of it nor these bytes
    /// can start a text: it starts with the name of a type or with `SRID`.
    if (!data.empty() && (data[0] == '\0' || data[0] == '\1'))
        Geo::readGeometryWKB(data, result, srid);
    else if (data.size() >= 2 && data[0] == '0' && (data[1] == '0' || data[1] == '1'))
        Geo::readGeometryHexWKB(data, result, srid);
    else
        Geo::readGeometryWKT(data, result, srid);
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

    /// The alternative of collections of a column of `Geometry`: the builders of the members by their discriminators
    /// in the collection. It is made when the first collection is added.
    struct Collections
    {
        VectorWithMemoryTracking<GeometryColumnBuilder> builders;
        ColumnVariant::ColumnDiscriminators::MutablePtr discriminators = ColumnVariant::ColumnDiscriminators::create();
        ColumnArray::ColumnOffsets::MutablePtr offsets = ColumnArray::ColumnOffsets::create();
        size_t member_count = 0;
    };
    std::optional<Collections> collections;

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

void GeometryResultColumn::addCollection(std::span<const Geo::Geometry> members)
{
    if (impl->kind)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A geometry collection cannot be in a column of the type {}", kindName(*impl->kind));

    if (!impl->collections)
    {
        impl->collections.emplace();
        impl->collections->builders.reserve(geometry_collection_member_kinds.size());
        for (const GeometryKind kind : geometry_collection_member_kinds)
            impl->collections->builders.emplace_back(kind);
    }
    Impl::Collections & collections = *impl->collections;

    impl->discriminators->insertValue(static_cast<ColumnVariant::Discriminator>(GeometryDiscriminator::GeometryCollection));
    for (const Geo::Geometry & member : members)
    {
        /// A collection can have millions of members: a member is a step.
        Geo::checkInterrupt();

        GeometryCollectionMemberDiscriminator discriminator = GeometryCollectionMemberDiscriminator::Point;
        switch (member.type)
        {
            case GeometryKind::Point: discriminator = GeometryCollectionMemberDiscriminator::Point; break;
            case GeometryKind::MultiPoint: discriminator = GeometryCollectionMemberDiscriminator::MultiPoint; break;
            case GeometryKind::LineString: discriminator = GeometryCollectionMemberDiscriminator::LineString; break;
            case GeometryKind::MultiLineString: discriminator = GeometryCollectionMemberDiscriminator::MultiLineString; break;
            /// A ring is not a member of a collection: it is the polygon of this ring there.
            case GeometryKind::Ring:
            case GeometryKind::Polygon: discriminator = GeometryCollectionMemberDiscriminator::Polygon; break;
            case GeometryKind::MultiPolygon: discriminator = GeometryCollectionMemberDiscriminator::MultiPolygon; break;
            case GeometryKind::Box: throw Exception(ErrorCodes::LOGICAL_ERROR, "A box is not a geometry data type");
        }
        collections.discriminators->insertValue(static_cast<ColumnVariant::Discriminator>(discriminator));
        collections.builders[static_cast<size_t>(discriminator)].add(member);
    }
    collections.member_count += members.size();
    collections.offsets->insertValue(collections.member_count);
}

ColumnPtr GeometryResultColumn::finalize()
{
    if (impl->kind)
        return impl->builders[0].finalize();

    /// The alternatives of `Geometry` by their discriminators: the geometry data types, then `GeometryCollection`.
    MutableColumns variants;
    variants.reserve(geometry_kind_count + 1);
    for (GeometryColumnBuilder & builder : impl->builders)
        variants.push_back(builder.finalize());
    if (impl->collections)
    {
        MutableColumns members;
        members.reserve(impl->collections->builders.size());
        for (GeometryColumnBuilder & builder : impl->collections->builders)
            members.push_back(builder.finalize());
        variants.push_back(ColumnArray::create(
            ColumnVariant::create(std::move(impl->collections->discriminators), std::move(members)),
            std::move(impl->collections->offsets)));
    }
    else
    {
        variants.push_back(DataTypeFactory::instance().get(DataTypeGeometryCollectionName().getName())->createColumn());
    }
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
        collections_as_members = options.collections_in_arrays_as_members;
        collections_as_one = options.collections_in_arrays_as_one;
        name_of_function = function_name;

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
    bool collections_as_members = false;
    std::optional<GeometryCollectionPolicy> collections_as_one;
    String name_of_function;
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
        Geo::CollectionView collection;
        for (size_t i = begin; i < end; ++i)
        {
            /// An array can have millions of geometries: an element is a step.
            Geo::checkInterrupt();
            if (collections_as_members)
            {
                if (elements->getMembers(i, collection))
                {
                    for (const Geo::GeometryView & member : collection.members)
                    {
                        Geo::checkInterrupt();
                        addCopy().assign(member);
                    }
                    magnitude = std::max(magnitude, elements->getMagnitude());
                }
                else if (null_elements_as_empty)
                    addCopy().clear(GeometryKind::Point);
                continue;
            }

            if (collections_as_one)
            {
                if (!elements->getMembers(i, collection))
                {
                    if (null_elements_as_empty)
                        addCopy().clear(GeometryKind::Point);
                    continue;
                }

                Geo::Geometry & copy = addCopy();
                if (!collection.is_collection)
                    copy.assign(collection.members[0]);
                else if (*collections_as_one == GeometryCollectionPolicy::Highest)
                    Geo::membersOfHighestDimension(collection.members, copy);
                else
                {
                    if (!Geo::haveOneDimension(collection.members))
                        throw Exception(
                            ErrorCodes::NOT_IMPLEMENTED,
                            "Function {} is not implemented for a geometry collection whose members are of different "
                            "dimensions (points, lines and areas)",
                            name_of_function);
                    Geo::membersOfOneDimension(collection.members, copy);
                }
                magnitude = std::max(magnitude, elements->getMagnitude());
                continue;
            }

            if (elements->get(i, view))
            {
                addCopy().assign(view);
                magnitude = std::max(magnitude, elements->getMagnitude());
            }
            else if (null_elements_as_empty)
                addCopy().clear(GeometryKind::Point);
        }

        for (size_t i = 0; i < size; ++i)
        {
            Geo::checkInterrupt();
            views[i] = copies[i].view(parts[i]);
        }
        converted_row = row;
    }

    /// The next geometry of the row, to be filled. With the members of collections there can be more of them
    /// than the array has elements.
    Geo::Geometry & addCopy()
    {
        if (size == copies.size())
        {
            Geo::growIfFullWithInterrupt(copies);
            copies.emplace_back();
            Geo::growIfFullWithInterrupt(parts);
            parts.emplace_back();
            Geo::growIfFullWithInterrupt(views);
            views.emplace_back();
        }
        Geo::Geometry & copy = copies[size];
        ++size;
        return copy;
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
        collections.resize(arity);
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

        /// A function that takes a collection itself and multiplies coordinates only from some dimension
        /// (`multiplies_from`) copies the members below it, or compares them with each other: they are given
        /// as they are, and the geometries of the result that are below the dimension, which are made of them,
        /// are left as they are. So a point of a collection is returned with the coordinates it has, as a point is.
        bool has_members_apart = false;

        holders.clear();
        for (size_t position = 0; position < arity; ++position)
        {
            switch (overload.arguments[position])
            {
                case GeometryFunctionArgument::Geometry:
                    if ((overload.collection_positions >> position) & 1)
                    {
                        const bool is_apart = row.collections[position].is_collection && scaling.multiplies_from && position < 8
                            && ((scaling.multiplied_positions >> position) & 1);
                        has_members_apart |= is_apart;
                        copyArray(
                            row.collections[position].members, shift, array_copies[position],
                            is_apart ? scaling.multiplies_from : std::nullopt);
                        collections[position] = Geo::CollectionView{
                            std::span<const Geo::GeometryView>(array_copies[position].views), row.collections[position].is_collection};
                    }
                    else
                    {
                        copy(row.geometries[position], shift, geometries[position]);
                        views[position] = geometries[position].view(parts[position]);
                    }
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
        const Geo::CollectionView * const row_collections = row.collections;
        const std::span<const Geo::GeometryView> * const row_arrays = row.geometry_arrays;
        const IColumn * const * const row_columns = row.columns;
        const size_t row_number = row.row;
        GeometryFunctionState * const row_state = row.state;

        row.geometries = views.data();
        row.collections = collections.data();
        row.geometry_arrays = arrays.data();
        row.columns = columns.data();
        row.row = 0;
        row.state = state.get();

        const size_t custom_rows = row.result_column ? row.result_column->size() : 0;
        const bool has_result = overload.invoke(row);

        row.geometries = row_geometries;
        row.collections = row_collections;
        row.geometry_arrays = row_arrays;
        row.columns = row_columns;
        row.row = row_number;
        row.state = row_state;

        if (!has_result)
            return false;

        switch (overload.result)
        {
            case GeometryFunctionResult::Geometry:
                if (!overload.returns_collection)
                {
                    shiftResultPoints(row.result_geometry->points, -shift, function_name);
                }
                else if (!row.result_collection->is_collection)
                {
                    shiftResultPoints(row.result_collection->geometry.points, -shift, function_name);
                }
                else
                {
                    for (Geo::Geometry & member : row.result_collection->collection())
                    {
                        Geo::checkInterrupt();
                        if (has_members_apart && Geo::dimensionOf(member.type) < *scaling.multiplies_from)
                            continue;
                        shiftResultPoints(member.points, -shift, function_name);
                    }
                }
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
    /// The members of an argument that is taken as a collection are copied as the elements of an array are.
    VectorWithMemoryTracking<Geo::CollectionView> collections;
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

    /// The geometries below the dimension `as_it_is_below`, if it is given, are not moved to the other unit.
    void copyArray(
        std::span<const Geo::GeometryView> source, int shift, ArrayCopy & result, std::optional<Geo::Dimension> as_it_is_below = {})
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
            copy(source[i], as_it_is_below && source[i].dimension < *as_it_is_below ? 0 : shift, result.geometries[i]);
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
    const VectorWithMemoryTracking<Geo::CollectionView> & collections,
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
            if (!is_multiplied(position))
                continue;
            /// A geometry that is not a collection is its only member.
            for (const Geo::GeometryView & member : collections[position].members)
            {
                Geo::checkInterrupt();
                is_below = is_below && member.dimension < from;
            }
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
        VectorWithMemoryTracking<Geo::CollectionView> collections(arity);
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
                /// A constant that is a collection is not what a state prepares: it is told nothing about it.
                Geo::CollectionView constant;
                if (isColumnConst(*arguments[position].column)
                    && geometry_arguments[position]->getMembers(0, constant)
                    && !constant.is_collection
                    && (masks[position] & kindMask(constant.members[0].type)))
                {
                    constant_views[position] = constant.members[0];
                    constant_geometries[position] = &constant_views[position];
                }
            }

            GeometryFunctionBlock block;
            block.constant_geometries = constant_geometries;
            state->beginBlock(block);
        }

        /// The geometry of a row of the argument at a position, as one geometry (`views`) and as a collection
        /// (`collections`, where a geometry that is not a collection is the only member). Returns false if the row
        /// has no result because of it: it is NULL or of a type that the function does not work with.
        /// What the function does with a collection is decided when all the arguments of the row are known.
        bool has_collections = false;
        auto fetch_geometry = [&](size_t position, size_t row_number)
        {
            Geo::CollectionView & collection = collections[position];
            if (!geometry_arguments[position]->getMembers(row_number, collection))
                return false;
            if (collection.is_collection)
            {
                has_collections = true;
                return true;
            }
            views[position] = collection.members[0];
            collection.members = std::span<const Geo::GeometryView>(&views[position], 1);
            return (masks[position] & kindMask(views[position].type)) != 0;
        };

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
            if (!fetch_geometry(position, 0))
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
        Geo::GeometryOrCollection result_collection;
        Geo::Vector<Geo::Geometry> result_geometries;
        String result_string;

        GeometryFunctionRow row;
        row.geometries = views.data();
        row.collections = collections.data();
        row.srids = srids.data();
        row.geometry_arrays = arrays.data();
        row.columns = columns.data();
        row.result_geometry = &result_geometry;
        row.result_collection = &result_collection;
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

        /// The geometry of a constant argument that is a collection stays one in every row.
        const bool has_constant_collections = has_collections;
        /// The geometries of one call of the function in a row of extreme magnitude that has a collection.
        VectorWithMemoryTracking<Geo::CollectionView> collections_of_call;
        /// The arguments of a row that are collections where the function takes one geometry.
        VectorWithMemoryTracking<size_t> expanded_positions;
        VectorWithMemoryTracking<size_t> member_indices;
        /// By the position of the argument: the members of a collection as one geometry.
        VectorWithMemoryTracking<Geo::Geometry> merged_members;
        /// For the functions that are called for the combinations of the members of collections: the members
        /// by the number of the argument among the ones that are collections, and, by the position of an argument,
        /// the points and the lines of a large collection as one geometry each.
        VectorWithMemoryTracking<std::span<const Geo::GeometryView>> fold_members;
        VectorWithMemoryTracking<Geo::MembersWithMergedPointsAndLines> merged_for_pairs;
        VectorWithMemoryTracking<Geo::Vector<Geo::Part>> merged_parts;
        /// The arrays that a function returns for the members of a collection, put together.
        Geo::Vector<Geo::Geometry> concatenated_geometries;
        Geo::Vector<Geo::Vector<Geo::Part>> union_parts;
        Geo::Vector<Geo::GeometryView> union_views;

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            bool has_result = !always_null;
            UInt64 magnitude = constant_magnitude;
            has_collections = has_constant_collections;
            /// The result of the row is in `result_collection`.
            bool is_result_in_collection = overload.returns_collection;

            for (const size_t position : nullable_positions)
                has_result &= !(*null_maps[position])[i];

            for (size_t j = 0; has_result && j < varying_geometry_positions.size(); ++j)
            {
                const size_t position = varying_geometry_positions[j];
                has_result = fetch_geometry(position, i);
                srids[position] = geometry_arguments[position]->getSRID();
                magnitude = std::max(magnitude, geometry_arguments[position]->getMagnitude());
                pending_steps += collections[position].is_collection ? collections[position].members.size() : views[position].parts.size();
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

                /// With a collection in the row the function can be called for every member, or for a geometry that is made
                /// of some of the members: then every call is in the unit of its own geometries, so that a member
                /// is computed as the same geometry alone is, whatever the other members are.
                int shift = 0;
                bool is_shift_of_call = false;
                if (has_scaling && !isOfUsualMagnitude(magnitude)) [[unlikely]]
                {
                    is_shift_of_call = has_collections;
                    if (!is_shift_of_call
                        && !isComputedAsItIs(*options.scaling, overload, geometry_positions, array_positions, collections, arrays, columns, i))
                        shift = Geo::TopologyDetail::extremeShiftOfTwo(std::bit_cast<Float64>(magnitude));
                }

                /// The geometries of a call are the members of an argument that the function takes as a collection,
                /// and the geometry that is in `views` for another one.
                auto shift_of_call = [&]
                {
                    if (options.scaling->collections_as_they_are)
                        return 0;

                    collections_of_call.resize(collections.size());
                    Float64 largest = 0;
                    for (const size_t position : geometry_positions)
                    {
                        collections_of_call[position] = ((overload.collection_positions >> position) & 1)
                            ? collections[position]
                            : Geo::CollectionView{std::span<const Geo::GeometryView>(&views[position], 1), false};
                        for (const Geo::GeometryView & member : collections_of_call[position].members)
                        {
                            Geo::checkInterrupt();
                            largest = std::max(largest, Geo::TopologyDetail::magnitudeOf(member));
                        }
                    }
                    for (const size_t position : array_positions)
                    {
                        for (const Geo::GeometryView & element : arrays[position])
                        {
                            Geo::checkInterrupt();
                            largest = std::max(largest, Geo::TopologyDetail::magnitudeOf(element));
                        }
                    }

                    if (isOfUsualMagnitude(std::bit_cast<UInt64>(largest))
                        || isComputedAsItIs(
                            *options.scaling, overload, geometry_positions, array_positions, collections_of_call, arrays, columns, i))
                        return 0;
                    return Geo::TopologyDetail::extremeShiftOfTwo(largest);
                };

                /// Calls the function for the geometries that are in `views` and `collections` now.
                auto invoke = [&]
                {
                    const int shift_now = is_shift_of_call ? shift_of_call() : shift;
                    if (shift_now == 0) [[likely]]
                        return overload.invoke(row);
                    if (!shifted_row)
                        shifted_row.emplace(overload, options, definition->name);
                    return shifted_row->invoke(row, shift_now);
                };

                /// What the function does with the arguments of the row that are collections where it takes one geometry.
                /// The members of an argument with the policy `Points` or `Highest` become one geometry here;
                /// the other ones are in `expanded_positions`, and they have one policy.
                expanded_positions.clear();
                GeometryCollectionPolicy policy = GeometryCollectionPolicy::Reject;
                bool is_merged_empty = false;
                if (has_collections) [[unlikely]]
                {
                    for (size_t j = 0; j < geometry_positions.size(); ++j)
                    {
                        const size_t position = geometry_positions[j];
                        if (!collections[position].is_collection || ((overload.collection_positions >> position) & 1))
                            continue;

                        const GeometryCollectionPolicy policy_of_argument
                            = j < options.collections_of_argument.size() && options.collections_of_argument[j]
                                ? *options.collections_of_argument[j]
                                : options.collections;

                        if (policy_of_argument == GeometryCollectionPolicy::Points || policy_of_argument == GeometryCollectionPolicy::Highest
                            || policy_of_argument == GeometryCollectionPolicy::Merged || policy_of_argument == GeometryCollectionPolicy::Lines
                            || policy_of_argument == GeometryCollectionPolicy::LinesAndPoints)
                        {
                            if (policy_of_argument == GeometryCollectionPolicy::Merged
                                && !Geo::haveOneDimension(collections[position].members))
                                throw Exception(
                                    ErrorCodes::NOT_IMPLEMENTED,
                                    "Function {} is not implemented for a geometry collection whose members are of different "
                                    "dimensions (points, lines and areas)",
                                    getName());

                            if (merged_members.empty())
                            {
                                merged_members.resize(arity);
                                merged_parts.resize(arity);
                            }
                            if (policy_of_argument == GeometryCollectionPolicy::Points)
                                Geo::pointsOfMembers(collections[position].members, merged_members[position]);
                            else if (policy_of_argument == GeometryCollectionPolicy::Lines)
                                Geo::linesOfMembers(collections[position].members, false, merged_members[position]);
                            else if (policy_of_argument == GeometryCollectionPolicy::LinesAndPoints)
                                Geo::linesOfMembers(collections[position].members, true, merged_members[position]);
                            else if (policy_of_argument == GeometryCollectionPolicy::Merged)
                                Geo::membersOfOneDimension(collections[position].members, merged_members[position]);
                            else
                                Geo::membersOfHighestDimension(collections[position].members, merged_members[position]);
                            views[position] = merged_members[position].view(merged_parts[position]);
                            is_merged_empty = is_merged_empty || merged_members[position].empty();
                            has_result = has_result && (masks[position] & kindMask(views[position].type));
                            continue;
                        }

                        if (!expanded_positions.empty() && policy_of_argument != policy)
                            throw Exception(
                                ErrorCodes::LOGICAL_ERROR, "Function {} has different policies for its arguments that are collections", getName());
                        policy = policy_of_argument;
                        expanded_positions.push_back(position);
                    }
                }

                if (!has_result)
                {
                    /// A geometry that is made of the members of a collection is of a type that the function does not work with.
                }
                else if (expanded_positions.empty()) [[likely]]
                {
                    has_result = invoke();
                    /// The result for a collection without points, if it is nothing, is the collection without members,
                    /// as PostGIS returns it.
                    if (has_result && is_merged_empty && options.returns_empty_collection_as_it_is
                        && result_kind == GeometryFunctionResult::Geometry && !overload.returns_collection && result_geometry.empty())
                    {
                        result_collection.startCollection();
                        is_result_in_collection = true;
                    }
                }
                else if (policy == GeometryCollectionPolicy::Reject)
                {
                    throwGeometryCollectionIsNotSupported(getName());
                }
                else if (policy == GeometryCollectionPolicy::Null)
                {
                    has_result = false;
                }
                else if (policy == GeometryCollectionPolicy::Same)
                {
                    if (result_kind != GeometryFunctionResult::Geometry || overload.returns_collection || expanded_positions.size() != 1)
                        throwGeometryCollectionIsNotSupported(getName());

                    result_collection.startCollection();
                    is_result_in_collection = true;
                    for (const Geo::GeometryView & member : collections[expanded_positions[0]].members)
                    {
                        Geo::checkInterrupt();
                        result_collection.addMember(member.type).assign(member);
                    }
                }
                else if (policy == GeometryCollectionPolicy::Concat)
                {
                    /// The arrays of the members, one after another.
                    if (result_kind != GeometryFunctionResult::GeometryArray || expanded_positions.size() != 1)
                        throwGeometryCollectionIsNotSupported(getName());

                    const size_t position = expanded_positions[0];
                    size_t concatenated_size = 0;
                    for (const Geo::GeometryView & member : collections[position].members)
                    {
                        Geo::checkInterrupt();
                        if (!(masks[position] & kindMask(member.type)))
                            continue;
                        views[position] = member;
                        result_geometries.clear();
                        if (!invoke())
                            continue;
                        if (concatenated_geometries.size() < concatenated_size + result_geometries.size())
                            concatenated_geometries.resize(concatenated_size + result_geometries.size());
                        for (Geo::Geometry & geometry : result_geometries)
                        {
                            Geo::checkInterrupt();
                            std::swap(concatenated_geometries[concatenated_size], geometry);
                            ++concatenated_size;
                        }
                    }
                    result_geometries.resize(concatenated_size);
                    for (size_t k = 0; k < concatenated_size; ++k)
                    {
                        Geo::checkInterrupt();
                        std::swap(result_geometries[k], concatenated_geometries[k]);
                    }
                }
                else if (policy == GeometryCollectionPolicy::Each)
                {
                    /// The members of the result are the results for the members.
                    if (result_kind != GeometryFunctionResult::Geometry || overload.returns_collection || expanded_positions.size() != 1)
                        throwGeometryCollectionIsNotSupported(getName());

                    const size_t position = expanded_positions[0];
                    result_collection.startCollection();
                    is_result_in_collection = true;
                    for (const Geo::GeometryView & member : collections[position].members)
                    {
                        Geo::checkInterrupt();
                        if (!(masks[position] & kindMask(member.type)))
                            continue;
                        views[position] = member;
                        /// A member that has become nothing is left out, and an empty member stays, as in PostGIS.
                        if (invoke() && (!result_geometry.empty() || Geo::isEmpty(member)))
                            std::swap(result_collection.addMember(result_geometry.type), result_geometry);
                    }
                }
                else if (policy == GeometryCollectionPolicy::UnionOfEach)
                {
                    /// The union of the results for the members.
                    if (result_kind != GeometryFunctionResult::Geometry || overload.returns_collection || expanded_positions.size() != 1)
                        throwGeometryCollectionIsNotSupported(getName());

                    const size_t position = expanded_positions[0];
                    size_t count = 0;
                    for (const Geo::GeometryView & member : collections[position].members)
                    {
                        Geo::checkInterrupt();
                        if (!(masks[position] & kindMask(member.type)))
                            continue;
                        views[position] = member;
                        if (!invoke() || result_geometry.empty())
                            continue;
                        if (count == concatenated_geometries.size())
                        {
                            Geo::growIfFullWithInterrupt(concatenated_geometries);
                            concatenated_geometries.emplace_back();
                        }
                        std::swap(concatenated_geometries[count], result_geometry);
                        ++count;
                    }

                    if (count == 0)
                    {
                        result_geometry.clear(GeometryKind::Polygon);
                    }
                    else
                    {
                        if (union_parts.size() < count)
                        {
                            union_parts.resize(count);
                            Geo::checkInterruptAfterPass(count);
                        }
                        union_views.clear();
                        for (size_t k = 0; k < count; ++k)
                        {
                            Geo::checkInterrupt();
                            Geo::pushBackWithInterrupt(union_views, concatenated_geometries[k].view(union_parts[k]));
                        }
                        Geo::unionAll(std::span<const Geo::GeometryView>(union_views.data(), union_views.size()), result_geometry);
                    }
                }
                else
                {
                    /// The function is called for every combination of the members of the collections.
                    const bool is_number = result_kind == GeometryFunctionResult::Float64
                        || result_kind == GeometryFunctionResult::Int64 || result_kind == GeometryFunctionResult::UInt64;
                    const bool is_of_all = policy == GeometryCollectionPolicy::All || policy == GeometryCollectionPolicy::AllOfSome;
                    const bool fits = result_kind == GeometryFunctionResult::Bool
                        ? (is_of_all || policy == GeometryCollectionPolicy::Any)
                        : (is_number && !is_of_all && policy != GeometryCollectionPolicy::Any);
                    if (!fits)
                        throw Exception(
                            ErrorCodes::LOGICAL_ERROR, "Function {} cannot combine its results for the members of a collection", getName());

                    /// A function of two geometries with these policies is one whose result for a union of geometries
                    /// follows from its results for the geometries (the distance, an intersection). A collection can have
                    /// thousands of points, and every combination of the members of two collections is a call:
                    /// the points and the lines of a collection are taken as one geometry each, which also gives
                    /// the result of the multi-geometry of them in every bit. A function of one geometry is called
                    /// for the members as they are: whether a geometry is simple is not what its lines are together.
                    /// The collection of a constant argument stays as it is for the next rows: the members that
                    /// the function is called for are kept apart.
                    fold_members.clear();
                    for (const size_t position : expanded_positions)
                        fold_members.push_back(collections[position].members);

                    if (geometry_positions.size() > 1 && policy != GeometryCollectionPolicy::Sum && policy != GeometryCollectionPolicy::Max)
                    {
                        if (merged_for_pairs.empty())
                            merged_for_pairs.resize(arity);
                        for (size_t k = 0; k < expanded_positions.size(); ++k)
                        {
                            if (fold_members[k].size() > 1)
                                fold_members[k] = merged_for_pairs[expanded_positions[k]].assign(fold_members[k]);
                        }
                    }

                    bool has_members = true;
                    for (const std::span<const Geo::GeometryView> & members : fold_members)
                        has_members = has_members && !members.empty();

                    Float64 total_float64 = 0;
                    Int64 total_int64 = 0;
                    UInt64 total_uint64 = 0;
                    bool total_bool = is_of_all;
                    bool has_any = false;

                    member_indices.assign(expanded_positions.size(), 0);
                    bool is_done = !has_members;
                    while (!is_done)
                    {
                        Geo::checkInterrupt();
                        bool is_taken = true;
                        for (size_t k = 0; k < expanded_positions.size(); ++k)
                        {
                            const size_t position = expanded_positions[k];
                            const Geo::GeometryView & member = fold_members[k][member_indices[k]];
                            is_taken = is_taken && (masks[position] & kindMask(member.type));
                            if (policy == GeometryCollectionPolicy::AllOfSome)
                                is_taken = is_taken && !Geo::isEmpty(member);
                            views[position] = member;
                        }

                        if (is_taken && invoke())
                        {
                            const bool is_first = !has_any;
                            has_any = true;
                            switch (policy)
                            {
                                case GeometryCollectionPolicy::Sum:
                                    total_float64 += row.result_float64;
                                    total_int64 += row.result_int64;
                                    total_uint64 += row.result_uint64;
                                    break;
                                case GeometryCollectionPolicy::Min:
                                    total_float64 = is_first ? row.result_float64 : std::min(total_float64, row.result_float64);
                                    total_int64 = is_first ? row.result_int64 : std::min(total_int64, row.result_int64);
                                    total_uint64 = is_first ? row.result_uint64 : std::min(total_uint64, row.result_uint64);
                                    break;
                                case GeometryCollectionPolicy::Max:
                                    total_float64 = is_first ? row.result_float64 : std::max(total_float64, row.result_float64);
                                    total_int64 = is_first ? row.result_int64 : std::max(total_int64, row.result_int64);
                                    total_uint64 = is_first ? row.result_uint64 : std::max(total_uint64, row.result_uint64);
                                    break;
                                case GeometryCollectionPolicy::All:
                                case GeometryCollectionPolicy::AllOfSome:
                                    total_bool = total_bool && row.result_bool;
                                    is_done = !total_bool;
                                    break;
                                case GeometryCollectionPolicy::Any:
                                    total_bool = total_bool || row.result_bool;
                                    is_done = total_bool;
                                    break;
                                case GeometryCollectionPolicy::Reject:
                                case GeometryCollectionPolicy::Null:
                                case GeometryCollectionPolicy::Same:
                                case GeometryCollectionPolicy::Each:
                                case GeometryCollectionPolicy::Concat:
                                case GeometryCollectionPolicy::UnionOfEach:
                                case GeometryCollectionPolicy::Points:
                                case GeometryCollectionPolicy::Highest:
                                case GeometryCollectionPolicy::Lines:
                                case GeometryCollectionPolicy::LinesAndPoints:
                                case GeometryCollectionPolicy::Merged:
                                    break;
                            }
                        }

                        /// The next combination.
                        size_t k = 0;
                        for (; k < expanded_positions.size(); ++k)
                        {
                            ++member_indices[k];
                            if (member_indices[k] < fold_members[k].size())
                                break;
                            member_indices[k] = 0;
                        }
                        if (k == expanded_positions.size())
                            is_done = true;
                    }

                    row.result_float64 = total_float64;
                    row.result_int64 = total_int64;
                    row.result_uint64 = total_uint64;
                    row.result_bool = total_bool && (policy != GeometryCollectionPolicy::AllOfSome || has_any);
                    has_result = has_any || (policy != GeometryCollectionPolicy::Min && policy != GeometryCollectionPolicy::Max);
                }
            }

            switch (result_kind)
            {
                case GeometryFunctionResult::Geometry:
                    if (!has_result)
                        geometry_column->addNull();
                    else if (!is_result_in_collection)
                        geometry_column->add(result_geometry);
                    else if (result_collection.is_collection)
                        geometry_column->addCollection(result_collection.collection());
                    else
                        geometry_column->add(result_collection.geometry);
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


        bool arity_matches = false;
        /// A geometry of a type that an overload does not take, to say it in the message.
        size_t wrong_kind_position = no_row;
        UInt8 wrong_kind_mask = 0;
        /// An argument whose type does not say what the geometry is (or what the geometries of the array are),
        /// and what it can be, to say it in the message as well.
        size_t ambiguous_position = no_row;
        bool ambiguous_elements = false;
        String ambiguity;
        /// An argument of the type `GeometryCollection` that an overload does not work with.
        bool is_collection_rejected = false;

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
                        else if (geometry_type->is_collection
                            && !((overload.collection_positions >> position) & 1)
                            && (index < options.collections_of_argument.size() && options.collections_of_argument[index]
                                    ? *options.collections_of_argument[index]
                                    : options.collections)
                                == GeometryCollectionPolicy::Reject)
                        {
                            /// Every row is a collection, and the function does not work with them.
                            matches = false;
                            is_collection_rejected = true;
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

        if (is_collection_rejected)
            throwGeometryCollectionIsNotSupported(getName());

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
        /// A function whose result can be a collection returns `Geometry`, which holds one.
        if (resolution.nullable || (resolution.overload->returns_collection && !options.returns_collection_only_for_collections))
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

    Geo::CollectionView collection;
    Geo::Geometry geometry;
    Geo::GeometryOrCollection members;
    for (size_t i = 0; i < rows; ++i)
    {
        if (!geometries.getMembers(i, collection))
        {
            result.addNull();
        }
        else if (!collection.is_collection)
        {
            geometry.assign(collection.members[0]);
            result.add(geometry);
        }
        else
        {
            members.startCollection();
            for (const Geo::GeometryView & member : collection.members)
            {
                Geo::checkInterrupt();
                members.addMember(member.type).assign(member);
            }
            result.addCollection(members.collection());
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
