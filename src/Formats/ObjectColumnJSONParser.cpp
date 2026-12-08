#include <Formats/ObjectColumnJSONParser.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnVector.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/DataTypesCache.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromStringWithMemoryTracking.h>
#include <IO/WriteHelpers.h>
#include <Common/DateLUT.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/digits10.h>
#include <Common/intExp.h>

#include <algorithm>
#include <cmath>

#include <zmij.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

bool isBoolType(const IDataType & type)
{
    const auto * custom_name = type.getCustomName();
    return custom_name && (custom_name->getName() == "Bool" || isSimpleAggregateFunctionOfBool(type));
}

/// What `strncasecmp` returns for keys of the same size, which is how simdjson compares them case-insensitively.
bool equalsCaseInsensitive(std::string_view left, std::string_view right)
{
    if (left.size() != right.size())
        return false;
    for (size_t i = 0; i != left.size(); ++i)
    {
        char l = left[i];
        char r = right[i];
        if (l >= 'A' && l <= 'Z')
            l = static_cast<char>(l - 'A' + 'a');
        if (r >= 'A' && r <= 'Z')
            r = static_cast<char>(r - 'A' + 'a');
        if (l != r)
            return false;
        if (l == 0)
            return true;
    }
    return true;
}

template <typename UInt>
size_t bitWidth(UInt x)
{
    size_t width = 0;
    for (int step = static_cast<int>(sizeof(UInt) * 4); step != 0; step /= 2)
    {
        if (x >> step)
        {
            x >>= step;
            width += step;
        }
    }
    return width + (x != 0);
}

/// The `double` nearest to `significand * 10^exponent`, with ties to even: what the precise parser
/// reads from the text of this decimal number, computed without the text. The magnitudes of
/// `Float32` and of decimals are far from the overflow and the subnormal numbers of `double`.
template <typename Significand>
double decimalToDouble(const Significand & significand, int exponent, bool negative)
{
    static constexpr double exact_powers_of_ten[] = {
        1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11,
        1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22};

    double result = 0;
    if (significand < (Significand(1) << 53) && exponent >= -22 && exponent <= 22)
    {
        /// Both operands are exact, and one IEEE operation rounds correctly.
        auto value = static_cast<double>(static_cast<UInt64>(significand));
        result = exponent < 0 ? value / exact_powers_of_ten[-exponent] : value * exact_powers_of_ten[exponent];
    }
    else
    {
        constexpr int max_exponent = static_cast<int>(
            std::is_same_v<Significand, UInt256> ? DecimalUtils::max_precision<Decimal256> : DecimalUtils::max_precision<Decimal512>);
        if (exponent < -max_exponent || exponent > max_exponent)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected decimal exponent {}", exponent);

        using Wide = wide::integer<sizeof(Significand) * 16, unsigned>;
        Wide power_of_ten = 1;
        for (int i = 0; i < std::abs(exponent); ++i)
            power_of_ten *= 10;
        /// `significand` is not zero: zero has 0 bits and takes the branch above.
        Wide numerator = significand;
        Wide denominator = 1;
        if (exponent < 0)
            denominator = power_of_ten;
        else
            numerator *= power_of_ten;

        /// Scale the quotient by `2^shift` to 55 or 56 bits: 53 for the result, and the rest to round it.
        int shift = 55 - (static_cast<int>(bitWidth(numerator)) - static_cast<int>(bitWidth(denominator)));
        if (shift >= 0)
            numerator <<= shift;
        else
            denominator <<= -shift;
        Wide quotient = numerator / denominator;
        bool inexact = quotient * denominator != numerator;

        int extra_bits = static_cast<int>(bitWidth(quotient)) - 53;
        UInt64 mantissa = static_cast<UInt64>(quotient >> extra_bits);
        UInt64 rest = static_cast<UInt64>(quotient) & ((UInt64(1) << extra_bits) - 1);
        UInt64 half = UInt64(1) << (extra_bits - 1);
        if (rest > half || (rest == half && (inexact || (mantissa & 1))))
            ++mantissa;
        result = std::ldexp(static_cast<double>(mantissa), extra_bits - shift);
    }
    return negative ? -result : result;
}

/// A number the way the default parser reads its shortest text: the nearest `double`.
template <typename T>
double numberToDouble(const T & value, UInt32 scale)
{
    if constexpr (is_decimal<T>)
    {
        using Significand = std::conditional_t<std::is_same_v<T, Decimal512>, UInt512, UInt256>;
        bool negative = value.value < 0;
        auto significand = static_cast<Significand>(value.value);
        if (negative)
            significand = Significand(0) - significand;
        return decimalToDouble(significand, -static_cast<int>(scale), negative);
    }
    else
    {
        /// The text is the shortest decimal of the `Float32`, see `writeFloatTextFastPath`.
        auto decimal = zmij::to_decimal(static_cast<Float32>(value));
        return decimalToDouble(UInt256(decimal.sig), decimal.exp, decimal.negative);
    }
}

/// The integer whose digits are the text of a whole `Float32` or `Float64` (its shortest decimal, see `writeFloatTextFastPath`),
/// unless the text has an exponent (from 10^21).
template <typename T>
std::optional<Int128> wholeFloatToInteger(T value)
{
    auto decimal = zmij::to_decimal(value);
    UInt64 significand = decimal.sig;
    int exponent = decimal.exp;
    while (significand % 10 == 0)
    {
        significand /= 10;
        ++exponent;
    }
    if (exponent < 0 || exponent + common::digits10(significand) > 21)
        return {};
    Int128 magnitude = static_cast<Int128>(significand) * intExp10OfSize<Int128>(exponent);
    return decimal.negative ? -magnitude : magnitude;
}

}

/// The part of the lookup of a key in an object of `ColumnObject` rows that does not depend on the row.
struct ObjectColumnJSONParser::Lookup
{
    /// The request, if there was one.
    bool filled = false;
    StringWithMemoryTracking prefix;
    StringWithMemoryTracking key;
    /// No path can have this key: with dots not escaped, a key with a dot is not a member, see `json_type_escape_dots_in_keys`.
    bool impossible = false;
    /// The prefix, the key as it is in a path, and `.`.
    StringWithMemoryTracking path_with_dot;
    /// The literal at the path among the typed and dynamic paths, if any.
    std::optional<size_t> literal;
    /// The typed and dynamic paths under the path.
    size_t sub_object_begin = 0;
    size_t sub_object_end = 0;
};

/// A `ColumnObject`: its typed and dynamic paths in the sorted order of its text, and its shared data.
struct ObjectColumnJSONParser::ObjectView
{
    struct Path
    {
        std::string_view path;
        const IColumn * column;
        const IDataType * type;
        /// A dynamic path is absent where it is NULL, and so is a typed path with `type_json_skip_null_typed_paths`.
        bool can_be_absent;
        /// Of a `Dynamic` column, looked up once.
        std::optional<ColumnVariant::Discriminator> shared_variant_discriminator;
    };

    bool isPresent(const Path & path, size_t row) const { return !path.can_be_absent || !path.column->isNullAt(row); }

    std::string_view getSharedDataPath(size_t index) const { return shared_data_paths->getDataAt(index); }

    VectorWithMemoryTracking<Path> paths;
    const ColumnString * shared_data_paths = nullptr;
    const ColumnString * shared_data_values = nullptr;
    const PaddedPODArray<UInt64> * shared_data_offsets = nullptr;
    DataTypePtr dynamic_type;
    bool in_scratch = false;

    /// Of a few keys, so that a constant key is looked up once per block.
    mutable std::array<Lookup, 4> lookups;
    mutable size_t next_lookup = 0;
};

struct ObjectColumnJSONParser::DecodedValue
{
    DataTypePtr type;
    ColumnPtr column;
};

ObjectColumnJSONParser::ObjectColumnJSONParser() = default;
ObjectColumnJSONParser::~ObjectColumnJSONParser() = default;

void ObjectColumnJSONParser::prepare(
    const ColumnObject & column, const DataTypeObject & type, const FormatSettings & format_settings, const char * function_name_)
{
    function_name = function_name_;
    escape_dots_in_keys = format_settings.json.json_type_escape_dots_in_keys;
    skip_null_typed_paths = format_settings.json.type_json_skip_null_typed_paths;
    clearRow();
    views.clear();
    root = &getView(column, type, false);
}

ObjectColumnJSONParser::Element ObjectColumnJSONParser::getDocument(size_t row)
{
    clearRow();
    return makePaths(*root, row, {});
}

void ObjectColumnJSONParser::clearRow()
{
    if (!has_row_scratch)
        return;
    has_row_scratch = false;
    if (!decoded.empty())
        decoded.clear();
    if (!decoded_values.empty())
        decoded_values.clear();
    for (auto index : used_simple_type_columns)
        simple_type_columns[index]->popBack(simple_type_columns[index]->size());
    used_simple_type_columns.clear();
    if (!strings.empty())
        strings.clear();
    if (!row_views.empty())
        row_views.clear();
    if (!row_serializations.empty())
        row_serializations.clear();
}

const ObjectColumnJSONParser::ObjectView &
ObjectColumnJSONParser::getView(const ColumnObject & column, const DataTypeObject & type, bool in_scratch)
{
    auto & map = in_scratch ? row_views : views;
    if (auto it = map.find(&column); it != map.end())
        return *it->second;
    has_row_scratch |= in_scratch;

    auto view_holder = std::make_unique<ObjectView>();
    auto & view = *view_holder;
    view.in_scratch = in_scratch;
    view.dynamic_type = column.getDynamicType();

    const auto & typed_path_types = type.getTypedPaths();
    view.paths.reserve(column.getTypedPaths().size() + column.getDynamicPathsPtrs().size());
    auto get_shared_variant_discriminator = [](const IColumn & path_column) -> std::optional<ColumnVariant::Discriminator>
    {
        if (const auto * column_dynamic = typeid_cast<const ColumnDynamic *>(&path_column))
            return column_dynamic->getSharedVariantDiscriminator();
        return std::nullopt;
    };
    for (const auto & [path, path_column] : column.getTypedPaths())
    {
        const auto & path_type = typed_path_types.at(path);
        view.paths.push_back({path, path_column.get(), path_type.get(), skip_null_typed_paths && canContainNull(*path_type),
            get_shared_variant_discriminator(*path_column)});
    }
    for (const auto & [path, path_column] : column.getDynamicPathsPtrs())
        view.paths.push_back({path, path_column, view.dynamic_type.get(), true, path_column->getSharedVariantDiscriminator()});
    std::sort(view.paths.begin(), view.paths.end(), [](const auto & left, const auto & right) { return left.path < right.path; });

    std::tie(view.shared_data_paths, view.shared_data_values) = column.getSharedDataPathsAndValues();
    view.shared_data_offsets = &column.getSharedDataOffsets();
    return *map.emplace(&column, std::move(view_holder)).first->second;
}

ObjectColumnJSONParser::Element ObjectColumnJSONParser::makePaths(const ObjectView & view, size_t row, std::string_view prefix)
{
    Element result;
    result.parser = this;
    result.kind = Element::Kind::Paths;
    result.value.paths = {&view, row, prefix.data(), prefix.size()};
    result.in_scratch = view.in_scratch;
    return result;
}

ObjectColumnJSONParser::Element ObjectColumnJSONParser::makeValue(const IColumn & column, size_t row, const IDataType & type, bool in_scratch)
{
    Element result;
    result.parser = this;
    result.in_scratch = in_scratch;

    auto set_column_value = [&](Element::Kind kind)
    {
        result.kind = kind;
        result.value.column = {&column, &type, row};
    };

    auto set_int = [&](Int64 value)
    {
        result.kind = Element::Kind::Int64;
        result.value.int64 = value;
    };

    auto set_uint = [&](UInt64 value)
    {
        result.kind = Element::Kind::UInt64;
        result.value.uint64 = value;
    };

    /// The parser reads the text of an integer as an `Int64` where it fits, otherwise as an `UInt64`, otherwise as the string of
    /// its digits.
    auto set_big_int = [&]<typename T>(const T & value)
    {
        if constexpr (is_signed_v<T>)
        {
            if (value >= T(std::numeric_limits<Int64>::min()) && value <= T(std::numeric_limits<Int64>::max()))
                set_int(static_cast<Int64>(value));
            else if (value > 0 && value <= T(std::numeric_limits<UInt64>::max()))
                set_uint(static_cast<UInt64>(value));
            else
                set_column_value(Element::Kind::LazyString);
        }
        else
        {
            if (value <= T(std::numeric_limits<Int64>::max()))
                set_int(static_cast<Int64>(value));
            else if (value <= T(std::numeric_limits<UInt64>::max()))
                set_uint(static_cast<UInt64>(value));
            else
                set_column_value(Element::Kind::LazyString);
        }
    };

    /// The parser reads the text of a whole number as an integer, see `set_big_int`, and of any other finite number as a `Double`.
    auto set_float = [&]<typename T>(T stored)
    {
        auto value = static_cast<double>(static_cast<std::conditional_t<std::is_same_v<T, Float64>, Float64, Float32>>(stored));
        auto set_double = [&]
        {
            if constexpr (std::is_same_v<T, Float64>)
            {
                result.kind = Element::Kind::Double;
                result.value.float64 = value;
            }
            else
                set_column_value(Element::Kind::LazyDouble);
        };

        /// The text of a value that is not finite is `null`.
        if (!std::isfinite(value))
            return;
        if (std::trunc(value) != value)
        {
            set_double();
            return;
        }
        /// Below this limit the text of a whole float is its value.
        if (std::abs(value) < (std::is_same_v<T, Float64> ? 0x1p53 : 0x1p24))
        {
            set_int(static_cast<Int64>(value));
            return;
        }

        if (auto integer = wholeFloatToInteger(static_cast<std::conditional_t<std::is_same_v<T, Float64>, Float64, Float32>>(stored)))
            set_big_int(*integer);
        else
            set_double();
    };

    /// The text of a decimal without a fraction is an integer.
    auto set_decimal = [&]<typename T>(const ColumnDecimal<T> & column_decimal)
    {
        using NativeType = typename T::NativeType;
        const NativeType & decimal = column_decimal.getData()[row].value;
        NativeType multiplier = DecimalUtils::scaleMultiplier<NativeType>(column_decimal.getScale());
        if (decimal % multiplier != 0)
            set_column_value(Element::Kind::LazyDouble);
        else if constexpr (is_big_int_v<NativeType>)
            set_big_int(NativeType(decimal / multiplier));
        else
            set_int(static_cast<Int64>(decimal / multiplier));
    };

    switch (type.getTypeId())
    {
        case TypeIndex::Nothing:
            return result;
        case TypeIndex::Nullable:
        {
            if (column.isNullAt(row))
                return result;
            return makeValue(
                assert_cast<const ColumnNullable &>(column).getNestedColumn(),
                row,
                *assert_cast<const DataTypeNullable &>(type).getNestedType(),
                in_scratch);
        }
        case TypeIndex::LowCardinality:
        {
            if (column.isNullAt(row))
                return result;
            const auto & column_lc = assert_cast<const ColumnLowCardinality &>(column);
            const auto * dictionary_type = assert_cast<const DataTypeLowCardinality &>(type).getDictionaryType().get();
            if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(dictionary_type))
                dictionary_type = nullable_type->getNestedType().get();
            return makeValue(
                *column_lc.getDictionary().getNestedNotNullableColumn(), column_lc.getIndexes().getUInt(row), *dictionary_type, in_scratch);
        }
        case TypeIndex::Variant:
        {
            const auto & column_variant = assert_cast<const ColumnVariant &>(column);
            auto discriminator = column_variant.globalDiscriminatorAt(row);
            if (discriminator == ColumnVariant::NULL_DISCRIMINATOR)
                return result;
            return makeValue(
                column_variant.getVariantByGlobalDiscriminator(discriminator),
                column_variant.offsetAt(row),
                *assert_cast<const DataTypeVariant &>(type).getVariants()[discriminator],
                in_scratch);
        }
        case TypeIndex::Dynamic:
        {
            const auto & column_dynamic = assert_cast<const ColumnDynamic &>(column);
            return makeDynamicValue(column_dynamic, row, column_dynamic.getSharedVariantDiscriminator(), in_scratch);
        }
        case TypeIndex::Object:
            return makePaths(getView(assert_cast<const ColumnObject &>(column), assert_cast<const DataTypeObject &>(type), in_scratch), row, {});
        case TypeIndex::Array:
            set_column_value(Element::Kind::ArrayColumn);
            return result;
        case TypeIndex::Tuple:
            set_column_value(
                assert_cast<const DataTypeTuple &>(type).hasExplicitNames() ? Element::Kind::TupleObject : Element::Kind::TupleArray);
            return result;
        case TypeIndex::Map:
            set_column_value(Element::Kind::MapObject);
            return result;
        case TypeIndex::String:
        case TypeIndex::FixedString:
        {
            auto data = column.getDataAt(row);
            result.kind = Element::Kind::String;
            result.value.string = {data.data(), data.size()};
            return result;
        }
        case TypeIndex::UInt8:
        {
            if (isBoolType(type))
            {
                result.kind = Element::Kind::Bool;
                result.value.boolean = assert_cast<const ColumnUInt8 &>(column).getData()[row] != 0;
                return result;
            }
            set_int(assert_cast<const ColumnUInt8 &>(column).getData()[row]);
            return result;
        }
        case TypeIndex::UInt16:
            set_int(assert_cast<const ColumnUInt16 &>(column).getData()[row]);
            return result;
        case TypeIndex::UInt32:
            set_int(assert_cast<const ColumnUInt32 &>(column).getData()[row]);
            return result;
        case TypeIndex::UInt64:
        {
            UInt64 value = assert_cast<const ColumnUInt64 &>(column).getData()[row];
            if (value <= static_cast<UInt64>(std::numeric_limits<Int64>::max()))
                set_int(static_cast<Int64>(value));
            else
                set_uint(value);
            return result;
        }
        case TypeIndex::UInt128:
            set_big_int(assert_cast<const ColumnUInt128 &>(column).getData()[row]);
            return result;
        case TypeIndex::UInt256:
            set_big_int(assert_cast<const ColumnUInt256 &>(column).getData()[row]);
            return result;
        case TypeIndex::UInt512:
            set_big_int(assert_cast<const ColumnUInt512 &>(column).getData()[row]);
            return result;
        case TypeIndex::Int8:
            set_int(assert_cast<const ColumnInt8 &>(column).getData()[row]);
            return result;
        case TypeIndex::Int16:
            set_int(assert_cast<const ColumnInt16 &>(column).getData()[row]);
            return result;
        case TypeIndex::Int32:
            set_int(assert_cast<const ColumnInt32 &>(column).getData()[row]);
            return result;
        case TypeIndex::Int64:
            set_int(assert_cast<const ColumnInt64 &>(column).getData()[row]);
            return result;
        case TypeIndex::Int128:
            set_big_int(assert_cast<const ColumnInt128 &>(column).getData()[row]);
            return result;
        case TypeIndex::Int256:
            set_big_int(assert_cast<const ColumnInt256 &>(column).getData()[row]);
            return result;
        case TypeIndex::Int512:
            set_big_int(assert_cast<const ColumnInt512 &>(column).getData()[row]);
            return result;
        case TypeIndex::BFloat16:
            set_float(assert_cast<const ColumnBFloat16 &>(column).getData()[row]);
            return result;
        case TypeIndex::Float32:
            set_float(assert_cast<const ColumnFloat32 &>(column).getData()[row]);
            return result;
        case TypeIndex::Float64:
            set_float(assert_cast<const ColumnFloat64 &>(column).getData()[row]);
            return result;
        case TypeIndex::Decimal32:
            set_decimal(assert_cast<const ColumnDecimal<Decimal32> &>(column));
            return result;
        case TypeIndex::Decimal64:
            set_decimal(assert_cast<const ColumnDecimal<Decimal64> &>(column));
            return result;
        case TypeIndex::Decimal128:
            set_decimal(assert_cast<const ColumnDecimal<Decimal128> &>(column));
            return result;
        case TypeIndex::Decimal256:
            set_decimal(assert_cast<const ColumnDecimal<Decimal256> &>(column));
            return result;
        case TypeIndex::Decimal512:
            set_decimal(assert_cast<const ColumnDecimal<Decimal512> &>(column));
            return result;
        case TypeIndex::Date:
        case TypeIndex::Date32:
        case TypeIndex::DateTime:
        case TypeIndex::DateTime64:
        case TypeIndex::Time:
        case TypeIndex::Time64:
        case TypeIndex::Enum8:
        case TypeIndex::Enum16:
        case TypeIndex::UUID:
        case TypeIndex::IPv4:
        case TypeIndex::IPv6:
            set_column_value(Element::Kind::LazyString);
            return result;
        default:
            set_column_value(Element::Kind::Unsupported);
            return result;
    }
}

ObjectColumnJSONParser::Element ObjectColumnJSONParser::makeDynamicValue(
    const ColumnDynamic & column, size_t row, ColumnVariant::Discriminator shared_variant_discriminator, bool in_scratch)
{
    Element result;
    result.parser = this;
    result.in_scratch = in_scratch;

    const auto & column_variant = column.getVariantColumn();
    auto discriminator = column_variant.globalDiscriminatorAt(row);
    if (discriminator == ColumnVariant::NULL_DISCRIMINATOR)
        return result;

    size_t offset = column_variant.offsetAt(row);
    if (discriminator == shared_variant_discriminator)
    {
        auto data = column_variant.getVariantByGlobalDiscriminator(discriminator).getDataAt(offset);
        result.kind = Element::Kind::Encoded;
        result.value.string = {data.data(), data.size()};
        return result;
    }

    return makeValue(
        column_variant.getVariantByGlobalDiscriminator(discriminator),
        offset,
        *assert_cast<const DataTypeVariant &>(*column.getVariantInfo().variant_type).getVariants()[discriminator],
        in_scratch);
}

ObjectColumnJSONParser::Element ObjectColumnJSONParser::makePathValue(const ObjectView & view, size_t index, size_t row)
{
    const auto & path = view.paths[index];
    if (path.shared_variant_discriminator)
        return makeDynamicValue(assert_cast<const ColumnDynamic &>(*path.column), row, *path.shared_variant_discriminator, view.in_scratch);
    return makeValue(*path.column, row, *path.type, view.in_scratch);
}

const ObjectColumnJSONParser::Element & ObjectColumnJSONParser::decode(const Element & encoded)
{
    const char * data = encoded.value.string.data;
    if (auto it = decoded.find(data); it != decoded.end())
        return it->second;
    has_row_scratch = true;

    ReadBufferFromMemory buf(data, encoded.value.string.size);
    char type_index_char = 0;
    if (!buf.peek(type_index_char))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot read a value of a JSON column: no type index found");
    auto type_index = static_cast<UInt8>(type_index_char);
    auto binary_type_index = static_cast<BinaryTypeIndex>(type_index);

    Element result;
    result.parser = this;
    if (binary_type_index == BinaryTypeIndex::String)
    {
        ++buf.position();
        UInt64 size = 0;
        readVarUInt(size, buf);
        if (buf.available() < size)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot read a String value of a JSON column: the value is truncated");
        result.kind = Element::Kind::String;
        result.value.string = {buf.position(), size};
    }
    else if (const auto & cache = getSimpleDataTypesCache(); cache.hasElement(binary_type_index))
    {
        ++buf.position();
        const auto & element = cache.getElement(binary_type_index);
        if (!isNothing(element.type))
        {
            /// The values of a simple type have a fixed size, so they are appended to one column of the row, and their type
            /// lives as long as the thread.
            auto & column = simple_type_columns[type_index];
            if (!column)
                column = element.type->createColumn();
            if (column->empty())
                used_simple_type_columns.push_back(type_index);
            element.serialization->deserializeBinary(*column, buf, getDefaultFormatSettings());
            result = makeValue(*column, column->size() - 1, *element.type, false);
        }
    }
    else
    {
        auto type = decodeDataType(buf);
        auto column = type->createColumn();
        type->getDefaultSerialization()->deserializeBinary(*column, buf, getDefaultFormatSettings());
        decoded_values.push_back({type, std::move(column)});
        result = makeValue(*decoded_values.back().column, 0, *decoded_values.back().type, true);
    }

    return decoded.emplace(data, result).first->second;
}

double ObjectColumnJSONParser::toDouble(const Element & element)
{
    const auto & [column, type, row] = element.value.column;
    switch (type->getTypeId())
    {
        case TypeIndex::BFloat16:
            return numberToDouble(assert_cast<const ColumnBFloat16 &>(*column).getData()[row], 0);
        case TypeIndex::Float32:
            return numberToDouble(assert_cast<const ColumnFloat32 &>(*column).getData()[row], 0);
        case TypeIndex::Decimal32:
            return numberToDouble(assert_cast<const ColumnDecimal<Decimal32> &>(*column).getData()[row], getDecimalScale(*type));
        case TypeIndex::Decimal64:
            return numberToDouble(assert_cast<const ColumnDecimal<Decimal64> &>(*column).getData()[row], getDecimalScale(*type));
        case TypeIndex::Decimal128:
            return numberToDouble(assert_cast<const ColumnDecimal<Decimal128> &>(*column).getData()[row], getDecimalScale(*type));
        case TypeIndex::Decimal256:
            return numberToDouble(assert_cast<const ColumnDecimal<Decimal256> &>(*column).getData()[row], getDecimalScale(*type));
        case TypeIndex::Decimal512:
            return numberToDouble(assert_cast<const ColumnDecimal<Decimal512> &>(*column).getData()[row], getDecimalScale(*type));
        default:
            throw Exception(ErrorCodes::INCORRECT_DATA, "A value of type {} is not a number", type->getName());
    }
}

std::string_view ObjectColumnJSONParser::writeText(const IColumn & column, size_t row, const IDataType & type, bool in_scratch)
{
    /// A `DateTime` without a time zone in its type is written in the server time zone, so that its text does not depend on
    /// `session_timezone`.
    DateLUT::ServerTimezoneScope server_timezone_scope;

    /// A decoded type lives until the next row, and another one can take its address.
    has_row_scratch = true;
    auto & serialization = (in_scratch ? row_serializations : serializations)[&type];
    if (!serialization)
        serialization = type.getDefaultSerialization();

    auto & str = strings.emplace_back();
    WriteBufferFromStringWithMemoryTracking out(str);
    serialization->serializeText(column, row, out, getDefaultFormatSettings());
    out.finalize();
    return str;
}

std::string_view ObjectColumnJSONParser::toString(const Element & element)
{
    const auto & [column, type, row] = element.value.column;
    if (const auto * enum8 = typeid_cast<const DataTypeEnum8 *>(type))
        return enum8->getNameForValue(assert_cast<const ColumnInt8 &>(*column).getData()[row]);
    if (const auto * enum16 = typeid_cast<const DataTypeEnum16 *>(type))
        return enum16->getNameForValue(assert_cast<const ColumnInt16 &>(*column).getData()[row]);
    return writeText(*column, row, *type, element.in_scratch);
}

std::string_view ObjectColumnJSONParser::getKey(std::string_view path_component)
{
    /// A path stores a key with dots escaped where `json_type_escape_dots_in_keys` is enabled, and its text unescapes them.
    if (!escape_dots_in_keys || !path_component.contains('%'))
        return path_component;
    has_row_scratch = true;
    auto & str = strings.emplace_back();
    auto key = unescapeDotInJSONKey(String(path_component));
    str.assign(key.data(), key.size());
    return str;
}

const ObjectColumnJSONParser::Lookup &
ObjectColumnJSONParser::getLookup(const ObjectView & view, std::string_view prefix, std::string_view key) const
{
    for (const auto & lookup : view.lookups)
    {
        if (lookup.filled && lookup.key.size() == key.size() && lookup.prefix.size() == prefix.size() && lookup.key == key
            && lookup.prefix == prefix)
            return lookup;
    }

    auto & lookup = view.lookups[view.next_lookup];
    view.next_lookup = (view.next_lookup + 1) % view.lookups.size();
    lookup.filled = false;
    lookup.prefix.assign(prefix);
    lookup.key.assign(key);
    lookup.literal.reset();
    lookup.sub_object_begin = 0;
    lookup.sub_object_end = 0;

    lookup.path_with_dot.assign(prefix);
    if (escape_dots_in_keys)
    {
        auto escaped = escapeDotInJSONKey(String(key));
        lookup.impossible = unescapeDotInJSONKey(escaped) != key;
        lookup.path_with_dot.append(escaped);
    }
    else
    {
        lookup.impossible = key.contains('.');
        lookup.path_with_dot.append(key);
    }
    lookup.path_with_dot += '.';
    lookup.filled = true;
    if (lookup.impossible)
        return lookup;

    std::string_view path_with_dot = lookup.path_with_dot;
    std::string_view path = path_with_dot.substr(0, path_with_dot.size() - 1);
    auto less = [](const ObjectView::Path & left, std::string_view right) { return left.path < right; };
    auto it = std::lower_bound(view.paths.begin(), view.paths.end(), path, less);
    if (it != view.paths.end() && it->path == path)
        lookup.literal = static_cast<size_t>(it - view.paths.begin());

    auto sub_object_begin = std::lower_bound(it, view.paths.end(), path_with_dot, less);
    auto sub_object_end = std::partition_point(
        sub_object_begin, view.paths.end(), [&](const ObjectView::Path & entry) { return entry.path.starts_with(path_with_dot); });
    lookup.sub_object_begin = static_cast<size_t>(sub_object_begin - view.paths.begin());
    lookup.sub_object_end = static_cast<size_t>(sub_object_end - view.paths.begin());
    return lookup;
}

/// The value at the path of the key if there is one, otherwise the sub-object with the paths under it: the text writes a literal
/// before a sub-object with the same key, and the parser finds the first one.
bool ObjectColumnJSONParser::findMember(const Element & object, std::string_view key, Element & result)
{
    const auto & [view_ptr, row, prefix_data, prefix_size] = object.value.paths;
    const auto & view = *view_ptr;
    const auto & lookup = getLookup(view, {prefix_data, prefix_size}, key);
    if (lookup.impossible)
        return false;

    std::string_view path_with_dot = lookup.path_with_dot;
    std::string_view path = path_with_dot.substr(0, path_with_dot.size() - 1);

    if (lookup.literal && view.isPresent(view.paths[*lookup.literal], row))
    {
        result = makePathValue(view, *lookup.literal, row);
        return true;
    }

    size_t shared_data_begin = (*view.shared_data_offsets)[static_cast<ssize_t>(row) - 1];
    size_t shared_data_end = (*view.shared_data_offsets)[row];

    /// A typed or dynamic path is never in the shared data.
    if (!lookup.literal && shared_data_begin != shared_data_end)
    {
        size_t index = ColumnObject::findPathLowerBoundInSharedData(path, *view.shared_data_paths, shared_data_begin, shared_data_end);
        if (index != shared_data_end && view.getSharedDataPath(index) == path)
        {
            auto data = view.shared_data_values->getDataAt(index);
            result.parser = this;
            result.kind = Element::Kind::Encoded;
            result.value.string = {data.data(), data.size()};
            result.in_scratch = view.in_scratch;
            return true;
        }
    }

    for (size_t i = lookup.sub_object_begin; i != lookup.sub_object_end; ++i)
    {
        if (view.isPresent(view.paths[i], row))
        {
            result = makePaths(view, row, view.paths[i].path.substr(0, path_with_dot.size()));
            return true;
        }
    }

    if (shared_data_begin != shared_data_end)
    {
        size_t index = ColumnObject::findPathLowerBoundInSharedData(path_with_dot, *view.shared_data_paths, shared_data_begin, shared_data_end);
        if (index != shared_data_end && view.getSharedDataPath(index).starts_with(path_with_dot))
        {
            result = makePaths(view, row, view.getSharedDataPath(index).substr(0, path_with_dot.size()));
            return true;
        }
    }

    return false;
}

const ObjectColumnJSONParser::Element & ObjectColumnJSONParser::Element::resolve() const
{
    return parser->decode(*this);
}

double ObjectColumnJSONParser::Element::getDoubleSlow() const
{
    if (kind == Kind::Encoded)
        return resolve().getDouble();
    return parser->toDouble(*this);
}

std::string_view ObjectColumnJSONParser::Element::getStringSlow() const
{
    if (kind == Kind::Encoded)
        return resolve().getString();
    return parser->toString(*this);
}

bool ObjectColumnJSONParser::Element::getBigInteger(bool & negative, UInt512 & magnitude) const
{
    if (kind == Kind::Encoded)
        return resolve().getBigInteger(negative, magnitude);
    if (kind != Kind::LazyString)
        return false;

    const auto & [column, type, row] = value.column;
    auto set = [&]<typename T>(const T & integer)
    {
        negative = false;
        if constexpr (is_signed_v<T>)
            negative = integer < 0;
        magnitude = static_cast<UInt512>(integer);
        if (negative)
            magnitude = UInt512(0) - magnitude;
        return true;
    };
    auto set_float = [&](auto stored)
    {
        auto integer = wholeFloatToInteger(stored);
        return integer && set(*integer);
    };
    auto set_decimal = [&]<typename T>(const ColumnDecimal<T> & column_decimal)
    {
        return set(column_decimal.getData()[row].value / DecimalUtils::scaleMultiplier<typename T::NativeType>(column_decimal.getScale()));
    };

    switch (type->getTypeId())
    {
        case TypeIndex::UInt128:
            return set(assert_cast<const ColumnUInt128 &>(*column).getData()[row]);
        case TypeIndex::UInt256:
            return set(assert_cast<const ColumnUInt256 &>(*column).getData()[row]);
        case TypeIndex::UInt512:
            return set(assert_cast<const ColumnUInt512 &>(*column).getData()[row]);
        case TypeIndex::Int128:
            return set(assert_cast<const ColumnInt128 &>(*column).getData()[row]);
        case TypeIndex::Int256:
            return set(assert_cast<const ColumnInt256 &>(*column).getData()[row]);
        case TypeIndex::Int512:
            return set(assert_cast<const ColumnInt512 &>(*column).getData()[row]);
        case TypeIndex::BFloat16:
            return set_float(static_cast<Float32>(assert_cast<const ColumnBFloat16 &>(*column).getData()[row]));
        case TypeIndex::Float32:
            return set_float(assert_cast<const ColumnFloat32 &>(*column).getData()[row]);
        case TypeIndex::Float64:
            return set_float(assert_cast<const ColumnFloat64 &>(*column).getData()[row]);
        case TypeIndex::Decimal128:
            return set_decimal(assert_cast<const ColumnDecimal<Decimal128> &>(*column));
        case TypeIndex::Decimal256:
            return set_decimal(assert_cast<const ColumnDecimal<Decimal256> &>(*column));
        case TypeIndex::Decimal512:
            return set_decimal(assert_cast<const ColumnDecimal<Decimal512> &>(*column));
        default:
            return false;
    }
}

bool ObjectColumnJSONParser::Element::getStoredValue(const IColumn *& column, size_t & row, const IDataType *& type) const
{
    if (kind == Kind::Encoded)
        return resolve().getStoredValue(column, row, type);
    if (kind != Kind::LazyString)
        return false;
    column = value.column.column;
    row = value.column.row;
    type = value.column.type;
    return true;
}

void ObjectColumnJSONParser::Element::throwUnsupported() const
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED,
        "Function {} does not support a value of type {} in a JSON column",
        parser->function_name,
        value.column.type->getName());
}

size_t ObjectColumnJSONParser::Array::size() const
{
    const auto & [column, type, row] = element.value.column;
    if (element.kind == Element::Kind::TupleArray)
        return assert_cast<const DataTypeTuple &>(*type).getElements().size();
    const auto & offsets = assert_cast<const ColumnArray &>(*column).getOffsets();
    return offsets[row] - offsets[static_cast<ssize_t>(row) - 1];
}

ObjectColumnJSONParser::Element ObjectColumnJSONParser::Array::operator[](size_t index) const
{
    const auto & [column, type, row] = element.value.column;
    if (element.kind == Element::Kind::TupleArray)
        return element.parser->makeValue(
            assert_cast<const ColumnTuple &>(*column).getColumn(index),
            row,
            *assert_cast<const DataTypeTuple &>(*type).getElements()[index],
            element.in_scratch);
    const auto & column_array = assert_cast<const ColumnArray &>(*column);
    return element.parser->makeValue(
        column_array.getData(),
        column_array.getOffsets()[static_cast<ssize_t>(row) - 1] + index,
        *assert_cast<const DataTypeArray &>(*type).getNestedType(),
        element.in_scratch);
}

const ObjectColumnJSONParser::Object::Range & ObjectColumnJSONParser::Object::getRange() const
{
    if (has_range)
        return range;

    has_range = true;
    switch (element.kind)
    {
        case Element::Kind::TupleObject:
        {
            range.end = assert_cast<const DataTypeTuple &>(*element.value.column.type).getElements().size();
            break;
        }
        case Element::Kind::MapObject:
        {
            const auto & [column, type, row] = element.value.column;
            const auto & offsets = assert_cast<const ColumnMap &>(*column).getNestedColumn().getOffsets();
            range.begin = offsets[static_cast<ssize_t>(row) - 1];
            range.end = offsets[row];
            break;
        }
        default:
        {
            const auto & [view_ptr, row, prefix_data, prefix_size] = element.value.paths;
            const auto & view = *view_ptr;
            std::string_view prefix(prefix_data, prefix_size);
            range.shared_data_begin = (*view.shared_data_offsets)[static_cast<ssize_t>(row) - 1];
            range.shared_data_end = (*view.shared_data_offsets)[row];
            range.end = view.paths.size();
            if (!prefix.empty())
            {
                auto paths_begin = std::lower_bound(
                    view.paths.begin(), view.paths.end(), prefix, [](const ObjectView::Path & left, std::string_view right) { return left.path < right; });
                auto paths_end = std::partition_point(
                    paths_begin, view.paths.end(), [&](const ObjectView::Path & entry) { return entry.path.starts_with(prefix); });
                range.begin = static_cast<size_t>(paths_begin - view.paths.begin());
                range.end = static_cast<size_t>(paths_end - view.paths.begin());

                range.shared_data_begin = ColumnObject::findPathLowerBoundInSharedData(
                    prefix, *view.shared_data_paths, range.shared_data_begin, range.shared_data_end);
                size_t shared_data_end = range.shared_data_begin;
                while (shared_data_end != range.shared_data_end && view.getSharedDataPath(shared_data_end).starts_with(prefix))
                    ++shared_data_end;
                range.shared_data_end = shared_data_end;
            }
            break;
        }
    }
    return range;
}

ObjectColumnJSONParser::Object::Iterator ObjectColumnJSONParser::Object::begin() const
{
    const auto & object_range = getRange();
    Iterator it;
    it.object = element;
    it.position = object_range.begin;
    it.end_position = object_range.end;
    it.shared_data_position = object_range.shared_data_begin;
    it.shared_data_end = object_range.shared_data_end;
    it.skipAbsent();
    return it;
}

ObjectColumnJSONParser::Object::Iterator ObjectColumnJSONParser::Object::end() const
{
    const auto & object_range = getRange();
    Iterator it;
    it.object = element;
    it.position = object_range.end;
    it.end_position = object_range.end;
    it.shared_data_position = object_range.shared_data_end;
    it.shared_data_end = object_range.shared_data_end;
    return it;
}

void ObjectColumnJSONParser::Object::Iterator::skipAbsent()
{
    if (object.kind != Element::Kind::Paths)
        return;
    const auto & [view, row, prefix_data, prefix_size] = object.value.paths;
    while (position != end_position && !view->isPresent(view->paths[position], row))
        ++position;
}

bool ObjectColumnJSONParser::Object::Iterator::isInSharedData() const
{
    const auto & view = *object.value.paths.view;
    if (position == end_position)
        return true;
    return shared_data_position != shared_data_end && view.getSharedDataPath(shared_data_position) < view.paths[position].path;
}

std::string_view ObjectColumnJSONParser::Object::Iterator::getPath() const
{
    const auto & view = *object.value.paths.view;
    return isInSharedData() ? view.getSharedDataPath(shared_data_position) : view.paths[position].path;
}

std::string_view ObjectColumnJSONParser::Object::Iterator::getKey() const
{
    switch (object.kind)
    {
        case Element::Kind::TupleObject:
            return assert_cast<const DataTypeTuple &>(*object.value.column.type).getElementNames()[position];
        case Element::Kind::MapObject:
        {
            const auto & [column, type, row] = object.value.column;
            const auto & keys = assert_cast<const ColumnMap &>(*column).getNestedData().getColumn(0);
            if (keys.getDataType() == TypeIndex::String || keys.getDataType() == TypeIndex::FixedString)
                return keys.getDataAt(position);
            return object.parser->writeText(keys, position, *assert_cast<const DataTypeMap &>(*type).getKeyType(), object.in_scratch);
        }
        default:
        {
            std::string_view rest = getPath().substr(object.value.paths.prefix_size);
            return object.parser->getKey(rest.substr(0, rest.find('.')));
        }
    }
}

ObjectColumnJSONParser::Element ObjectColumnJSONParser::Object::Iterator::getValue() const
{
    auto * parser = object.parser;
    switch (object.kind)
    {
        case Element::Kind::TupleObject:
        {
            const auto & [column, type, row] = object.value.column;
            return parser->makeValue(
                assert_cast<const ColumnTuple &>(*column).getColumn(position),
                row,
                *assert_cast<const DataTypeTuple &>(*type).getElements()[position],
                object.in_scratch);
        }
        case Element::Kind::MapObject:
        {
            const auto & [column, type, row] = object.value.column;
            return parser->makeValue(
                assert_cast<const ColumnMap &>(*column).getNestedData().getColumn(1),
                position,
                *assert_cast<const DataTypeMap &>(*type).getValueType(),
                object.in_scratch);
        }
        default:
        {
            const auto & [view, row, prefix_data, prefix_size] = object.value.paths;
            bool in_shared_data = isInSharedData();
            std::string_view path = in_shared_data ? view->getSharedDataPath(shared_data_position) : view->paths[position].path;
            size_t dot = path.find('.', prefix_size);
            if (dot != std::string_view::npos)
                return parser->makePaths(*view, row, path.substr(0, dot + 1));

            if (!in_shared_data)
                return parser->makePathValue(*view, position, row);

            auto data = view->shared_data_values->getDataAt(shared_data_position);
            Element value;
            value.parser = parser;
            value.kind = Element::Kind::Encoded;
            value.value.string = {data.data(), data.size()};
            value.in_scratch = view->in_scratch;
            return value;
        }
    }
}

ObjectColumnJSONParser::Object::Iterator & ObjectColumnJSONParser::Object::Iterator::operator++()
{
    if (object.kind != Element::Kind::Paths)
    {
        ++position;
        return *this;
    }

    const auto & [view, row, prefix_data, prefix_size] = object.value.paths;
    bool in_shared_data = isInSharedData();
    std::string_view path = in_shared_data ? view->getSharedDataPath(shared_data_position) : view->paths[position].path;
    size_t dot = path.find('.', prefix_size);
    if (dot == std::string_view::npos)
    {
        if (in_shared_data)
            ++shared_data_position;
        else
            ++position;
    }
    else
    {
        /// All the paths of a sub-object follow each other.
        std::string_view sub_object_prefix = path.substr(0, dot + 1);
        while (position != end_position && view->paths[position].path.starts_with(sub_object_prefix))
            ++position;
        while (shared_data_position != shared_data_end && view->getSharedDataPath(shared_data_position).starts_with(sub_object_prefix))
            ++shared_data_position;
    }
    skipAbsent();
    return *this;
}

size_t ObjectColumnJSONParser::Object::size() const
{
    if (element.kind != Element::Kind::Paths)
    {
        const auto & object_range = getRange();
        return object_range.end - object_range.begin;
    }

    size_t result = 0;
    for (auto it = begin(), end_it = end(); it != end_it; ++it)
        ++result;
    return result;
}

bool ObjectColumnJSONParser::Object::find(std::string_view key, Element & result) const
{
    if (element.kind == Element::Kind::Paths)
        return element.parser->findMember(element, key, result);

    for (auto it = begin(), end_it = end(); it != end_it; ++it)
    {
        if (it.getKey() == key)
        {
            result = it.getValue();
            return true;
        }
    }
    return false;
}

bool ObjectColumnJSONParser::Object::findCaseInsensitive(std::string_view key, Element & result) const
{
    for (auto it = begin(), end_it = end(); it != end_it; ++it)
    {
        if (equalsCaseInsensitive(it.getKey(), key))
        {
            result = it.getValue();
            return true;
        }
    }
    return false;
}

ObjectColumnJSONParser::KeyValuePair ObjectColumnJSONParser::Object::operator[](size_t index) const
{
    auto it = begin();
    for (size_t i = 0; i != index; ++i)
        ++it;
    return *it;
}

}
