#include <Formats/ObjectColumnJSONParser.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnVector.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustom.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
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
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromStringWithMemoryTracking.h>
#include <IO/WriteHelpers.h>
#include <IO/writeJSONNumber.h>
#include <Common/Exception.h>
#include <Common/JSONParsers/DummyJSONParser.h>
#include <Common/JSONParsers/RapidJSONParser.h>
#include <Common/JSONParsers/SimdJSONParser.h>
#include <Common/NaNUtils.h>
#include <Common/StringUtils.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

#include <fast_float/fast_float.h>

#include <algorithm>
#include <cmath>

#include "config.h"


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace ObjectColumnJSON
{

namespace
{

bool isBoolType(const IDataType & type)
{
    const auto * custom_name = type.getCustomName();
    return custom_name && (custom_name->getName() == "Bool" || isSimpleAggregateFunctionOfBool(type));
}

double parseDouble(std::string_view text)
{
    double result = 0;
    auto [ptr, error] = fast_float::from_chars(text.data(), text.data() + text.size(), result);
    if (error != std::errc() || ptr != text.data() + text.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot read the number {} of a JSON value", text);
    return result;
}

}

/// The part of the lookup of a key in an object of `ColumnObject` rows that does not depend on the row.
struct Lookup
{
    bool filled = false;
    StringWithMemoryTracking prefix;
    StringWithMemoryTracking key;
    /// No key of the document is equal to this one, see `json_type_escape_dots_in_keys`.
    bool impossible = false;
    /// The prefix, the key as it is in a path, and `.`.
    StringWithMemoryTracking path_with_dot;
    /// Of the literal at the path among the typed and dynamic paths.
    std::optional<size_t> literal;
    /// Of the typed and dynamic paths under the path.
    size_t sub_object_begin = 0;
    size_t sub_object_end = 0;
};

/// A `ColumnObject` with its typed and dynamic paths sorted, and its shared data.
struct ObjectView
{
    struct Path
    {
        std::string_view path;
        const IColumn * column;
        const IDataType * type;
        /// A dynamic path is absent where it is NULL, and so is a typed path with `type_json_skip_null_typed_paths`.
        bool can_be_absent;
        /// Of a `Dynamic` column.
        std::optional<ColumnVariant::Discriminator> shared_variant_discriminator;
    };

    bool isPresent(const Path & path, size_t row) const
    {
        if (!path.can_be_absent)
            return true;
        if (path.shared_variant_discriminator)
            return assert_cast<const ColumnDynamic &>(*path.column).getVariantColumn().globalDiscriminatorAt(row) != ColumnVariant::NULL_DISCRIMINATOR;
        return !path.column->isNullAt(row);
    }

    size_t findPath(std::string_view path) const
    {
        auto it = std::lower_bound(paths.begin(), paths.end(), path, [](const Path & left, std::string_view right) { return left.path < right; });
        if (it == paths.end() || it->path != path)
            return paths.size();
        return static_cast<size_t>(it - paths.begin());
    }

    std::string_view getSharedDataPath(size_t index) const { return shared_data_paths->getDataAt(index); }

    const ColumnObject * column = nullptr;
    VectorWithMemoryTracking<Path> paths;
    const ColumnString * shared_data_paths = nullptr;
    const ColumnString * shared_data_values = nullptr;
    std::optional<ColumnArray::OffsetsView> shared_data_offsets;
    DataTypePtr dynamic_type;
    bool in_row = false;

    /// Of a few keys, so that a constant key is looked up once per block.
    mutable std::array<Lookup, 4> lookups;
    mutable size_t next_lookup = 0;
};

struct Document::DecodedValue
{
    DataTypePtr type;
    ColumnPtr column;
};

Document::Document() = default;
Document::~Document() = default;

void Document::prepare(const ColumnObject & column, const DataTypeObject & type, const FormatSettings & format_settings_)
{
    format_settings = &format_settings_;
    escape_dots_in_keys = format_settings->json.json_type_escape_dots_in_keys;
    skip_null_typed_paths = format_settings->json.type_json_skip_null_typed_paths;
    row_used = true;
    clearRow();
    views.clear();
    serializations.clear();
    root = &getView(column, type, false);
}

Node Document::startRow(size_t row)
{
    clearRow();
    return makePaths(*root, row, {});
}

void Document::clearRow()
{
    if (!row_used)
        return;
    row_used = false;
    row_views.clear();
    row_serializations.clear();
    decoded_values.clear();
    strings.clear();
}

StringWithMemoryTracking & Document::newString()
{
    row_used = true;
    return strings.emplace_back();
}

const ObjectView & Document::getView(const ColumnObject & column, const DataTypeObject & type, bool in_row)
{
    auto & map = in_row ? row_views : views;
    if (auto it = map.find(&column); it != map.end())
        return *it->second;
    row_used |= in_row;

    auto view_holder = std::make_unique<ObjectView>();
    auto & view = *view_holder;
    view.column = &column;
    view.in_row = in_row;

    auto get_shared_variant_discriminator = [](const IColumn & path_column) -> std::optional<ColumnVariant::Discriminator>
    {
        if (const auto * column_dynamic = typeid_cast<const ColumnDynamic *>(&path_column))
            return column_dynamic->getSharedVariantDiscriminator();
        return std::nullopt;
    };

    const auto & typed_path_types = type.getTypedPaths();
    view.paths.reserve(column.getTypedPaths().size() + column.getDynamicPathsPtrs().size());
    for (const auto & [path, path_column] : column.getTypedPaths())
    {
        const auto & path_type = typed_path_types.at(path);
        view.paths.push_back({path, path_column.get(), path_type.get(), skip_null_typed_paths && canContainNull(*path_type),
            get_shared_variant_discriminator(*path_column)});
    }
    view.dynamic_type = column.getDynamicType();
    for (const auto & [path, path_column] : column.getDynamicPathsPtrs())
        view.paths.push_back({path, path_column, view.dynamic_type.get(), true, path_column->getSharedVariantDiscriminator()});
    std::sort(view.paths.begin(), view.paths.end(), [](const auto & left, const auto & right) { return left.path < right.path; });

    std::tie(view.shared_data_paths, view.shared_data_values) = column.getSharedDataPathsAndValues();
    view.shared_data_offsets = column.getSharedDataOffsets();
    return *map.emplace(&column, std::move(view_holder)).first->second;
}

Node Document::makePaths(const ObjectView & view, size_t row, std::string_view prefix)
{
    Node result;
    result.kind = Node::Kind::Paths;
    result.value.paths = {&view, row, prefix.data(), prefix.size()};
    result.in_row = view.in_row;
    return result;
}

Node Document::makeString(std::string_view data)
{
    Node result;
    result.kind = Node::Kind::String;
    result.value.string = {data.data(), data.size()};
    return result;
}

Node Document::makeEncoded(std::string_view data)
{
    Node result;
    result.kind = Node::Kind::Encoded;
    result.value.string = {data.data(), data.size()};
    return result;
}

std::string_view Document::writeText(const IColumn & column, size_t row, const IDataType & type, bool json, bool in_row)
{
    SerializationPtr row_serialization;
    const ISerialization * serialization = nullptr;
    if (in_row)
    {
        row_serialization = type.getDefaultSerialization();
        serialization = row_serialization.get();
    }
    else
    {
        auto & cached = serializations[&type];
        if (!cached)
            cached = type.getDefaultSerialization();
        serialization = cached.get();
    }

    auto & str = newString();
    WriteBufferFromStringWithMemoryTracking out(str);
    if (json)
        serialization->serializeTextJSON(column, row, out, *format_settings);
    else
        serialization->serializeText(column, row, out, *format_settings);
    out.finalize();
    return str;
}

template <typename T>
std::string_view Document::writeQuotedNumber(T value)
{
    auto & str = newString();
    {
        WriteBufferFromStringWithMemoryTracking out(str);
        writeJSONNumber(value, out, *format_settings);
        out.finalize();
    }
    std::string_view result = str;
    if (result.size() < 2 || result.front() != '"' || result.back() != '"')
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected a quoted number, got {}", result);
    return result.substr(1, result.size() - 2);
}

/// The text parser reads an integer as an `Int64` where it fits, otherwise as an `UInt64`, otherwise as the string of its
/// digits (as simdjson does).
template <typename T>
Node Document::makeInteger(const T & value)
{
    Node result;
    if constexpr (std::is_same_v<T, UInt64>)
    {
        if (value > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
        {
            result.kind = Node::Kind::UInt64;
            result.value.uint64 = value;
            return result;
        }
    }

    if constexpr (std::is_integral_v<T>)
    {
        result.kind = Node::Kind::Int64;
        result.value.int64 = static_cast<Int64>(value);
        return result;
    }
    else
    {
        bool fits_int64 = value <= T(std::numeric_limits<Int64>::max());
        if constexpr (is_signed_v<T>)
            fits_int64 = fits_int64 && value >= T(std::numeric_limits<Int64>::min());
        if (fits_int64)
        {
            result.kind = Node::Kind::Int64;
            result.value.int64 = static_cast<Int64>(value);
            return result;
        }

        if (value > T(0) && value <= T(std::numeric_limits<UInt64>::max()))
        {
            result.kind = Node::Kind::UInt64;
            result.value.uint64 = static_cast<UInt64>(value);
            return result;
        }

        auto & str = newString();
        {
            WriteBufferFromStringWithMemoryTracking out(str);
            DB::writeText(value, out);
            out.finalize();
        }
        return makeString(str);
    }
}

template <typename T>
Node Document::makeFloat(T value)
{
    const auto & json_settings = format_settings->json;
    bool is_finite = isFinite(value);
    if ((json_settings.quote_denormals && !is_finite) || (std::is_same_v<T, Float64> && json_settings.quote_64bit_floats))
        return makeString(writeQuotedNumber(value));

    Node result;
    if (!is_finite)
        return result;

    auto widened = static_cast<double>(value);
    if (std::trunc(widened) == widened)
    {
        if (widened >= -0x1p63 && widened < 0x1p63)
        {
            result.kind = Node::Kind::Int64;
            result.value.int64 = static_cast<Int64>(widened);
            return result;
        }
        if (widened >= 0 && widened < 0x1p64)
        {
            result.kind = Node::Kind::UInt64;
            result.value.uint64 = static_cast<UInt64>(widened);
            return result;
        }
    }

    result.kind = Node::Kind::Double;
    if constexpr (std::is_same_v<T, Float32>)
    {
        /// The `double` the text of the `Float32` is read as: widening would give `0.10000000149011612` for `0.1`.
        char buffer[64];
        size_t size = writeFloatTextFastPath(value, buffer, false);
        result.value.float64 = parseDouble({buffer, size});
    }
    else
        result.value.float64 = widened;
    return result;
}

template <typename T>
Node Document::makeDecimal(const IColumn & column, size_t row, UInt32 scale)
{
    using NativeType = typename T::NativeType;
    const T & value = assert_cast<const ColumnDecimal<T> &>(column).getData()[row];

    if (format_settings->json.quote_decimals)
    {
        auto & str = newString();
        WriteBufferFromStringWithMemoryTracking out(str);
        DB::writeText(value, scale, out, format_settings->decimal_trailing_zeros);
        out.finalize();
        return makeString(str);
    }

    NativeType multiplier = DecimalUtils::scaleMultiplier<NativeType>(scale);
    if (scale == 0 || (!format_settings->decimal_trailing_zeros && value.value % multiplier == 0))
        return makeInteger(NativeType(value.value / multiplier));

    Node result;
    result.kind = Node::Kind::Double;
    static constexpr double exact_powers_of_ten[]
        = {1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22};
    bool is_exact_double = scale <= 22;
    if constexpr (sizeof(NativeType) > sizeof(Int32))
    {
        constexpr Int64 max_exact = Int64(1) << 53;
        is_exact_double = is_exact_double && value.value > NativeType(-max_exact) && value.value < NativeType(max_exact);
    }
    if (is_exact_double)
    {
        /// Both operands are exact, so one division rounds as the parser does.
        result.value.float64 = static_cast<double>(static_cast<Int64>(value.value)) / exact_powers_of_ten[scale];
        return result;
    }

    String text;
    {
        WriteBufferFromString out(text);
        DB::writeText(value, scale, out, format_settings->decimal_trailing_zeros);
    }
    result.value.float64 = parseDouble(text);
    return result;
}

Node Document::makeValue(const IColumn & column, size_t row, const IDataType & type, bool in_row)
{
    Node result;
    result.in_row = in_row;

    auto set_column_value = [&](Node::Kind kind)
    {
        result.kind = kind;
        result.value.column = {&column, &type, row};
        return result;
    };

    /// A type without a rule: its part of the document, parsed by the text parser.
    auto set_text = [&]
    {
        auto text = writeText(column, row, type, true, in_row);
        result.kind = Node::Kind::Text;
        result.value.string = {text.data(), text.size()};
        return result;
    };

    if (type.getCustomSerialization() && !isBoolType(type))
        return set_text();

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
                in_row);
        }
        case TypeIndex::LowCardinality:
        {
            if (column.isNullAt(row))
                return result;
            const auto & column_lc = assert_cast<const ColumnLowCardinality &>(column);
            return makeValue(
                *column_lc.getDictionary().getNestedNotNullableColumn(),
                column_lc.getIndexes().getUInt(row),
                *removeNullable(assert_cast<const DataTypeLowCardinality &>(type).getDictionaryType()),
                in_row);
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
                in_row);
        }
        case TypeIndex::Dynamic:
        {
            const auto & column_dynamic = assert_cast<const ColumnDynamic &>(column);
            return makeDynamicValue(column_dynamic, row, column_dynamic.getSharedVariantDiscriminator(), in_row);
        }
        case TypeIndex::Object:
            return makePaths(getView(assert_cast<const ColumnObject &>(column), assert_cast<const DataTypeObject &>(type), in_row), row, {});
        case TypeIndex::Array:
            return set_column_value(Node::Kind::Array);
        case TypeIndex::Tuple:
        {
            bool as_object = assert_cast<const DataTypeTuple &>(type).hasExplicitNames() && format_settings->json.write_named_tuples_as_objects;
            return set_column_value(as_object ? Node::Kind::TupleObject : Node::Kind::TupleArray);
        }
        case TypeIndex::Map:
        {
            if (format_settings->json.write_map_as_array_of_tuples)
                return makeValue(
                    assert_cast<const ColumnMap &>(column).getNestedColumn(),
                    row,
                    *assert_cast<const DataTypeMap &>(type).getNestedType(),
                    in_row);
            return set_column_value(Node::Kind::MapObject);
        }
        case TypeIndex::String:
            return makeString(column.getDataAt(row));
        case TypeIndex::FixedString:
        {
            std::string_view data = column.getDataAt(row);
            if (format_settings->trim_fixed_string)
            {
                while (!data.empty() && data.back() == '\0')
                    data.remove_suffix(1);
            }
            return makeString(data);
        }
        case TypeIndex::UInt8:
        {
            UInt8 value = assert_cast<const ColumnUInt8 &>(column).getData()[row];
            if (!isBoolType(type))
                return makeInteger(value);
            result.kind = Node::Kind::Bool;
            result.value.boolean = value != 0;
            return result;
        }
        case TypeIndex::UInt16:
            return makeInteger(assert_cast<const ColumnUInt16 &>(column).getData()[row]);
        case TypeIndex::UInt32:
            return makeInteger(assert_cast<const ColumnUInt32 &>(column).getData()[row]);
        case TypeIndex::Int8:
            return makeInteger(assert_cast<const ColumnInt8 &>(column).getData()[row]);
        case TypeIndex::Int16:
            return makeInteger(assert_cast<const ColumnInt16 &>(column).getData()[row]);
        case TypeIndex::Int32:
            return makeInteger(assert_cast<const ColumnInt32 &>(column).getData()[row]);
        case TypeIndex::UInt64:
        case TypeIndex::UInt128:
        case TypeIndex::UInt256:
        case TypeIndex::UInt512:
        case TypeIndex::Int64:
        case TypeIndex::Int128:
        case TypeIndex::Int256:
        case TypeIndex::Int512:
        {
            if (format_settings->json.quote_64bit_integers)
            {
                result.kind = Node::Kind::String;
                std::string_view text;
                switch (type.getTypeId())
                {
                    case TypeIndex::UInt64: text = writeQuotedNumber(assert_cast<const ColumnUInt64 &>(column).getData()[row]); break;
                    case TypeIndex::UInt128: text = writeQuotedNumber(assert_cast<const ColumnUInt128 &>(column).getData()[row]); break;
                    case TypeIndex::UInt256: text = writeQuotedNumber(assert_cast<const ColumnUInt256 &>(column).getData()[row]); break;
                    case TypeIndex::UInt512: text = writeQuotedNumber(assert_cast<const ColumnUInt512 &>(column).getData()[row]); break;
                    case TypeIndex::Int64: text = writeQuotedNumber(assert_cast<const ColumnInt64 &>(column).getData()[row]); break;
                    case TypeIndex::Int128: text = writeQuotedNumber(assert_cast<const ColumnInt128 &>(column).getData()[row]); break;
                    case TypeIndex::Int256: text = writeQuotedNumber(assert_cast<const ColumnInt256 &>(column).getData()[row]); break;
                    default: text = writeQuotedNumber(assert_cast<const ColumnInt512 &>(column).getData()[row]); break;
                }
                return makeString(text);
            }
            switch (type.getTypeId())
            {
                case TypeIndex::UInt64: return makeInteger(assert_cast<const ColumnUInt64 &>(column).getData()[row]);
                case TypeIndex::UInt128: return makeInteger(assert_cast<const ColumnUInt128 &>(column).getData()[row]);
                case TypeIndex::UInt256: return makeInteger(assert_cast<const ColumnUInt256 &>(column).getData()[row]);
                case TypeIndex::UInt512: return makeInteger(assert_cast<const ColumnUInt512 &>(column).getData()[row]);
                case TypeIndex::Int64: return makeInteger(assert_cast<const ColumnInt64 &>(column).getData()[row]);
                case TypeIndex::Int128: return makeInteger(assert_cast<const ColumnInt128 &>(column).getData()[row]);
                case TypeIndex::Int256: return makeInteger(assert_cast<const ColumnInt256 &>(column).getData()[row]);
                default: return makeInteger(assert_cast<const ColumnInt512 &>(column).getData()[row]);
            }
        }
        case TypeIndex::Float32:
            return makeFloat(assert_cast<const ColumnFloat32 &>(column).getData()[row]);
        case TypeIndex::Float64:
            return makeFloat(assert_cast<const ColumnFloat64 &>(column).getData()[row]);
        case TypeIndex::Decimal32:
            return makeDecimal<Decimal32>(column, row, getDecimalScale(type));
        case TypeIndex::Decimal64:
            return makeDecimal<Decimal64>(column, row, getDecimalScale(type));
        case TypeIndex::Decimal128:
            return makeDecimal<Decimal128>(column, row, getDecimalScale(type));
        case TypeIndex::Decimal256:
            return makeDecimal<Decimal256>(column, row, getDecimalScale(type));
        case TypeIndex::Decimal512:
            return makeDecimal<Decimal512>(column, row, getDecimalScale(type));
        case TypeIndex::Enum8:
            return makeString(assert_cast<const DataTypeEnum8 &>(type).getNameForValue(assert_cast<const ColumnInt8 &>(column).getData()[row]));
        case TypeIndex::Enum16:
            return makeString(assert_cast<const DataTypeEnum16 &>(type).getNameForValue(assert_cast<const ColumnInt16 &>(column).getData()[row]));
        case TypeIndex::DateTime:
        case TypeIndex::DateTime64:
            /// A Unix timestamp is a number in the document.
            if (format_settings->date_time_output_format == FormatSettings::DateTimeOutputFormat::UnixTimestamp)
                return set_text();
            [[fallthrough]];
        case TypeIndex::Date:
        case TypeIndex::Date32:
        case TypeIndex::Time:
        case TypeIndex::Time64:
        case TypeIndex::UUID:
        case TypeIndex::IPv4:
        case TypeIndex::IPv6:
            /// Their text in the document is `"` + `serializeText` + `"`.
            return makeString(writeText(column, row, type, false, in_row));
        default:
            return set_text();
    }
}

Node Document::makeDynamicValue(const ColumnDynamic & column, size_t row, ColumnVariant::Discriminator shared_variant_discriminator, bool in_row)
{
    Node result;
    const auto & column_variant = column.getVariantColumn();
    auto discriminator = column_variant.globalDiscriminatorAt(row);
    if (discriminator == ColumnVariant::NULL_DISCRIMINATOR)
        return result;

    size_t offset = column_variant.offsetAt(row);
    if (discriminator == shared_variant_discriminator)
        return makeEncoded(column_variant.getVariantByGlobalDiscriminator(discriminator).getDataAt(offset));

    return makeValue(
        column_variant.getVariantByGlobalDiscriminator(discriminator),
        offset,
        *assert_cast<const DataTypeVariant &>(*column.getVariantInfo().variant_type).getVariants()[discriminator],
        in_row);
}

Node Document::makePathValue(const ObjectView & view, size_t index, size_t row)
{
    const auto & path = view.paths[index];
    if (path.shared_variant_discriminator)
        return makeDynamicValue(assert_cast<const ColumnDynamic &>(*path.column), row, *path.shared_variant_discriminator, view.in_row);
    return makeValue(*path.column, row, *path.type, view.in_row);
}

Node Document::decode(const Node & encoded)
{
    if (encoded.kind != Node::Kind::Encoded)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected an encoded value of a JSON column");

    ReadBufferFromMemory buf(encoded.value.string.data, encoded.value.string.size);
    char type_index_char = 0;
    if (!buf.peek(type_index_char))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot read a value of a JSON column: no type index found");

    if (static_cast<BinaryTypeIndex>(static_cast<UInt8>(type_index_char)) == BinaryTypeIndex::String)
    {
        /// The bytes of the encoded value live as long as the column.
        ++buf.position();
        UInt64 size = 0;
        readVarUInt(size, buf);
        if (buf.available() < size)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot read a String value of a JSON column: the value is truncated");
        return makeString({buf.position(), size});
    }

    /// As `SerializationDynamic::serializeBinaryEncodedValueTextJSON` does for the document.
    auto type = decodeDataType(buf);
    if (isNothing(type))
        return {};
    auto column = type->createColumn();
    getDataTypesCache().getSerialization(type->getName(), type)->deserializeBinary(*column, buf, getDefaultFormatSettings());
    row_used = true;
    const auto & decoded = decoded_values.emplace_back(DecodedValue{type, std::move(column)});
    return makeValue(*decoded.column, 0, *decoded.type, true);
}

size_t Document::arraySize(const Node & array) const
{
    const auto & [column, type, row] = array.value.column;
    if (array.kind == Node::Kind::TupleArray)
        return assert_cast<const DataTypeTuple &>(*type).getElements().size();
    const auto & offsets = assert_cast<const ColumnArray &>(*column).getOffsets();
    return offsets[row] - offsets[static_cast<ssize_t>(row) - 1];
}

Node Document::arrayElement(const Node & array, size_t index)
{
    const auto & [column, type, row] = array.value.column;
    if (array.kind == Node::Kind::TupleArray)
        return makeValue(
            assert_cast<const ColumnTuple &>(*column).getColumn(index),
            row,
            *assert_cast<const DataTypeTuple &>(*type).getElement(index),
            array.in_row);
    const auto & column_array = assert_cast<const ColumnArray &>(*column);
    return makeValue(
        column_array.getData(),
        column_array.getOffsets()[static_cast<ssize_t>(row) - 1] + index,
        *assert_cast<const DataTypeArray &>(*type).getNestedType(),
        array.in_row);
}

void Document::setCurrentMember(const Node & object, ObjectCursor & cursor) const
{
    if (cursor.paths_it->end())
    {
        cursor.at_end = true;
        return;
    }
    cursor.current_path = cursor.paths_it->getCurrentPath();
    size_t dot = cursor.current_path.find('.', object.value.paths.prefix_size);
    cursor.sub_object_prefix_size = dot == std::string_view::npos ? 0 : dot + 1;
}

void Document::skipNullTupleElements(const Node & object, ObjectCursor & cursor) const
{
    if (format_settings->json.skip_null_value_in_named_tuples)
    {
        const auto & [column, type, row] = object.value.column;
        const auto & column_tuple = assert_cast<const ColumnTuple &>(*column);
        while (cursor.position != cursor.end_position && column_tuple.getColumn(cursor.position).isNullAt(row))
            ++cursor.position;
    }
    cursor.at_end = cursor.position == cursor.end_position;
}

ObjectCursor Document::objectBegin(const Node & object)
{
    ObjectCursor cursor;
    switch (object.kind)
    {
        case Node::Kind::Paths:
        {
            const auto & [view, row, prefix_data, prefix_size] = object.value.paths;
            cursor.paths_it.emplace(*view->column, row, skip_null_typed_paths, std::string_view(prefix_data, prefix_size));
            setCurrentMember(object, cursor);
            break;
        }
        case Node::Kind::TupleObject:
        {
            cursor.end_position = assert_cast<const DataTypeTuple &>(*object.value.column.type).getElements().size();
            skipNullTupleElements(object, cursor);
            break;
        }
        case Node::Kind::MapObject:
        {
            const auto & [column, type, row] = object.value.column;
            const auto & offsets = assert_cast<const ColumnMap &>(*column).getNestedColumn().getOffsets();
            cursor.position = offsets[static_cast<ssize_t>(row) - 1];
            cursor.end_position = offsets[row];
            cursor.at_end = cursor.position == cursor.end_position;
            break;
        }
        default:
            cursor.at_end = true;
            break;
    }
    return cursor;
}

void Document::objectNext(const Node & object, ObjectCursor & cursor)
{
    ++cursor.position;
    switch (object.kind)
    {
        case Node::Kind::Paths:
        {
            if (cursor.sub_object_prefix_size)
            {
                /// All the paths of a sub-object follow each other.
                std::string_view sub_object_prefix = cursor.current_path.substr(0, cursor.sub_object_prefix_size);
                do
                    cursor.paths_it->next();
                while (!cursor.paths_it->end() && cursor.paths_it->getCurrentPath().starts_with(sub_object_prefix));
            }
            else
                cursor.paths_it->next();
            setCurrentMember(object, cursor);
            break;
        }
        case Node::Kind::TupleObject:
            skipNullTupleElements(object, cursor);
            break;
        default:
            cursor.at_end = cursor.position == cursor.end_position;
            break;
    }
}

std::string_view Document::getKey(std::string_view path_component)
{
    /// A path keeps a key escaped with `json_type_escape_dots_in_keys`, and the document has it unescaped.
    if (!escape_dots_in_keys || !path_component.contains('%'))
        return path_component;
    auto & str = newString();
    auto key = unescapeDotInJSONKey(String(path_component));
    str.assign(key.data(), key.size());
    return str;
}

std::string_view Document::objectKey(const Node & object, const ObjectCursor & cursor)
{
    switch (object.kind)
    {
        case Node::Kind::Paths:
        {
            size_t prefix_size = object.value.paths.prefix_size;
            size_t end = cursor.sub_object_prefix_size ? cursor.sub_object_prefix_size - 1 : cursor.current_path.size();
            return getKey(cursor.current_path.substr(prefix_size, end - prefix_size));
        }
        case Node::Kind::TupleObject:
            return assert_cast<const DataTypeTuple &>(*object.value.column.type).getElementNames()[cursor.position];
        default:
        {
            const auto & [column, type, row] = object.value.column;
            const auto & keys = assert_cast<const ColumnMap &>(*column).getNestedData().getColumn(0);
            const auto & key_type = assert_cast<const DataTypeMap &>(*type).getKeyType();
            if (isString(removeLowCardinality(key_type)))
                return keys.getDataAt(cursor.position);
            /// The document writes the key as the text of the value, see `SerializationMap::serializeTextJSON`.
            return writeText(keys, cursor.position, *key_type, false, object.in_row);
        }
    }
}

Node Document::objectValue(const Node & object, const ObjectCursor & cursor)
{
    switch (object.kind)
    {
        case Node::Kind::Paths:
        {
            const auto & [view, row, prefix_data, prefix_size] = object.value.paths;
            if (cursor.sub_object_prefix_size)
                return makePaths(*view, row, cursor.current_path.substr(0, cursor.sub_object_prefix_size));

            auto path_info = cursor.paths_it->getCurrentPathInfo(/*materialize_shared_data_value=*/ false);
            if (path_info.type == ColumnObject::SortedPathsIterator::PathType::SHARED_DATA)
            {
                auto result = makeEncoded(cursor.paths_it->getCurrentSharedDataValue());
                result.in_row = view->in_row;
                return result;
            }

            size_t index = view->findPath(cursor.current_path);
            if (index == view->paths.size())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Path {} is not found in a JSON column", cursor.current_path);
            return makePathValue(*view, index, row);
        }
        case Node::Kind::TupleObject:
        {
            const auto & [column, type, row] = object.value.column;
            return makeValue(
                assert_cast<const ColumnTuple &>(*column).getColumn(cursor.position),
                row,
                *assert_cast<const DataTypeTuple &>(*type).getElement(cursor.position),
                object.in_row);
        }
        default:
        {
            const auto & [column, type, row] = object.value.column;
            return makeValue(
                assert_cast<const ColumnMap &>(*column).getNestedData().getColumn(1),
                cursor.position,
                *assert_cast<const DataTypeMap &>(*type).getValueType(),
                object.in_row);
        }
    }
}

size_t Document::objectSize(const Node & object)
{
    size_t result = 0;
    for (auto cursor = objectBegin(object); !cursor.at_end; objectNext(object, cursor))
        ++result;
    return result;
}

bool Document::objectFind(const Node & object, std::string_view key, Node & result)
{
    /// With `json_type_escape_dots_in_keys` the document has a `%` where the path has `%` or `%25`, so several paths can give one key.
    if (object.kind == Node::Kind::Paths && !(escape_dots_in_keys && key.contains('%')))
        return findMember(object, key, result);

    for (auto cursor = objectBegin(object); !cursor.at_end; objectNext(object, cursor))
    {
        if (objectKey(object, cursor) == key)
        {
            result = objectValue(object, cursor);
            return true;
        }
    }
    return false;
}

const Lookup & Document::getLookup(const ObjectView & view, std::string_view prefix, std::string_view key) const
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
        lookup.impossible = false;
        lookup.path_with_dot.append(escapeDotInJSONKey(String(key)));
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

/// The first member with the key: the value at the path if there is one, otherwise the sub-object of the paths under it,
/// because the document writes a value before a sub-object with the same key.
bool Document::findMember(const Node & object, std::string_view key, Node & result)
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
            result = makeEncoded(view.shared_data_values->getDataAt(index));
            result.in_row = view.in_row;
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

}

template <typename TextParser>
ObjectColumnJSONParser<TextParser>::ObjectColumnJSONParser() = default;

template <typename TextParser>
ObjectColumnJSONParser<TextParser>::~ObjectColumnJSONParser() = default;

template <typename TextParser>
void ObjectColumnJSONParser<TextParser>::prepare(const ColumnObject & column, const DataTypeObject & type, const FormatSettings & format_settings)
{
    row_used = false;
    resolved.clear();
    used_text_parsers = 0;
    document.prepare(column, type, format_settings);
}

template <typename TextParser>
typename ObjectColumnJSONParser<TextParser>::Element ObjectColumnJSONParser<TextParser>::getDocument(size_t row)
{
    if (row_used)
    {
        row_used = false;
        resolved.clear();
        used_text_parsers = 0;
    }
    return Element(this, document.startRow(row));
}

template <typename TextParser>
const typename ObjectColumnJSONParser<TextParser>::Element & ObjectColumnJSONParser<TextParser>::resolve(const Element & element)
{
    const char * key = element.node.value.string.data;
    if (auto it = resolved.find(key); it != resolved.end())
        return it->second;
    row_used = true;

    Node node = element.node;
    if (node.kind == Kind::Encoded)
        node = document.decode(node);

    Element result(this, node);
    if (node.kind == Kind::Text)
    {
        if constexpr (std::is_same_v<TextParser, DummyJSONParser>)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "A value of this type in a JSON column needs a JSON parser, and there is none in this build");
        else
        {
            /// The elements of a parser live until its next `parse`, so every value of a row takes its own parser.
            if (used_text_parsers == text_parsers.size())
                text_parsers.emplace_back(std::make_unique<TextParser>());
            auto & text_parser = *text_parsers[used_text_parsers++];
            typename TextParser::Element text;
            if (!text_parser.parse(std::string_view(node.value.string.data, node.value.string.size), text))
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Cannot parse the JSON text of a value of a JSON column: {}",
                    std::string_view(node.value.string.data, node.value.string.size));
            result = wrap(text);
        }
    }
    return resolved.emplace(key, result).first->second;
}

template <typename TextParser>
bool ObjectColumnJSONParser<TextParser>::keysEqualCaseInsensitive(std::string_view left, std::string_view right)
{
    if (left.size() != right.size())
        return false;

    if constexpr (non_negative_integers_are_unsigned)
    {
        /// As `RapidJSONParser::Object::findCaseInsensitive`: every byte.
        for (size_t i = 0; i != left.size(); ++i)
        {
            if (!equalsCaseInsensitive(left[i], right[i]))
                return false;
        }
        return true;
    }
    else
    {
        /// As `strncasecmp`, which simdjson uses: up to the first zero byte.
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
}

#if USE_SIMDJSON
template class ObjectColumnJSONParser<SimdJSONParser>;
#endif

#if USE_RAPIDJSON
template class ObjectColumnJSONParser<RapidJSONParser>;
#else
template class ObjectColumnJSONParser<DummyJSONParser>;
#endif

}
