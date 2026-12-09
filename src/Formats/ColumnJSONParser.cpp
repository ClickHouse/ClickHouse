#include <Formats/ColumnJSONParser.h>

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
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/quoteString.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

void appendJSONKeyPathComponents(std::string_view key, bool escape_dots_in_keys, VectorWithMemoryTracking<String> & components)
{
    if (escape_dots_in_keys)
    {
        components.push_back(escapeDotInJSONKey(String(key)));
        return;
    }

    size_t begin = 0;
    while (true)
    {
        size_t dot = key.find('.', begin);
        if (dot == std::string_view::npos)
        {
            components.emplace_back(key.substr(begin));
            return;
        }
        components.emplace_back(key.substr(begin, dot - begin));
        begin = dot + 1;
    }
}

namespace
{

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

/// The paths under a typed path of another type are paths of the same column.
bool isJSONFunctionPathPrefixEnd(const IDataType & type)
{
    switch (removeNullable(removeLowCardinality(type.getPtr()))->getTypeId())
    {
        case TypeIndex::Object:
        case TypeIndex::Map:
        case TypeIndex::Tuple:
        case TypeIndex::Array:
        case TypeIndex::Variant:
        case TypeIndex::Dynamic:
            return true;
        default:
            return false;
    }
}

}

size_t resolveJSONFunctionPathPrefix(const DataTypeObject & type, std::span<const String> components, bool case_insensitive)
{
    const auto & typed_paths = type.getTypedPaths();
    if (typed_paths.empty())
        return components.size();

    String path;
    for (size_t i = 0; i != components.size(); ++i)
    {
        if (i)
            path += '.';
        path += components[i];
        if (case_insensitive)
        {
            for (const auto & [typed_path, typed_type] : typed_paths)
            {
                if (equalsCaseInsensitive(typed_path, path) && isJSONFunctionPathPrefixEnd(*typed_type))
                    return i + 1;
            }
        }
        else
        {
            auto it = typed_paths.find(path);
            if (it != typed_paths.end() && isJSONFunctionPathPrefixEnd(*it->second))
                return i + 1;
        }
    }
    return components.size();
}

namespace
{

bool isBoolType(const IDataType & type)
{
    const auto * custom_name = type.getCustomName();
    return custom_name && (custom_name->getName() == "Bool" || isSimpleAggregateFunctionOfBool(type));
}

String joinPathComponents(std::span<const String> components)
{
    String result;
    for (size_t i = 0; i != components.size(); ++i)
    {
        if (i)
            result += '.';
        result += components[i];
    }
    return result;
}

}

/// The part of the lookup of a key in an object of `ColumnObject` rows that does not depend on the row.
struct ColumnJSONParser::Lookup
{
    bool filled = false;
    StringWithMemoryTracking prefix;
    StringWithMemoryTracking key;
    /// The key reaches the typed path with this index; the rest of the key, if any, is looked up in its value.
    std::optional<size_t> typed_path;
    bool has_rest = false;
    StringWithMemoryTracking rest;
    /// With a rest: the typed path and `.`; otherwise the prefix, the key as a path, and `.`.
    StringWithMemoryTracking path_with_dot;
    /// The dynamic path of the key, if any.
    std::optional<size_t> literal;
    /// The typed and dynamic paths under the path.
    size_t sub_object_begin = 0;
    size_t sub_object_end = 0;
    /// A typed path under the path, which makes the sub-object present in every row unless `skip_null_typed_paths`.
    std::optional<size_t> sub_object_typed_path;
};

/// A `ColumnObject`: its typed and dynamic paths in sorted order, and its shared data.
struct ColumnJSONParser::ObjectView
{
    struct Path
    {
        std::string_view path;
        const IColumn * column;
        const IDataType * type;
        /// A typed path is present also where it is NULL unless `skip_null_typed_paths`, a dynamic path is absent there.
        bool is_typed;
        /// Of a `Dynamic` column, looked up once.
        std::optional<ColumnVariant::Discriminator> shared_variant_discriminator;
    };

    bool isPresent(const Path & path, size_t row) const
    {
        if (path.is_typed && !skip_null_typed_paths)
            return true;
        return !path.column->isNullAt(row);
    }

    std::string_view getSharedDataPath(size_t index) const { return shared_data_paths->getDataAt(index); }

    std::pair<size_t, size_t> getSharedDataRange(size_t row) const
    {
        return {(*shared_data_offsets)[static_cast<ssize_t>(row) - 1], (*shared_data_offsets)[row]};
    }

    /// The index of `path` in `paths`, if it is there.
    std::optional<size_t> findPath(std::string_view path) const
    {
        auto it = std::lower_bound(
            paths.begin(), paths.end(), path, [](const Path & left, std::string_view right) { return left.path < right; });
        if (it != paths.end() && it->path == path)
            return static_cast<size_t>(it - paths.begin());
        return {};
    }

    const ColumnObject * column = nullptr;
    const DataTypeObject * type = nullptr;
    VectorWithMemoryTracking<Path> paths;
    const ColumnString * shared_data_paths = nullptr;
    const ColumnString * shared_data_values = nullptr;
    const PaddedPODArray<UInt64> * shared_data_offsets = nullptr;
    DataTypePtr dynamic_type;
    bool in_scratch = false;
    /// `type_json_skip_null_typed_paths`: a typed path is absent where it is NULL.
    bool skip_null_typed_paths = false;

    /// Of a few keys, so that a constant key is looked up once per block.
    mutable std::array<Lookup, 4> lookups;
    mutable size_t next_lookup = 0;
};

struct ColumnJSONParser::DecodedValue
{
    DataTypePtr type;
    ColumnPtr column;
};

struct ColumnJSONParser::SubObject
{
    DataTypePtr type;
    ColumnPtr column;
};

ColumnJSONParser::ColumnJSONParser() = default;
ColumnJSONParser::~ColumnJSONParser() = default;

void ColumnJSONParser::prepare(const IColumn & column, const IDataType & type, const FormatSettings & format_settings_)
{
    format_settings = &format_settings_;
    escape_dots_in_keys = format_settings_.json.json_type_escape_dots_in_keys;
    skip_null_typed_paths = format_settings_.json.type_json_skip_null_typed_paths;
    clearRow();
    views.clear();
    serializations.clear();
    type_names.clear();
    sub_objects.clear();
    document_column = &column;
    document_type = &type;
}

ColumnJSONParser::Element ColumnJSONParser::getDocument(size_t row)
{
    clearRow();
    return makeValue(*document_column, row, *document_type, false);
}

void ColumnJSONParser::clearRow()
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
    if (!row_sub_objects.empty())
        row_sub_objects.clear();
}

const ColumnJSONParser::ObjectView & ColumnJSONParser::getView(const ColumnObject & column, const DataTypeObject & type, bool in_scratch)
{
    auto & map = in_scratch ? row_views : views;
    if (auto it = map.find(&column); it != map.end())
        return *it->second;
    has_row_scratch |= in_scratch;

    auto view_holder = std::make_unique<ObjectView>();
    auto & view = *view_holder;
    view.column = &column;
    view.type = &type;
    view.in_scratch = in_scratch;
    view.skip_null_typed_paths = skip_null_typed_paths;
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
        view.paths.push_back({path, path_column.get(), typed_path_types.at(path).get(), true, get_shared_variant_discriminator(*path_column)});
    for (const auto & [path, path_column] : column.getDynamicPathsPtrs())
        view.paths.push_back({path, path_column, view.dynamic_type.get(), false, path_column->getSharedVariantDiscriminator()});
    std::sort(view.paths.begin(), view.paths.end(), [](const auto & left, const auto & right) { return left.path < right.path; });

    std::tie(view.shared_data_paths, view.shared_data_values) = column.getSharedDataPathsAndValues();
    view.shared_data_offsets = &column.getSharedDataOffsets();
    return *map.emplace(&column, std::move(view_holder)).first->second;
}

ColumnJSONParser::Element ColumnJSONParser::makePaths(const ObjectView & view, size_t row, std::string_view prefix)
{
    Element result;
    result.parser = this;
    result.kind = Element::Kind::Paths;
    result.value.paths = {&view, row, prefix.data(), prefix.size()};
    result.in_scratch = view.in_scratch;
    return result;
}

ColumnJSONParser::Element ColumnJSONParser::makeValue(const IColumn & column, size_t row, const IDataType & type, bool in_scratch)
{
    Element result;
    result.parser = this;
    result.in_scratch = in_scratch;
    result.source = {&column, &type, row};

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
            result = makeValue(
                *column_lc.getDictionary().getNestedNotNullableColumn(), column_lc.getIndexes().getUInt(row), *dictionary_type, in_scratch);
            result.low_cardinality_source = {&column, &type, row};
            return result;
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
            result.kind = Element::Kind::ArrayColumn;
            return result;
        case TypeIndex::Tuple:
            result.kind = assert_cast<const DataTypeTuple &>(type).hasExplicitNames() ? Element::Kind::TupleObject : Element::Kind::TupleArray;
            return result;
        case TypeIndex::Map:
            result.kind = Element::Kind::MapObject;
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
            UInt8 value = assert_cast<const ColumnUInt8 &>(column).getData()[row];
            if (isBoolType(type))
            {
                result.kind = Element::Kind::Bool;
                result.value.boolean = value != 0;
                return result;
            }
            result.kind = Element::Kind::UInt64;
            result.value.uint64 = value;
            return result;
        }
        case TypeIndex::UInt16:
            result.kind = Element::Kind::UInt64;
            result.value.uint64 = assert_cast<const ColumnUInt16 &>(column).getData()[row];
            return result;
        case TypeIndex::UInt32:
            result.kind = Element::Kind::UInt64;
            result.value.uint64 = assert_cast<const ColumnUInt32 &>(column).getData()[row];
            return result;
        case TypeIndex::UInt64:
            result.kind = Element::Kind::UInt64;
            result.value.uint64 = assert_cast<const ColumnUInt64 &>(column).getData()[row];
            return result;
        case TypeIndex::Int8:
            result.kind = Element::Kind::Int64;
            result.value.int64 = assert_cast<const ColumnInt8 &>(column).getData()[row];
            return result;
        case TypeIndex::Int16:
            result.kind = Element::Kind::Int64;
            result.value.int64 = assert_cast<const ColumnInt16 &>(column).getData()[row];
            return result;
        case TypeIndex::Int32:
            result.kind = Element::Kind::Int64;
            result.value.int64 = assert_cast<const ColumnInt32 &>(column).getData()[row];
            return result;
        case TypeIndex::Int64:
            result.kind = Element::Kind::Int64;
            result.value.int64 = assert_cast<const ColumnInt64 &>(column).getData()[row];
            return result;
        case TypeIndex::Float64:
            result.kind = Element::Kind::Double;
            result.value.float64 = assert_cast<const ColumnFloat64 &>(column).getData()[row];
            return result;
        case TypeIndex::BFloat16:
        case TypeIndex::Float32:
        case TypeIndex::UInt128:
        case TypeIndex::UInt256:
        case TypeIndex::UInt512:
        case TypeIndex::Int128:
        case TypeIndex::Int256:
        case TypeIndex::Int512:
        case TypeIndex::Decimal32:
        case TypeIndex::Decimal64:
        case TypeIndex::Decimal128:
        case TypeIndex::Decimal256:
        case TypeIndex::Decimal512:
            result.kind = Element::Kind::StoredDouble;
            return result;
        default:
            result.kind = Element::Kind::StoredString;
            return result;
    }
}

ColumnJSONParser::Element ColumnJSONParser::makeDynamicValue(
    const ColumnDynamic & column, size_t row, ColumnVariant::Discriminator shared_variant_discriminator, bool in_scratch)
{
    Element result;
    result.parser = this;
    result.in_scratch = in_scratch;

    const auto & column_variant = column.getVariantColumn();
    auto discriminator = column_variant.globalDiscriminatorAt(row);
    if (discriminator != ColumnVariant::NULL_DISCRIMINATOR)
    {
        size_t offset = column_variant.offsetAt(row);
        if (discriminator == shared_variant_discriminator)
        {
            auto data = column_variant.getVariantByGlobalDiscriminator(discriminator).getDataAt(offset);
            result.kind = Element::Kind::Encoded;
            result.value.string = {data.data(), data.size()};
        }
        else
        {
            result = makeValue(
                column_variant.getVariantByGlobalDiscriminator(discriminator),
                offset,
                *assert_cast<const DataTypeVariant &>(*column.getVariantInfo().variant_type).getVariants()[discriminator],
                in_scratch);
        }
    }

    result.dynamic_column = &column;
    result.dynamic_row = row;
    return result;
}

ColumnJSONParser::Element ColumnJSONParser::makePathValue(const ObjectView & view, size_t index, size_t row)
{
    const auto & path = view.paths[index];
    if (path.shared_variant_discriminator)
        return makeDynamicValue(assert_cast<const ColumnDynamic &>(*path.column), row, *path.shared_variant_discriminator, view.in_scratch);
    return makeValue(*path.column, row, *path.type, view.in_scratch);
}

ColumnJSONParser::Element ColumnJSONParser::makeSharedDataValue(const ObjectView & view, size_t index)
{
    auto data = view.shared_data_values->getDataAt(index);
    Element result;
    result.parser = this;
    result.kind = Element::Kind::Encoded;
    result.value.string = {data.data(), data.size()};
    result.in_scratch = view.in_scratch;
    return result;
}

const ColumnJSONParser::Element & ColumnJSONParser::decode(const Element & encoded)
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
        /// The string stays in the encoded value, whose address does not change while the column lives.
        ++buf.position();
        UInt64 size = 0;
        readVarUInt(size, buf);
        if (buf.available() < size)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot read a String value of a JSON column: the value is truncated");
        result.kind = Element::Kind::String;
        result.value.string = {buf.position(), size};
        result.source.type = getSimpleDataTypesCache().getElement(binary_type_index).type.get();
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

double ColumnJSONParser::toDouble(const Element & element)
{
    const auto & [column, type, row] = element.source;
    switch (type->getTypeId())
    {
        case TypeIndex::BFloat16:
            return static_cast<double>(assert_cast<const ColumnBFloat16 &>(*column).getData()[row]);
        case TypeIndex::Float32:
            return static_cast<double>(assert_cast<const ColumnFloat32 &>(*column).getData()[row]);
        case TypeIndex::UInt128:
            return static_cast<double>(assert_cast<const ColumnUInt128 &>(*column).getData()[row]);
        case TypeIndex::UInt256:
            return static_cast<double>(assert_cast<const ColumnUInt256 &>(*column).getData()[row]);
        case TypeIndex::UInt512:
            return static_cast<double>(assert_cast<const ColumnUInt512 &>(*column).getData()[row]);
        case TypeIndex::Int128:
            return static_cast<double>(assert_cast<const ColumnInt128 &>(*column).getData()[row]);
        case TypeIndex::Int256:
            return static_cast<double>(assert_cast<const ColumnInt256 &>(*column).getData()[row]);
        case TypeIndex::Int512:
            return static_cast<double>(assert_cast<const ColumnInt512 &>(*column).getData()[row]);
        case TypeIndex::Decimal32:
            return DecimalUtils::convertTo<Float64>(assert_cast<const ColumnDecimal<Decimal32> &>(*column).getData()[row], getDecimalScale(*type));
        case TypeIndex::Decimal64:
            return DecimalUtils::convertTo<Float64>(assert_cast<const ColumnDecimal<Decimal64> &>(*column).getData()[row], getDecimalScale(*type));
        case TypeIndex::Decimal128:
            return DecimalUtils::convertTo<Float64>(assert_cast<const ColumnDecimal<Decimal128> &>(*column).getData()[row], getDecimalScale(*type));
        case TypeIndex::Decimal256:
            return DecimalUtils::convertTo<Float64>(assert_cast<const ColumnDecimal<Decimal256> &>(*column).getData()[row], getDecimalScale(*type));
        case TypeIndex::Decimal512:
            return DecimalUtils::convertTo<Float64>(assert_cast<const ColumnDecimal<Decimal512> &>(*column).getData()[row], getDecimalScale(*type));
        default:
            return 0;
    }
}

const ISerialization & ColumnJSONParser::getSerialization(const IDataType & type, bool in_scratch)
{
    /// A decoded type lives until the next row, and another one can take its address.
    has_row_scratch |= in_scratch;
    auto & serialization = (in_scratch ? row_serializations : serializations)[&type];
    if (!serialization)
        serialization = type.getDefaultSerialization();
    return *serialization;
}

std::string_view ColumnJSONParser::writeText(const IColumn & column, size_t row, const IDataType & type, bool in_scratch)
{
    const auto & serialization = getSerialization(type, in_scratch);
    has_row_scratch = true;
    auto & str = strings.emplace_back();
    WriteBufferFromStringWithMemoryTracking out(str);
    serialization.serializeText(column, row, out, *format_settings);
    out.finalize();
    return str;
}

std::string_view ColumnJSONParser::toString(const Element & element)
{
    const auto & [column, type, row] = element.source;
    if (const auto * enum8 = typeid_cast<const DataTypeEnum8 *>(type))
        return enum8->getNameForValue(assert_cast<const ColumnInt8 &>(*column).getData()[row]);
    if (const auto * enum16 = typeid_cast<const DataTypeEnum16 *>(type))
        return enum16->getNameForValue(assert_cast<const ColumnInt16 &>(*column).getData()[row]);
    return writeText(*column, row, *type, element.in_scratch);
}

bool ColumnJSONParser::writeStoredValueAsJSON(const Element & element, WriteBuffer & buf, const FormatSettings & settings)
{
    if (element.kind == Element::Kind::Encoded)
        return writeStoredValueAsJSON(element.resolve(), buf, settings);
    if (element.kind != Element::Kind::StoredDouble && element.kind != Element::Kind::StoredString)
        return false;

    const auto & [column, type, row] = element.source;
    getSerialization(*type, element.in_scratch).serializeTextJSON(*column, row, buf, settings);
    return true;
}

void ColumnJSONParser::insertValueIntoDynamic(const IColumn & column, size_t row, const IDataType & type, bool in_scratch, ColumnDynamic & dest)
{
    String type_name;
    if (in_scratch)
        type_name = type.getName();
    else
    {
        auto & cached_name = type_names[&type];
        if (cached_name.empty())
            cached_name = type.getName();
        type_name = cached_name;
    }

    auto type_ptr = type.getPtr();
    if (dest.addNewVariant(type_ptr, type_name))
    {
        auto discriminator = dest.getVariantInfo().variant_name_to_discriminator.at(type_name);
        dest.getVariantColumn().insertIntoVariantFrom(discriminator, column, row);
    }
    else
    {
        dest.insertValueIntoSharedVariant(column, type_ptr, type_name, row);
    }
}

void ColumnJSONParser::insertLowCardinalityValueIntoDynamic(const Element & element, ColumnDynamic & dest)
{
    const auto & low_cardinality_type = assert_cast<const DataTypeLowCardinality &>(*element.low_cardinality_source.type);
    const auto & [column, type, row] = element.source;
    /// `Dynamic` holds `LowCardinality` of the dictionary type without `Nullable`.
    DataTypePtr variant_type = low_cardinality_type.isLowCardinalityNullable()
        ? std::make_shared<DataTypeLowCardinality>(type->getPtr())
        : low_cardinality_type.getPtr();
    String variant_name = variant_type->getName();
    if (!dest.addNewVariant(variant_type, variant_name))
    {
        insertValueIntoDynamic(*column, row, *type, element.in_scratch, dest);
        return;
    }

    auto discriminator = dest.getVariantInfo().variant_name_to_discriminator.at(variant_name);
    auto & variant_column = dest.getVariantColumn();
    auto & variant = assert_cast<ColumnLowCardinality &>(variant_column.getVariantByGlobalDiscriminator(discriminator));
    variant.insertFromFullColumn(*column, row);
    variant_column.getOffsets().push_back(variant.size() - 1);
    variant_column.getLocalDiscriminators().push_back(variant_column.localDiscriminatorByGlobal(discriminator));
}

void ColumnJSONParser::insertIntoDynamic(const Element & element, ColumnDynamic & dest)
{
    if (element.dynamic_column)
    {
        dest.insertFrom(*element.dynamic_column, element.dynamic_row);
        return;
    }

    switch (element.kind)
    {
        case Element::Kind::Null:
            dest.insertDefault();
            return;
        case Element::Kind::Encoded:
            insertIntoDynamic(element.resolve(), dest);
            return;
        case Element::Kind::String:
        {
            /// A string decoded from the shared data has no column.
            if (!element.source.column)
            {
                auto column = ColumnString::create();
                column->insertData(element.value.string.data, element.value.string.size);
                insertValueIntoDynamic(*column, 0, *element.source.type, false, dest);
                return;
            }
            break;
        }
        default:
            break;
    }

    if (element.low_cardinality_source.column)
    {
        insertLowCardinalityValueIntoDynamic(element, dest);
        return;
    }

    switch (element.kind)
    {
        case Element::Kind::Paths:
        {
            const auto & [view, row, prefix_data, prefix_size] = element.value.paths;
            if (!prefix_size)
            {
                insertValueIntoDynamic(*view->column, row, *view->type, view->in_scratch, dest);
                return;
            }

            /// The value of a sub-object is the value of the sub-object subcolumn, as the accessor `json.^a` reads it.
            auto & map = view->in_scratch ? row_sub_objects : sub_objects;
            has_row_scratch |= view->in_scratch;
            std::string_view prefix(prefix_data, prefix_size - 1);
            auto & sub_object = map[{view, String(prefix)}];
            if (!sub_object)
            {
                String name = String(1, DataTypeObject::SUB_OBJECT_SUBCOLUMN_PREFIX) + backQuote(prefix);
                sub_object = std::make_unique<SubObject>();
                sub_object->type = view->type->getSubcolumnType(name);
                sub_object->column = view->type->getSubcolumn(name, view->column->getPtr());
            }
            insertValueIntoDynamic(*sub_object->column, row, *sub_object->type, view->in_scratch, dest);
            return;
        }
        default:
            break;
    }

    const auto & [column, type, row] = element.source;
    insertValueIntoDynamic(*column, row, *type, element.in_scratch, dest);
}

std::string_view ColumnJSONParser::getKey(std::string_view path_component)
{
    /// A path stores a key with dots escaped where `json_type_escape_dots_in_keys` is enabled.
    if (!escape_dots_in_keys || !path_component.contains('%'))
        return path_component;
    has_row_scratch = true;
    auto & str = strings.emplace_back();
    auto key = unescapeDotInJSONKey(String(path_component));
    str.assign(key.data(), key.size());
    return str;
}

const ColumnJSONParser::Lookup & ColumnJSONParser::getLookup(const ObjectView & view, std::string_view prefix, std::string_view key)
{
    for (const auto & lookup : view.lookups)
    {
        if (lookup.filled && lookup.key.size() == key.size() && lookup.prefix.size() == prefix.size() && lookup.key == key
            && lookup.prefix == prefix)
            return lookup;
    }

    auto & lookup = view.lookups[view.next_lookup];
    view.next_lookup = (view.next_lookup + 1) % view.lookups.size();
    lookup = {};
    lookup.prefix.assign(prefix);
    lookup.key.assign(key);

    VectorWithMemoryTracking<String> components;
    if (!prefix.empty())
        appendJSONKeyPathComponents(prefix.substr(0, prefix.size() - 1), /*escape_dots_in_keys=*/ false, components);
    size_t prefix_components = components.size();
    appendJSONKeyPathComponents(key, escape_dots_in_keys, components);

    size_t resolved = resolveJSONFunctionPathPrefix(*view.type, components);
    size_t path_components = components.size();
    if (resolved > prefix_components)
    {
        auto typed_path = view.findPath(joinPathComponents(std::span(components).first(resolved)));
        if (typed_path && view.paths[*typed_path].is_typed)
        {
            lookup.typed_path = typed_path;
            lookup.has_rest = resolved != components.size();
            if (lookup.has_rest)
            {
                lookup.rest.assign(joinPathComponents(std::span(components).subspan(resolved)));
                path_components = resolved;
            }
        }
    }

    lookup.path_with_dot.assign(joinPathComponents(std::span(components).first(path_components)));
    lookup.path_with_dot += '.';
    std::string_view path_with_dot = lookup.path_with_dot;
    std::string_view path = path_with_dot.substr(0, path_with_dot.size() - 1);

    auto less = [](const ObjectView::Path & left, std::string_view right) { return left.path < right; };
    auto it = std::lower_bound(view.paths.begin(), view.paths.end(), path, less);
    if (!lookup.typed_path && it != view.paths.end() && it->path == path)
        lookup.literal = static_cast<size_t>(it - view.paths.begin());

    auto sub_object_begin = std::lower_bound(it, view.paths.end(), path_with_dot, less);
    auto sub_object_end = std::partition_point(
        sub_object_begin, view.paths.end(), [&](const ObjectView::Path & entry) { return entry.path.starts_with(path_with_dot); });
    lookup.sub_object_begin = static_cast<size_t>(sub_object_begin - view.paths.begin());
    lookup.sub_object_end = static_cast<size_t>(sub_object_end - view.paths.begin());
    for (size_t i = lookup.sub_object_begin; i != lookup.sub_object_end; ++i)
    {
        if (view.paths[i].is_typed)
        {
            lookup.sub_object_typed_path = i;
            break;
        }
    }
    lookup.filled = true;
    return lookup;
}

bool ColumnJSONParser::hasValueAtPath(const ObjectView & view, size_t row, std::string_view path) const
{
    if (auto index = view.findPath(path))
        return view.isPresent(view.paths[*index], row);

    auto [shared_data_begin, shared_data_end] = view.getSharedDataRange(row);
    if (shared_data_begin == shared_data_end)
        return false;
    size_t index = ColumnObject::findPathLowerBoundInSharedData(path, *view.shared_data_paths, shared_data_begin, shared_data_end);
    return index != shared_data_end && view.getSharedDataPath(index) == path;
}

/// What the accessor `json.@path` reads: the value of a typed path; otherwise the value at the path if there is one, otherwise
/// the sub-object under the path if it is not empty. With `skip_null_typed_paths` a NULL typed value is not a value.
bool ColumnJSONParser::findMember(const Element & object, std::string_view key, Element & result)
{
    const auto & [view_ptr, row, prefix_data, prefix_size] = object.value.paths;
    const auto & view = *view_ptr;
    const auto & lookup = getLookup(view, {prefix_data, prefix_size}, key);

    if (lookup.typed_path && view.isPresent(view.paths[*lookup.typed_path], row))
    {
        auto value = makePathValue(view, *lookup.typed_path, row);
        if (!lookup.has_rest)
        {
            result = value;
            return true;
        }

        /// The lookup can be evicted by the lookups in the value.
        String rest(lookup.rest);
        return value.isObject() && value.getObject().find(rest, result);
    }

    if (lookup.has_rest)
    {
        Element sub_object;
        if (!findSubObject(view, row, lookup, sub_object))
            return false;
        String rest(lookup.rest);
        return sub_object.getObject().find(rest, result);
    }

    std::string_view path_with_dot = lookup.path_with_dot;
    std::string_view path = path_with_dot.substr(0, path_with_dot.size() - 1);

    if (lookup.literal && view.isPresent(view.paths[*lookup.literal], row))
    {
        result = makePathValue(view, *lookup.literal, row);
        return true;
    }

    auto [shared_data_begin, shared_data_end] = view.getSharedDataRange(row);

    /// A typed or dynamic path is never in the shared data.
    if (!lookup.literal && !lookup.typed_path && shared_data_begin != shared_data_end)
    {
        size_t index = ColumnObject::findPathLowerBoundInSharedData(path, *view.shared_data_paths, shared_data_begin, shared_data_end);
        if (index != shared_data_end && view.getSharedDataPath(index) == path)
        {
            result = makeSharedDataValue(view, index);
            return true;
        }
    }

    return findSubObject(view, row, lookup, result);
}

bool ColumnJSONParser::findSubObject(const ObjectView & view, size_t row, const Lookup & lookup, Element & result)
{
    std::string_view path_with_dot = lookup.path_with_dot;

    if (lookup.sub_object_typed_path && !view.skip_null_typed_paths)
    {
        result = makePaths(view, row, view.paths[*lookup.sub_object_typed_path].path.substr(0, path_with_dot.size()));
        return true;
    }

    for (size_t i = lookup.sub_object_begin; i != lookup.sub_object_end; ++i)
    {
        if (view.isPresent(view.paths[i], row))
        {
            result = makePaths(view, row, view.paths[i].path.substr(0, path_with_dot.size()));
            return true;
        }
    }

    auto [shared_data_begin, shared_data_end] = view.getSharedDataRange(row);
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

const ColumnJSONParser::Element & ColumnJSONParser::Element::resolve() const
{
    return parser->decode(*this);
}

double ColumnJSONParser::Element::getDoubleSlow() const
{
    switch (kind)
    {
        case Kind::Encoded:
            return resolve().getDouble();
        case Kind::StoredDouble:
            return parser->toDouble(*this);
        case Kind::Int64:
            return static_cast<double>(value.int64);
        case Kind::UInt64:
            return static_cast<double>(value.uint64);
        default:
            return 0;
    }
}

std::string_view ColumnJSONParser::Element::getStringSlow() const
{
    switch (kind)
    {
        case Kind::Encoded:
            return resolve().getString();
        case Kind::StoredString:
            return parser->toString(*this);
        default:
            return {};
    }
}

bool ColumnJSONParser::Element::getStoredValue(const IColumn *& column, size_t & row, const IDataType *& type) const
{
    if (kind == Kind::Encoded)
        return resolve().getStoredValue(column, row, type);
    if (kind != Kind::StoredDouble && kind != Kind::StoredString)
        return false;
    column = source.column;
    row = source.row;
    type = source.type;
    return true;
}

bool ColumnJSONParser::Element::writeStoredValueAsJSON(WriteBuffer & buf, const FormatSettings & settings) const
{
    if (kind != Kind::Encoded && kind != Kind::StoredDouble && kind != Kind::StoredString)
        return false;
    return parser->writeStoredValueAsJSON(*this, buf, settings);
}

void ColumnJSONParser::Element::insertIntoDynamic(ColumnDynamic & dest) const
{
    if (!parser)
    {
        dest.insertDefault();
        return;
    }
    parser->insertIntoDynamic(*this, dest);
}

size_t ColumnJSONParser::Array::size() const
{
    const auto & [column, type, row] = element.source;
    if (element.kind == Element::Kind::TupleArray)
        return assert_cast<const DataTypeTuple &>(*type).getElements().size();
    const auto & offsets = assert_cast<const ColumnArray &>(*column).getOffsets();
    return offsets[row] - offsets[static_cast<ssize_t>(row) - 1];
}

ColumnJSONParser::Element ColumnJSONParser::Array::operator[](size_t index) const
{
    const auto & [column, type, row] = element.source;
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

const ColumnJSONParser::Object::Range & ColumnJSONParser::Object::getRange() const
{
    if (has_range)
        return range;

    has_range = true;
    switch (element.kind)
    {
        case Element::Kind::TupleObject:
        {
            range.end = assert_cast<const DataTypeTuple &>(*element.source.type).getElements().size();
            break;
        }
        case Element::Kind::MapObject:
        {
            const auto & [column, type, row] = element.source;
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
            std::tie(range.shared_data_begin, range.shared_data_end) = view.getSharedDataRange(row);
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

ColumnJSONParser::Object::Iterator ColumnJSONParser::Object::begin() const
{
    const auto & object_range = getRange();
    Iterator it;
    it.object = element;
    it.position = object_range.begin;
    it.end_position = object_range.end;
    it.shared_data_position = object_range.shared_data_begin;
    it.shared_data_end = object_range.shared_data_end;
    it.skipToMember();
    return it;
}

ColumnJSONParser::Object::Iterator ColumnJSONParser::Object::end() const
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

bool ColumnJSONParser::Object::Iterator::isInSharedData() const
{
    const auto & view = *object.value.paths.view;
    if (position == end_position)
        return true;
    return shared_data_position != shared_data_end && view.getSharedDataPath(shared_data_position) < view.paths[position].path;
}

std::string_view ColumnJSONParser::Object::Iterator::getPath() const
{
    const auto & view = *object.value.paths.view;
    return isInSharedData() ? view.getSharedDataPath(shared_data_position) : view.paths[position].path;
}

std::string_view ColumnJSONParser::Object::Iterator::getPathComponent() const
{
    std::string_view rest = getPath().substr(object.value.paths.prefix_size);
    return rest.substr(0, rest.find('.'));
}

void ColumnJSONParser::Object::Iterator::skipToMember()
{
    if (object.kind != Element::Kind::Paths)
        return;

    const auto & [view, row, prefix_data, prefix_size] = object.value.paths;
    while (position != end_position || shared_data_position != shared_data_end)
    {
        bool in_shared_data = isInSharedData();
        if (!in_shared_data && !view->isPresent(view->paths[position], row))
        {
            ++position;
            continue;
        }

        std::string_view path = in_shared_data ? view->getSharedDataPath(shared_data_position) : view->paths[position].path;
        size_t dot = path.find('.', prefix_size);
        if (dot == std::string_view::npos)
            return;

        /// The paths under a key are its member only if the key has no value.
        if (!object.parser->hasValueAtPath(*view, row, path.substr(0, dot)))
            return;

        std::string_view sub_object_prefix = path.substr(0, dot + 1);
        while (position != end_position && view->paths[position].path.starts_with(sub_object_prefix))
            ++position;
        while (shared_data_position != shared_data_end && view->getSharedDataPath(shared_data_position).starts_with(sub_object_prefix))
            ++shared_data_position;
    }
}

std::string_view ColumnJSONParser::Object::Iterator::getKey() const
{
    switch (object.kind)
    {
        case Element::Kind::TupleObject:
            return assert_cast<const DataTypeTuple &>(*object.source.type).getElementNames()[position];
        case Element::Kind::MapObject:
        {
            const auto & [column, type, row] = object.source;
            const auto & keys = assert_cast<const ColumnMap &>(*column).getNestedData().getColumn(0);
            if (keys.getDataType() == TypeIndex::String || keys.getDataType() == TypeIndex::FixedString)
                return keys.getDataAt(position);
            return object.parser->writeText(keys, position, *assert_cast<const DataTypeMap &>(*type).getKeyType(), object.in_scratch);
        }
        default:
            return object.parser->getKey(getPathComponent());
    }
}

ColumnJSONParser::Element ColumnJSONParser::Object::Iterator::getValue() const
{
    auto * parser = object.parser;
    switch (object.kind)
    {
        case Element::Kind::TupleObject:
        {
            const auto & [column, type, row] = object.source;
            return parser->makeValue(
                assert_cast<const ColumnTuple &>(*column).getColumn(position),
                row,
                *assert_cast<const DataTypeTuple &>(*type).getElements()[position],
                object.in_scratch);
        }
        case Element::Kind::MapObject:
        {
            const auto & [column, type, row] = object.source;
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
            return parser->makeSharedDataValue(*view, shared_data_position);
        }
    }
}

ColumnJSONParser::Object::Iterator & ColumnJSONParser::Object::Iterator::operator++()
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
    skipToMember();
    return *this;
}

size_t ColumnJSONParser::Object::size() const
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

bool ColumnJSONParser::Object::find(std::string_view key, Element & result) const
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

bool ColumnJSONParser::Object::findCaseInsensitive(std::string_view key, Element & result) const
{
    if (element.kind != Element::Kind::Paths || element.parser->escape_dots_in_keys || !key.contains('.'))
        return findMemberCaseInsensitive(key, result);

    /// A dotted key is a path in a `ColumnObject`, as for `find`, and one key in a `Map` or a `Tuple`.
    return findPathCaseInsensitive(key, result);
}

bool ColumnJSONParser::Object::findPathCaseInsensitive(std::string_view key, Element & result) const
{
    const auto & [view_ptr, row, prefix_data, prefix_size] = element.value.paths;
    const auto & view = *view_ptr;
    auto * parser = element.parser;
    const auto & object_range = getRange();

    auto suffix = [&](std::string_view path) { return path.substr(prefix_size); };
    auto starts_with_components = [](std::string_view path, std::string_view prefix)
    {
        return path.size() > prefix.size() && path[prefix.size()] == '.' && equalsCaseInsensitive(path.substr(0, prefix.size()), prefix);
    };

    std::optional<size_t> typed_prefix;
    for (size_t i = object_range.begin; i != object_range.end; ++i)
    {
        const auto & path = view.paths[i];
        if (path.is_typed && starts_with_components(key, suffix(path.path)) && isJSONFunctionPathPrefixEnd(*path.type)
            && (!typed_prefix || path.path.size() < view.paths[*typed_prefix].path.size()))
            typed_prefix = i;
    }
    if (typed_prefix && view.isPresent(view.paths[*typed_prefix], row))
    {
        auto value = parser->makePathValue(view, *typed_prefix, row);
        auto rest = key.substr(suffix(view.paths[*typed_prefix].path).size() + 1);
        return value.isObject() && value.getObject().findCaseInsensitive(rest, result);
    }

    for (size_t i = object_range.begin; i != object_range.end; ++i)
    {
        if (equalsCaseInsensitive(suffix(view.paths[i].path), key) && view.isPresent(view.paths[i], row))
        {
            result = parser->makePathValue(view, i, row);
            return true;
        }
    }
    for (size_t i = object_range.shared_data_begin; i != object_range.shared_data_end; ++i)
    {
        if (equalsCaseInsensitive(suffix(view.getSharedDataPath(i)), key))
        {
            result = parser->makeSharedDataValue(view, i);
            return true;
        }
    }

    for (size_t i = object_range.begin; i != object_range.end; ++i)
    {
        auto path = view.paths[i].path;
        if (starts_with_components(suffix(path), key) && view.isPresent(view.paths[i], row))
        {
            result = parser->makePaths(view, row, path.substr(0, prefix_size + key.size() + 1));
            return true;
        }
    }
    for (size_t i = object_range.shared_data_begin; i != object_range.shared_data_end; ++i)
    {
        auto path = view.getSharedDataPath(i);
        if (starts_with_components(suffix(path), key))
        {
            result = parser->makePaths(view, row, path.substr(0, prefix_size + key.size() + 1));
            return true;
        }
    }

    return false;
}

bool ColumnJSONParser::Object::findMemberCaseInsensitive(std::string_view key, Element & result) const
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

ColumnJSONParser::KeyValuePair ColumnJSONParser::Object::operator[](size_t index) const
{
    auto it = begin();
    for (size_t i = 0; i != index; ++i)
        ++it;
    return *it;
}

}
