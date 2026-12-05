#include <Functions/LeastGreatestGeneric.h>

#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnObject.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/TypeTree.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/checkStackSize.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <string_view>

namespace DB
{

namespace ErrorCodes
{
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{

/// These scalar types use their fixed in-memory width for single-value binary serialization.
size_t fixedBinaryWidth(const IDataType & type)
{
    WhichDataType which(type);
    if (which.isNumber() || which.isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64() || which.isUUID() || which.isIPv4() || which.isIPv6()
        || which.isEnum() || which.isFixedString())
        return type.getSizeOfValueInMemory();
    return 0;
}

struct ElementCache
{
    DataTypePtr type;
    std::string_view tag; /// Points into the immutable shared column.
    size_t width = 0;
    /// Populated only after decoding and checking a complete, single-byte type tag.
    std::array<UInt8, 256> scalar_widths{};
};

/// Inspect nested runtime types without constructing numeric or string values.
/// Unsupported encodings continue through the general column-based validator.
bool checkSerializedValue(
    const IDataType & type, ReadBuffer & buf, const String & function_name, ElementCache & cache, const FormatSettings & format_settings)
{
    if (typeid_cast<const DataTypeDynamic *>(&type))
    {
        if (buf.available())
        {
            if (auto width = cache.scalar_widths[static_cast<UInt8>(*buf.position())])
            {
                buf.ignore(1 + width);
                return true;
            }
        }
        if (!cache.type || !std::string_view(buf.position(), buf.available()).starts_with(cache.tag))
        {
            const auto * start = buf.position();
            auto next_type = decodeDataType(buf, format_settings.binary.max_binary_type_complexity);
            checkLeastGreatestComparableType(*next_type, function_name);
            cache.tag = std::string_view(start, buf.position() - start);
            cache.width = fixedBinaryWidth(*next_type);
            if (cache.tag.size() == 1 && cache.width <= std::numeric_limits<UInt8>::max())
                cache.scalar_widths[static_cast<UInt8>(*start)] = static_cast<UInt8>(cache.width);
            cache.type = std::move(next_type);
        }
        else
        {
            buf.ignore(cache.tag.size());
        }

        if (cache.width)
        {
            buf.ignore(cache.width);
            return true;
        }
        const auto type_id = cache.type->getTypeId();
        if (type_id == TypeIndex::String)
        {
            UInt64 size = 0;
            readVarUInt(size, buf);
            if ((format_settings.binary.max_binary_string_size && size > format_settings.binary.max_binary_string_size)
                || size > buf.available())
                return false;
            buf.ignore(size);
            return true;
        }
        if (type_id == TypeIndex::Nothing)
            return true;
        auto value_type = cache.type;
        checkStackSize();
        return checkSerializedValue(*value_type, buf, function_name, cache, format_settings);
    }

    if (const auto * array = typeid_cast<const DataTypeArray *>(&type))
    {
        checkStackSize();
        size_t size = 0;
        readVarUInt(size, buf);
        if ((format_settings.binary.max_binary_array_size && size > format_settings.binary.max_binary_array_size) || size > buf.available())
            return false;
        const auto & nested = *array->getNestedType();
        size_t prefix = 0;
        /// Map entries are tuples. With a fixed-width key the value tag follows the key bytes.
        if (const auto * pair = typeid_cast<const DataTypeTuple *>(&nested);
            pair && pair->getElements().size() == 2 && isDynamic(pair->getElements()[1]))
            prefix = fixedBinaryWidth(*pair->getElements()[0]);
        if (isDynamic(nested) || prefix)
        {
            auto * pos = buf.position();
            const auto * end = pos + buf.available();
            /// Avoid a dependent width lookup per element when all tags are identical.
            if (size && buf.available() > prefix)
            {
                const auto tag = static_cast<UInt8>(pos[prefix]);
                const auto width = cache.scalar_widths[tag];
                const size_t stride = prefix + 1 + width;
                if (width && size <= buf.available() / stride)
                {
                    size_t i = 0;
                    while (i < size && static_cast<UInt8>(pos[i * stride + prefix]) == tag)
                        ++i;
                    pos += i * stride;
                    size -= i;
                }
            }
            while (size && static_cast<size_t>(end - pos) > prefix)
            {
                const auto width = cache.scalar_widths[static_cast<UInt8>(pos[prefix])];
                if (!width || static_cast<size_t>(end - pos) - prefix <= width)
                    break;
                pos += prefix + 1 + width;
                --size;
            }
            buf.position() = pos;
        }
        for (size_t i = 0; i < size; ++i)
            if (!checkSerializedValue(nested, buf, function_name, cache, format_settings))
                return false;
        return true;
    }

    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(&type))
    {
        checkStackSize();
        for (const auto & nested : tuple->getElements())
            if (!checkSerializedValue(*nested, buf, function_name, cache, format_settings))
                return false;
        return true;
    }

    /// `SerializationMap` uses the single-value encoding of its nested `Array(Tuple(key, value))`.
    if (const auto * map = typeid_cast<const DataTypeMap *>(&type))
        return checkSerializedValue(*map->getNestedType(), buf, function_name, cache, format_settings);

    if (const size_t width = fixedBinaryWidth(type))
    {
        buf.ignore(width);
        return true;
    }

    if (type.getTypeId() == TypeIndex::String)
    {
        UInt64 size = 0;
        readVarUInt(size, buf);
        if ((format_settings.binary.max_binary_string_size && size > format_settings.binary.max_binary_string_size)
            || size > buf.available())
            return false;
        buf.ignore(size);
        return true;
    }

    return type.getTypeId() == TypeIndex::Nothing;
}

void checkSharedValues(const ColumnString & values, const String & function_name)
{
    constexpr size_t max_batch_size = 256;
    DataTypePtr batch_type;
    DataTypePtr cached_type;
    MutableColumnPtr batch;
    StringWithMemoryTracking encoded_type;
    ElementCache cache;
    const FormatSettings format_settings;

    auto check_batch = [&]
    {
        if (batch)
        {
            checkLeastGreatestDynamicColumn(*batch, function_name);
            batch.reset();
        }
        batch_type.reset();
    };

    for (size_t i = 0; i < values.size(); ++i)
    {
        const auto value = values.getDataAt(i);
        ReadBufferFromMemory buf(value);
        DataTypePtr type;
        /// Encoded types are self-delimiting, so an identical prefix has the same type.
        if (cached_type && value.size() >= encoded_type.size() && std::memcmp(value.data(), encoded_type.data(), encoded_type.size()) == 0)
        {
            type = cached_type;
            buf.ignore(encoded_type.size());
        }
        else
        {
            type = decodeDataType(buf);
            checkLeastGreatestComparableType(*type, function_name);
            encoded_type.assign(value.substr(0, buf.count()));
            cached_type = type;
        }

        /// A serialized value may itself contain `Dynamic` or `JSON` columns.
        if (type->hasDynamicStructure())
        {
            if (isArray(type) || isTuple(type) || isMap(type))
            {
                auto * const value_start = buf.position();
                if (checkSerializedValue(*type, buf, function_name, cache, format_settings))
                    continue;
                buf.position() = value_start;
            }

            if (!batch_type || !batch_type->equals(*type) || batch->size() == max_batch_size)
            {
                check_batch();
                batch_type = type;
                batch = type->createColumn();
            }

            type->getDefaultSerialization()->deserializeBinary(*batch, buf, format_settings);
            /// A single array or tuple may be large. Release it before scanning the next row.
            if (isArray(type) || isTuple(type))
                check_batch();
        }
        else
        {
            check_batch();
        }
    }

    check_batch();
}

}

void checkLeastGreatestComparableType(const IDataType & type, const String & function_name)
{
    /// `Variant` and `JSON` report comparability independently of their nested types.
    if (anyInTypeTree(type, [](const IDataType & nested) { return !nested.isComparable(); }))
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Illegal type {} of argument of function {}, because it is not comparable",
            type.getName(),
            function_name);
}

DataTypePtr getLeastGreatestComparableSupertype(const DataTypes & types, const String & function_name)
{
    for (const auto & type : types)
        checkLeastGreatestComparableType(*type, function_name);

    auto result_type = getLeastSupertype(types);
    checkLeastGreatestComparableType(*result_type, function_name);
    return result_type;
}

void checkLeastGreatestDynamicColumn(const IColumn & column, const String & function_name)
{
    checkStackSize();

    if (const auto * nullable = checkAndGetColumn<ColumnNullable>(&column))
    {
        const auto & null_map = nullable->getNullMapData();
        if (!std::any_of(null_map.begin(), null_map.end(), [](UInt8 is_null) { return is_null != 0; }))
        {
            checkLeastGreatestDynamicColumn(nullable->getNestedColumn(), function_name);
        }
        else
        {
            IColumn::Filter non_null(null_map.size());
            for (size_t i = 0; i < null_map.size(); ++i)
                non_null[i] = !null_map[i];
            auto visible = nullable->getNestedColumn().filter(non_null, -1);
            checkLeastGreatestDynamicColumn(*visible, function_name);
        }
        return;
    }

    if (const auto * dynamic = checkAndGetColumn<ColumnDynamic>(&column))
    {
        const auto & variants = assert_cast<const DataTypeVariant &>(*dynamic->getVariantInfo().variant_type).getVariants();
        const auto & variant_column = dynamic->getVariantColumn();
        /// Filtering a `Dynamic` column preserves types whose values have all been removed.
        for (size_t i = 0; i < variants.size(); ++i)
            if (!variant_column.getVariantByGlobalDiscriminator(i).empty())
                checkLeastGreatestComparableType(*variants[i], function_name);

        checkSharedValues(dynamic->getSharedVariant(), function_name);
    }
    else if (const auto * object = checkAndGetColumn<ColumnObject>(&column))
    {
        checkSharedValues(*object->getSharedDataPathsAndValues().second, function_name);
    }

    column.forEachSubcolumn(
        [&](const IColumn::WrappedPtr & nested)
        {
            if (nested->hasDynamicStructure())
                checkLeastGreatestDynamicColumn(*nested, function_name);
        });
}

}
