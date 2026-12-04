#include <Functions/LeastGreatestGeneric.h>

#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnObject.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDynamic.h>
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
#include <cstring>
#include <string_view>

namespace DB
{

namespace ErrorCodes
{
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{

bool isFixedSizeNumericType(TypeIndex type)
{
    switch (type)
    {
        case TypeIndex::UInt8:
        case TypeIndex::UInt16:
        case TypeIndex::UInt32:
        case TypeIndex::UInt64:
        case TypeIndex::UInt128:
        case TypeIndex::UInt256:
        case TypeIndex::Int8:
        case TypeIndex::Int16:
        case TypeIndex::Int32:
        case TypeIndex::Int64:
        case TypeIndex::Int128:
        case TypeIndex::Int256:
        case TypeIndex::BFloat16:
        case TypeIndex::Float32:
        case TypeIndex::Float64: return true;
        default: return false;
    }
}

/// Inspect nested runtime types without constructing numeric or string values.
/// Unsupported encodings continue through the general column-based validator.
bool checkSerializedValue(
    const IDataType & type,
    ReadBuffer & buf,
    const String & function_name,
    DataTypePtr & element_type,
    StringWithMemoryTracking & encoded_element_type,
    const FormatSettings & format_settings)
{
    if (typeid_cast<const DataTypeDynamic *>(&type))
    {
        if (!element_type || buf.available() < encoded_element_type.size()
            || std::memcmp(buf.position(), encoded_element_type.data(), encoded_element_type.size()) != 0)
        {
            const auto * start = buf.position();
            auto next_type = decodeDataType(buf, format_settings.binary.max_binary_type_complexity);
            checkLeastGreatestComparableType(*next_type, function_name);
            encoded_element_type.assign(std::string_view(start, buf.position() - start));
            element_type = std::move(next_type);
        }
        else
        {
            buf.ignore(encoded_element_type.size());
        }

        const auto type_id = element_type->getTypeId();
        if (isFixedSizeNumericType(type_id))
        {
            buf.ignore(element_type->getSizeOfValueInMemory());
            return true;
        }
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
        auto value_type = element_type;
        checkStackSize();
        return checkSerializedValue(*value_type, buf, function_name, element_type, encoded_element_type, format_settings);
    }

    if (const auto * array = typeid_cast<const DataTypeArray *>(&type))
    {
        checkStackSize();
        size_t size = 0;
        readVarUInt(size, buf);
        if ((format_settings.binary.max_binary_array_size && size > format_settings.binary.max_binary_array_size) || size > buf.available())
            return false;
        for (size_t i = 0; i < size; ++i)
            if (!checkSerializedValue(*array->getNestedType(), buf, function_name, element_type, encoded_element_type, format_settings))
                return false;
        return true;
    }

    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(&type))
    {
        checkStackSize();
        for (const auto & nested : tuple->getElements())
            if (!checkSerializedValue(*nested, buf, function_name, element_type, encoded_element_type, format_settings))
                return false;
        return true;
    }

    if (isFixedSizeNumericType(type.getTypeId()))
    {
        buf.ignore(type.getSizeOfValueInMemory());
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
    DataTypePtr element_type;
    StringWithMemoryTracking encoded_element_type;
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
            if (typeid_cast<const DataTypeArray *>(type.get()) || typeid_cast<const DataTypeTuple *>(type.get()))
            {
                check_batch();
                auto * const value_start = buf.position();
                if (checkSerializedValue(*type, buf, function_name, element_type, encoded_element_type, format_settings))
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
