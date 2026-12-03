#include <Functions/LeastGreatestGeneric.h>

#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnObject.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/TypeTree.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromMemory.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/checkStackSize.h>

#include <algorithm>
#include <cstring>

namespace DB
{

namespace ErrorCodes
{
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{

void checkSharedValues(const ColumnString & values, const String & function_name)
{
    constexpr size_t max_batch_size = 256;
    DataTypePtr batch_type;
    MutableColumnPtr batch;
    StringWithMemoryTracking encoded_type;

    auto check_batch = [&]
    {
        if (batch)
        {
            checkLeastGreatestDynamicColumn(*batch, function_name);
            batch.reset();
        }
    };

    for (size_t i = 0; i < values.size(); ++i)
    {
        const auto value = values.getDataAt(i);
        ReadBufferFromMemory buf(value);
        DataTypePtr type;
        /// Encoded types are self-delimiting, so an identical prefix has the same type.
        if (batch_type && value.size() >= encoded_type.size() && std::memcmp(value.data(), encoded_type.data(), encoded_type.size()) == 0)
        {
            type = batch_type;
            buf.ignore(encoded_type.size());
        }
        else
        {
            type = decodeDataType(buf);
            checkLeastGreatestComparableType(*type, function_name);
            encoded_type.assign(value.data(), buf.count());
        }

        /// A serialized value may itself contain `Dynamic` or `JSON` columns.
        if (type->hasDynamicStructure())
        {
            if (!batch_type || !batch_type->equals(*type) || batch->size() == max_batch_size)
            {
                check_batch();
                batch_type = type;
                batch = type->createColumn();
            }

            type->getDefaultSerialization()->deserializeBinary(*batch, buf, FormatSettings{});
        }
        else
        {
            check_batch();
            batch_type.reset();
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
