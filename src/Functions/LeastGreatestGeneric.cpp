#include <Functions/LeastGreatestGeneric.h>

#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnObject.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/TypeTree.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromMemory.h>
#include <Common/checkStackSize.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{

void checkComparableType(const IDataType & type, const String & function_name)
{
    /// `Variant` and `JSON` report comparability independently of their nested types.
    if (anyInTypeTree(type, [](const IDataType & nested) { return !nested.isComparable(); }))
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Illegal type {} of argument of function {}, because it is not comparable",
            type.getName(),
            function_name);
}

void checkSharedValues(const ColumnString & values, const String & function_name)
{
    for (size_t i = 0; i < values.size(); ++i)
    {
        ReadBufferFromMemory buf(values.getDataAt(i));
        auto type = decodeDataType(buf);
        checkComparableType(*type, function_name);

        /// A serialized value may itself contain `Dynamic` or `JSON` columns.
        if (type->hasDynamicStructure())
        {
            auto column = type->createColumn();
            type->getDefaultSerialization()->deserializeBinary(*column, buf, FormatSettings{});
            checkLeastGreatestDynamicColumn(*column, function_name);
        }
    }
}

}

DataTypePtr getLeastGreatestComparableSupertype(const DataTypes & types, const String & function_name)
{
    for (const auto & type : types)
        checkComparableType(*type, function_name);

    auto result_type = getLeastSupertype(types);
    checkComparableType(*result_type, function_name);
    return result_type;
}

void checkLeastGreatestDynamicColumn(const IColumn & column, const String & function_name)
{
    checkStackSize();

    if (const auto * dynamic = checkAndGetColumn<ColumnDynamic>(&column))
    {
        const auto & variants = assert_cast<const DataTypeVariant &>(*dynamic->getVariantInfo().variant_type).getVariants();
        const auto & variant_column = dynamic->getVariantColumn();
        /// Filtering a `Dynamic` column preserves types whose values have all been removed.
        for (size_t i = 0; i < variants.size(); ++i)
            if (!variant_column.getVariantByGlobalDiscriminator(i).empty())
                checkComparableType(*variants[i], function_name);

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
