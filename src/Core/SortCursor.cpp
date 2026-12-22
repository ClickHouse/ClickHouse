#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnReplicated.h>
#include <Core/Block.h>
#include <Core/SortCursor.h>
#include <Core/callOnTypeIndex.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace
{

/// The type of the column whose specialized cursors `SortQueueVariants` uses for a key column of type `ColumnType`, `void`
/// if there are none (see the comment at `SortQueueVariants::QueueVariants`). The cursors of a `ColumnVector` of integers
/// compare the values that `makeSortValueColumn` exposes, which are those of the same width for the columns below.
template <typename ColumnType>
struct SortQueueColumn
{
    using Type = ColumnType;
};

template <> struct SortQueueColumn<ColumnDecimal<Decimal32>> { using Type = ColumnVector<Int32>; };
template <> struct SortQueueColumn<ColumnDecimal<Decimal64>> { using Type = ColumnVector<Int64>; };
template <> struct SortQueueColumn<ColumnDecimal<DateTime64>> { using Type = ColumnVector<Int64>; };
template <> struct SortQueueColumn<ColumnDecimal<Time64>> { using Type = ColumnVector<Int64>; };
template <> struct SortQueueColumn<ColumnVector<IPv4>> { using Type = ColumnVector<UInt32>; };

template <> struct SortQueueColumn<ColumnVector<UInt512>> { using Type = void; };
template <> struct SortQueueColumn<ColumnVector<Int512>> { using Type = void; };
template <> struct SortQueueColumn<ColumnDecimal<Decimal512>> { using Type = void; };

SortCursorImpl::SortValueColumn makeSortValueColumn(const IColumn * column, const UInt8 * null_map)
{
    SortCursorImpl::SortValueColumn result{.column = column, .null_map = null_map};
    if (const auto * low_cardinality_column = typeid_cast<const ColumnLowCardinality *>(column))
    {
        const auto & dictionary = low_cardinality_column->getDictionary();
        result.values = low_cardinality_column->getIndexes().getRawData().data();
        result.values_type = TypeIndex::LowCardinality;
        result.index_size = static_cast<UInt8>(low_cardinality_column->getSizeOfIndexType());
        result.dictionary_has_null = dictionary.nestedColumnIsNullable();
        result.dictionary_values = dictionary.getNestedNotNullableColumn().get();
        return result;
    }

    if (const auto * replicated = typeid_cast<const ColumnReplicated *>(column))
    {
        result.values = replicated->getIndexesColumn()->getRawData().data();
        result.index_size = static_cast<UInt8>(replicated->getIndexes().getSizeOfIndexType());
        if (!null_map)
            result.replicated_strings = typeid_cast<const ColumnString *>(replicated->getNestedColumn().get());
        return result;
    }

    if (const auto * string_column = typeid_cast<const ColumnString *>(column))
    {
        result.values = string_column->getChars().data();
        result.values_type = TypeIndex::String;
        result.string_offsets = string_column->getOffsets().data();
        return result;
    }

    auto set_values = [&]<typename T>()
    {
        if (const auto * vector_column = typeid_cast<const ColumnVector<T> *>(column))
        {
            result.values = vector_column->getData().data();
            result.values_type = TypeToTypeIndex<T>;
            return true;
        }
        return false;
    };
    auto set_decimal_values = [&]<typename T>()
    {
        if (const auto * decimal_column = typeid_cast<const ColumnDecimal<T> *>(column))
        {
            result.values = decimal_column->getData().data();
            result.values_type = TypeToTypeIndex<typename T::NativeType>;
            return true;
        }
        return false;
    };
    auto set_ipv4_values = [&]()
    {
        if (const auto * ipv4_column = typeid_cast<const ColumnVector<IPv4> *>(column))
        {
            result.values = ipv4_column->getData().data();
            result.values_type = TypeIndex::UInt32;
            return true;
        }
        return false;
    };
    set_values.template operator()<UInt8>() || set_values.template operator()<UInt16>() || set_values.template operator()<UInt32>()
        || set_values.template operator()<UInt64>() || set_values.template operator()<Int8>() || set_values.template operator()<Int16>()
        || set_values.template operator()<Int32>() || set_values.template operator()<Int64>()
        || set_values.template operator()<Float32>() || set_values.template operator()<Float64>()
        || set_decimal_values.template operator()<Decimal32>() || set_decimal_values.template operator()<Decimal64>()
        || set_decimal_values.template operator()<DateTime64>() || set_decimal_values.template operator()<Time64>() || set_ipv4_values();
    return result;
}

}

void SortCursorImpl::reset(const Block & block, IColumnPermutation * perm)
{
    if (block.getColumns().empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Empty column list in block");
    reset(block.getColumns(), block, block.getColumns()[0]->size(), perm);
}

void SortCursorImpl::reset(const Columns & columns, const Block & block, UInt64 num_rows, IColumnPermutation * perm)
{
    all_columns.clear();
    sort_columns.clear();
    sort_value_columns.clear();
#if USE_EMBEDDED_COMPILER
    raw_sort_columns_data.clear();
#endif

    size_t num_columns = columns.size();

    for (size_t j = 0; j < num_columns; ++j)
        all_columns.push_back(columns[j].get());

    for (size_t j = 0, size = desc.size(); j < size; ++j)
    {
        auto & column_desc = desc[j];
        size_t column_number = block.getPositionByName(column_desc.column_name);
        sort_columns.push_back(columns[column_number].get());

        if (const auto * nullable_column = checkAndGetColumn<ColumnNullable>(sort_columns.back()))
            sort_value_columns.push_back(makeSortValueColumn(&nullable_column->getNestedColumn(), nullable_column->getNullMapRawDataOrZeros()));
        else
            sort_value_columns.push_back(makeSortValueColumn(sort_columns.back(), nullptr));

#if USE_EMBEDDED_COMPILER
        if (desc.compiled_sort_description)
            raw_sort_columns_data.emplace_back(getColumnData(sort_columns.back()));
#endif
        need_collation[j] = desc[j].collator != nullptr && sort_columns.back()->isCollationSupported();
        has_collation |= need_collation[j];
    }

    pos = 0;
    rows = num_rows;
    permutation = perm;
}

SortQueueVariants::SortQueueVariants(const DataTypes & sort_description_types, const SortDescription & sort_description, bool has_replicated_keys)
{
    chassert(!has_replicated_keys || !sort_description.compiled_sort_description);
    bool has_collation = false;
    for (const auto & column_description : sort_description)
    {
        if (column_description.collator)
        {
            has_collation = true;
            break;
        }
    }

    if (has_collation)
    {
        initializeQueues<SortCursorWithCollation>();
        return;
    }
    if (sort_description.size() == 1)
    {
        if (has_replicated_keys)
        {
            initializeQueues<SimpleSortCursor>();
            return;
        }

        bool result = false;
        if (!sort_description_types[0]->isNullable())
        {
            TypeIndex column_type_index = sort_description_types[0]->getTypeId();
            result = callOnIndexAndDataType<void>(
                column_type_index,
                [&](const auto & types)
                {
                    using Types = std::decay_t<decltype(types)>;
                    using ColumnDataType = typename Types::LeftType;
                    using QueueColumnType = typename SortQueueColumn<typename ColumnDataType::ColumnType>::Type;

                    if constexpr (std::is_void_v<QueueColumnType>)
                        return false;
                    else
                    {
                        initializeQueues<SpecializedSingleColumnSortCursor<QueueColumnType>>();
                        return true;
                    }
                });
        }
        else
        {
            DataTypePtr denull_type = removeNullable(sort_description_types[0]);
            TypeIndex column_type_index = denull_type->getTypeId();
            result = callOnIndexAndDataType<void>(
                column_type_index,
                [&](const auto & types)
                {
                    using Types = std::decay_t<decltype(types)>;
                    using ColumnDataType = typename Types::LeftType;
                    using QueueColumnType = typename SortQueueColumn<typename ColumnDataType::ColumnType>::Type;

                    if constexpr (std::is_void_v<QueueColumnType>)
                        return false;
                    else
                    {
                        initializeQueues<SpecializedSingleNullableColumnSortCursor<QueueColumnType>>();
                        return true;
                    }
                });
        }

        if (!result)
            initializeQueues<SimpleSortCursor>();
    }
    else
    {
        initializeQueues<SortCursor>();
    }
}

DataTypes SortQueueVariants::extractSortDescriptionTypesFromHeader(const Block & header, const SortDescription & sort_description)
{
    size_t sort_description_size = sort_description.size();
    DataTypes data_types(sort_description_size);

    for (size_t i = 0; i < sort_description_size; ++i)
    {
        const auto & column_sort_description = sort_description[i];
        data_types[i] = header.getByName(column_sort_description.column_name).type;
    }

    return data_types;
}

}
