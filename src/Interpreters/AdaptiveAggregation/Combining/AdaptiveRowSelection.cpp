#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowSelection.h>

#include <algorithm>
#include <type_traits>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnIndex.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnsNumber.h>
#include <Common/PODArray.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <Core/callOnTypeIndex.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypeInterval.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTime.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowArguments.h>

namespace DB
{

namespace
{

/// The value types by which a row selection orders the rows (see `orderedImage`): the integers and the
/// decimals of up to 64 bits, and `IPv4`. The types stored as one of them compare as it within a column:
/// `Bool`, `Enum8`, `Enum16`, the dates, `Time` and the intervals are integers, and `DateTime64` and `Time64`
/// decimals, whose scale is the same for a column.
template <typename T>
concept RowSelectionOrderingValue
    = ((is_integer<T> || is_decimal<T>) && sizeof(T) <= sizeof(Int64)) || std::is_same_v<T, IPv4>;

/// Calls `f` with `std::type_identity` of the value type of `type` when that type orders a row selection, and
/// returns whether it does.
template <typename F>
bool withOrderingValueType(TypeIndex type, F && f)
{
    return callOnIndexAndDataType<void>(type, [&](const auto & types)
    {
        using DataType = typename std::decay_t<decltype(types)>::LeftType;
        if constexpr (requires { typename DataType::FieldType; })
        {
            using T = typename DataType::FieldType;
            if constexpr (RowSelectionOrderingValue<T>)
            {
                f(std::type_identity<T>{});
                return true;
            }
            else
                return false;
        }
        else
            return false;
    });
}

/// Whether `type` orders a row selection: whether its values have an integer rank (see `orderedImage`).
bool isOrderingValueType(TypeIndex type)
{
    return withOrderingValueType(type, [](auto) {});
}

/// An ordering value as an `Int64` in the same order: an unsigned 64-bit value with its top bit flipped, a
/// decimal by its raw value, an `IPv4` by its `UInt32`, and the other types as they are.
template <RowSelectionOrderingValue T>
Int64 ALWAYS_INLINE orderedImage(T value)
{
    if constexpr (std::is_same_v<T, UInt64>)
        return static_cast<Int64>(value ^ (1ULL << 63));
    else if constexpr (is_decimal<T>)
        return static_cast<Int64>(value.value);
    else if constexpr (std::is_same_v<T, IPv4>)
        return static_cast<Int64>(value.toUnderType());
    else
        return static_cast<Int64>(value);
}

}

std::unique_ptr<const AdaptiveRowSelection> adaptiveRowSelectionOf(const AggregateDescriptions & aggregates)
{
    AdaptiveRowSelection selection;
    selection.aggregate_slots.resize(aggregates.size());
    /// The name of an argument of an aggregate, by which the aggregates that read one column find each other.
    const auto name_of = [&](size_t aggregate, size_t argument) -> const String &
    {
        return aggregates[aggregate].argument_names[argument];
    };
    for (size_t i = 0; i < aggregates.size(); ++i)
    {
        const IAggregateFunction & function = *aggregates[i].function;
        const AggregateFunctionRowSelection function_selection = function.getRowSelection();
        switch (function_selection.kind)
        {
            case AggregateFunctionRowSelection::Kind::AllRows:
                return {};
            case AggregateFunctionRowSelection::Kind::RowCount:
                selection.count_aggregates.push_back(i);
                continue;
            case AggregateFunctionRowSelection::Kind::AnyRow:
                /// Any row of the group serves, the record's too.
                continue;
            case AggregateFunctionRowSelection::Kind::BestRow:
            {
                const size_t argument = function_selection.ordering_argument;
                const TypeIndex type = function.getArgumentTypes()[argument]->getTypeId();
                if (!isOrderingValueType(type))
                    break;
                const String & name = name_of(i, argument);
                const auto group = std::ranges::find_if(
                    selection.ordering_groups,
                    [&](const AdaptiveRowSelection::OrderingGroup & ordering)
                    { return ordering.largest == function_selection.largest && name_of(ordering.aggregate, ordering.argument) == name; });
                if (group != selection.ordering_groups.end())
                {
                    selection.aggregate_slots[i] = group - selection.ordering_groups.begin();
                    continue;
                }
                if (selection.ordering_groups.size() == adaptive_max_ordering_groups)
                    break;
                /// A group of the other direction of a column shares the column's ranks.
                AdaptiveRowSelection::OrderingGroup ordering{.aggregate = i, .argument = argument, .largest = function_selection.largest};
                const auto column = std::ranges::find_if(
                    selection.ordering_columns,
                    [&](const AdaptiveRowSelection::OrderingColumn & ordering_column)
                    { return name_of(ordering_column.aggregate, ordering_column.argument) == name; });
                if (column != selection.ordering_columns.end())
                {
                    ordering.column = column - selection.ordering_columns.begin();
                    ordering.complemented = column->largest != ordering.largest;
                }
                else
                {
                    ordering.column = selection.ordering_columns.size();
                    selection.ordering_columns.push_back(
                        {.aggregate = i, .argument = argument, .type = type, .largest = function_selection.largest});
                }
                selection.aggregate_slots[i] = selection.ordering_groups.size();
                selection.ordering_groups.push_back(ordering);
                continue;
            }
            case AggregateFunctionRowSelection::Kind::DistinctRows:
                break;
        }
        /// The aggregates that reach this point are compared: a function of distinct rows, such as `uniq`,
        /// and a function that selects the best row by a column without an integer rank, or by another
        /// column or direction once the ordering groups are full.
        if (!std::ranges::all_of(
                function.getArgumentTypes(), [](const DataTypePtr & type) { return AdaptiveRowArguments::comparesType(*type); }))
            return {};
        selection.compared_aggregates.push_back(i);
    }
    return std::make_unique<const AdaptiveRowSelection>(std::move(selection));
}

bool isRowSelectionOrderingType(TypeIndex type)
{
    return isOrderingValueType(type);
}

namespace
{

template <typename F>
void withOrderingValues(TypeIndex type, const IColumn & column, F && f)
{
    const bool ordered = withOrderingValueType(type, [&]<typename T>(std::type_identity<T>)
    {
        using OrderingColumn = ColumnVectorOrDecimal<T>;
        if (const auto * vector = typeid_cast<const OrderingColumn *>(&column))
        {
            f(vector->getData());
            return;
        }
        const ColumnPtr full = column.convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
        f(assert_cast<const OrderingColumn &>(*full).getData());
    });
    chassert(ordered);
}

/// Writes one rank per logical row in `[begin, end)` to a separate buffer. Passing the bounds and
/// complement by value lets the compiler vectorize the plain loop even when it does not inline the
/// type dispatch lambda.
template <RowSelectionOrderingValue T>
void fillRanks(
    const IColumn & column,
    const ColumnIndex * value_indexes,
    size_t begin,
    size_t end,
    Int64 complement,
    Int64 * __restrict ranks)
{
    using OrderingColumn = ColumnVectorOrDecimal<T>;
    if (const auto * sparse = typeid_cast<const ColumnSparse *>(&column))
    {
        chassert(!value_indexes);

        /// For a row without a stored value, `getValueIndex` returns zero, the position of the default.
        const auto & values = assert_cast<const OrderingColumn &>(sparse->getValuesColumn()).getData();
        auto iterator = sparse->getIterator(begin);
        for (size_t i = begin; i < end; ++i, ++iterator)
            ranks[i] = orderedImage(values[iterator.getValueIndex()]) ^ complement;
        return;
    }

    const auto & data = assert_cast<const OrderingColumn &>(column).getData();
    if (value_indexes)
    {
        value_indexes->visitIndexes([&](const auto & indexes)
        {
            for (size_t i = begin; i < end; ++i)
                ranks[i] = orderedImage(data[indexes[i]]) ^ complement;
        });
        return;
    }

    for (size_t i = begin; i < end; ++i)
        ranks[i] = orderedImage(data[i]) ^ complement;
}

}

void fillOrderedImages(TypeIndex type, const IColumn & column, const UInt32 * rows, size_t size, Int64 * images)
{
    withOrderingValues(type, column, [&](const auto & data)
    {
        if (rows)
            for (size_t i = 0; i < size; ++i)
                images[i] = orderedImage(data[rows[i]]);
        else
            for (size_t i = 0; i < size; ++i)
                images[i] = orderedImage(data[i]);
    });
}

Int64 orderedImageAt(TypeIndex type, const IColumn & column, size_t row)
{
    Int64 image = 0;
    withOrderingValues(type, column, [&](const auto & data) { image = orderedImage(data[row]); });
    return image;
}

void AdaptiveRowSelectionRanks::rankChunk(size_t chunk)
{
    if (ranked_chunks.empty())
        ranked_chunks.resize_fill((row_end + chunk_rows - 1) / chunk_rows, 0);
    /// The rows before `ranked_end` are ranked, so the chunk's rank starts past them.
    fill(std::max(chunk * chunk_rows, ranked_end), std::min((chunk + 1) * chunk_rows, row_end));
    ranked_chunks[chunk] = 1;
}

void AdaptiveRowSelectionRanks::fill(size_t begin, size_t end)
{
    /// The ranks take their place at the block's first ranked row, and the later rows of the block find them
    /// large enough, so the pointer to them stays valid through the block.
    if (ranks.size() < row_end)
        ranks.resize(row_end);
    /// The complement, `x ^ -1`, reverses the order of the images exactly, so the row that the column's ranks
    /// prefer has the largest rank.
    const Int64 complement = ordering->largest ? 0 : -1;
    const bool ordered = withOrderingValueType(ordering->type, [&]<typename T>(std::type_identity<T>)
    {
        fillRanks<T>(*column, value_indexes, begin, end, complement, ranks.data());
    });
    chassert(ordered);
}

}
