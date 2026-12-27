#include <Interpreters/PreparedAggregateInputs.h>

#include <AggregateFunctions/Combinators/AggregateFunctionArray.h>
#include <AggregateFunctions/Combinators/AggregateFunctionState.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnStringView.h>
#include <Columns/replaceNegativeZeros.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Functions/FunctionHelpers.h>
#include <base/unit.h>

#include <algorithm>
#include <limits>


namespace DB
{

namespace
{

const IAggregateFunction * unwrapState(const IAggregateFunction * function)
{
    while (const auto * state = typeid_cast<const AggregateFunctionState *>(function))
        function = state->getNestedFunction().get();
    return function;
}

bool canUseDictionary(const IColumn & column)
{
    const auto * lc = typeid_cast<const ColumnLowCardinality *>(&column);
    if (!lc || lc->getDictionary().size() * 2 > lc->size())
        return false;

    const auto & values = lc->getDictionary().getNestedNotNullableColumn();
    return typeid_cast<const ColumnString *>(values.get()) || typeid_cast<const ColumnFixedString *>(values.get());
}

}

void PreparedAggregateArgument::consider(const IColumn * candidate, const ColumnIndex * candidate_indexes)
{
    /// Two functions can read the same column differently. Prefer a direct read,
    /// then a lookup through an index, then a search in sparse offsets.
    const auto cost = [](const IColumn * values, const ColumnIndex * mapping)
    {
        return mapping ? 1 : (values->isSparse() ? 2 : 0);
    };
    if (!column || cost(candidate, candidate_indexes) < cost(column, indexes))
    {
        column = candidate;
        indexes = candidate_indexes;
    }
}

void Aggregator::PreparedAggregateInputs::prepareKeys(const AggregatedDataVariants & result, bool non_empty)
{
    const auto & positions = aggregator.keys_positions;
    /// Using row zero for an empty range would create a group out of nothing.
    constant_keys = aggregator.params.optimize_group_by_constant_keys && non_empty
        && std::ranges::all_of(positions, [&](size_t pos) { return isColumnConst(*columns().at(pos)); });

    /// The heap ranks individual rows until it freezes. Its shared boundary can
    /// keep it active even when it looked ready to freeze at the end of the last block.
    const bool top_k_active = aggregator.params.top_k && !result.topKHeapInactive();
    if (!constant_keys && !top_k_active && result.takesIndexedKeys())
        indexed_keys = view.findValues(positions);

    /// Packed-string methods read nullable dictionaries directly. Serialized methods
    /// need the materialized null map, and an active top-K heap needs full keys.
    const bool keys_and_packed_string = AggregatedDataVariants::isKeysAndPackedString(result.type);
    const bool accepts_dictionary = result.isSerialized() || keys_and_packed_string;
    const bool packed_string = result.type == AggregatedDataVariants::Type::key_packed_string
        || result.type == AggregatedDataVariants::Type::key_packed_string_two_level;
    const bool read_replicated_strings = !indexed_keys && !top_k_active && (accepts_dictionary || packed_string);
    const bool low_cardinality_method = result.isLowCardinality();
    for (size_t i = 0; i < positions.size(); ++i)
    {
        const size_t pos = positions[i];
        const auto & column = columns().at(pos);

        /// In `GROUP BY user_id, phrase` the keys can have independent indexes. The hash
        /// method can still read each phrase in place and compare its bytes across dictionaries.
        if (read_replicated_strings && column->isReplicated() && ColumnStringView::canRead(*column))
        {
            keys[i] = column.get();
            continue;
        }

        if (constant_keys)
            keys[i] = assert_cast<const ColumnConst &>(*column).getDataColumnPtr().get();
        else
        {
            /// For `GROUP BY city` with stored keys `[Paris, Rome]` and indexes
            /// `[1, 0, 1]`, rows 0 and 2 can share one lookup for Rome. Both rows
            /// still contribute to the group, even if they have different prices.
            const auto & key = indexed_keys ? indexed_keys->values[i] : view.full(pos);
            auto full = removeSpecialRepresentations(key)->convertToFullColumnIfConst();
            keys[i] = full.get();
            if (full.get() != key.get())
                materialized_columns.push_back(std::move(full));
        }

        if (low_cardinality_method)
            continue;
        if (!top_k_active && accepts_dictionary)
        {
            const auto * lc = typeid_cast<const ColumnLowCardinality *>(keys[i]);
            if (lc && (keys_and_packed_string || !lc->getDictionary().nestedColumnIsNullable()))
                continue;
        }

        auto full = recursiveRemoveLowCardinality(keys[i]->getPtr());
        if (full.get() != keys[i])
        {
            materialized_columns.push_back(std::move(full));
            keys[i] = materialized_columns.back().get();
        }
    }

    /// Hash tables compare floating point keys bitwise, but `-0.` is equal to `0.`.
    replaceNegativeZeros(keys, materialized_columns);
}

Columns Aggregator::PreparedAggregateInputs::prepareInOrderKeys(bool hash_keys)
{
    /// The sort description may contain duplicates. Only prepare each grouping key once.
    const auto & positions = aggregator.keys_positions;
    Columns ordered_keys(positions.size());
    for (size_t i = 0; i < positions.size(); ++i)
        ordered_keys[i] = removeSpecialRepresentations(view.full(positions[i]))->convertToFullColumnIfConst();

    /// Hash tables compare floating point keys bitwise, but `-0.` is equal to `0.`.
    /// Keep the original values for finding the sorted ranges and emitting their keys.
    if (hash_keys)
    {
        keys.resize(ordered_keys.size());
        for (size_t i = 0; i < keys.size(); ++i)
            keys[i] = ordered_keys[i].get();
        replaceNegativeZeros(keys, materialized_columns);
    }
    return ordered_keys;
}

bool Aggregator::PreparedAggregateInputs::repeatedValuesAddNothing()
{
    if (!indexed_keys)
        return false;

    for (size_t i = 0; i < aggregator.params.aggregates_size; ++i)
    {
        if (!aggregator.aggregate_functions[i]->getRowSelection().ignoresRepeatedRows())
            return false;
        for (const size_t pos : aggregator.aggregates_positions[i])
        {
            if (!isColumnConst(*columns().at(pos)) && !view.readSameRows(pos, aggregator.keys_positions.front()))
                return false;
        }
    }
    return true;
}

size_t Aggregator::PreparedAggregateInputs::constantBatchSize(const ColumnNumbers & positions, const IAggregateFunction & function) const
{
    if (aggregator.params.keys_size || positions.empty())
        return 0;

    const size_t rows = columns().at(positions.front())->size();
    if (!rows)
        return 0;

    size_t row_bytes = 0;
    for (size_t pos : positions)
    {
        const auto * column = typeid_cast<const ColumnConst *>(columns().at(pos).get());
        if (!column)
            return 0;
        row_bytes += recursiveRemoveLowCardinality(column->getDataColumnPtr())->byteSize();
    }

    /// A large constant can be much bigger than an ordinary row. Reuse a bounded
    /// batch until every copy has contributed to the state.
    static constexpr size_t max_bytes_of_constant_copy = 1_MiB;
    return function.getRowSelection().ignoresRepeatedRows() ? 1 : std::clamp<size_t>(max_bytes_of_constant_copy / std::max<size_t>(row_bytes, 1), 1, rows);
}

const ColumnIndex * Aggregator::PreparedAggregateInputs::prepareIndexedArguments(const ColumnNumbers & positions, ColumnRawPtrs & arguments)
{
    /// Use the specialized batch loops for small numeric arguments. A fixed-width
    /// value such as `FixedString(4096)` can still be expensive to expand.
    const bool useful = std::ranges::any_of(positions, [&](size_t pos)
    {
        const auto * replicated = typeid_cast<const ColumnReplicated *>(columns().at(pos).get());
        return replicated && ColumnReplicated::isUsefulFor(*replicated->getNestedColumn());
    });
    if (!useful)
        return nullptr;

    /// All arguments of `addBatchIndexed` must agree on one position per row.
    auto values = view.findValues(positions);
    if (!values)
        return nullptr;

    /// The adaptive combiner and staged records address argument values with `UInt32` row numbers.
    if (!staging_arguments.empty() && values->values.front()->size() > std::numeric_limits<UInt32>::max())
        return nullptr;

    if (indexed_arguments.empty())
        indexed_arguments.resize(columns().size());
    for (size_t j = 0; j < positions.size(); ++j)
    {
        auto & argument = indexed_arguments[positions[j]];
        if (!argument.values)
        {
            argument.values = recursiveRemoveLowCardinality(removeSpecialRepresentations(values->values[j]));
            argument.indexes = values->indexes;
        }
        arguments[j] = argument.values.get();
    }
    return &*indexed_arguments[positions.front()].indexes;
}

const IColumn * Aggregator::PreparedAggregateInputs::prepareArgument(
    size_t position, bool allow_sparse, bool allow_dictionary, AggregateFunctionInstruction & instruction)
{
    auto column = view.full(position);
    if (instruction.constant_argument_rows)
        column = column->cloneResized(instruction.constant_argument_rows);
    column = column->convertToFullColumnIfConst();

    /// `addBatchSparse` requires a top-level sparse column with defaults. A dense
    /// tuple with sparse elements must have its nested columns expanded too.
    /// In-order aggregation must keep defaults at their input positions. The sparse
    /// batch adds them together at the end of a run, changing e.g. `groupArray`.
    if (aggregator.params.aggregation_in_order)
        column = removeSpecialRepresentations(column);
    else if (!allow_sparse || !column->isSparse() || !column->getNumberOfDefaultRows())
        column = recursiveRemoveSparse(column);

    if (allow_dictionary && canUseDictionary(*column))
        instruction.input = Input::LowCardinality;
    else
        column = recursiveRemoveLowCardinality(column);
    if (column->isSparse())
        instruction.input = Input::Sparse;

    if (column.get() == columns()[position].get())
        return column.get();
    materialized_columns.push_back(std::move(column));
    return materialized_columns.back().get();
}

void Aggregator::PreparedAggregateInputs::prepareArguments(AggregateColumns & arguments, bool may_stage)
{
    const size_t count = aggregator.params.aggregates_size;
    batch.resize(count + 1);
    batch.back().that = nullptr;
    if (may_stage && count && !aggregator.is_simple_count)
        staging_arguments.resize(columns().size());

    for (size_t i = 0; i < count; ++i)
    {
        const auto & positions = aggregator.aggregates_positions[i];
        auto & args = arguments[i];
        args.resize(positions.size());
        auto & instruction = batch[i];
        const auto & function = *aggregator.aggregate_functions[i];
        instruction.constant_argument_rows = constantBatchSize(positions, function);

        /// The `-Array` combinator adds array elements, so its batch cannot use
        /// an index that addresses whole rows.
        if (!positions.empty() && columns().at(positions.front())->isReplicated()
            && !typeid_cast<const AggregateFunctionArray *>(unwrapState(&function)))
            instruction.value_indexes = prepareIndexedArguments(positions, args);

        if (instruction.value_indexes)
            instruction.input = Input::Indexed;
        else
        {
            const bool single = positions.size() == 1;
            const bool allow_dictionary
                = single && !aggregator.params.keys_size && !instruction.constant_argument_rows && function.getRowSelection().ignoresRepeatedRows();
            for (size_t j = 0; j < positions.size(); ++j)
                args[j] = prepareArgument(positions[j], single, allow_dictionary, instruction);
        }

        if (!staging_arguments.empty())
        {
            for (size_t j = 0; j < positions.size(); ++j)
                staging_arguments[positions[j]].consider(args[j], instruction.value_indexes);
        }

        aggregator.bindAggregateFunction(i, args, instruction, nested_columns);
    }
}

void Aggregator::bindAggregateFunction(
    size_t i, ColumnRawPtrs & arguments, AggregateFunctionInstruction & instruction, NestedColumnsHolder & nested_columns) const
{
    instruction.can_optimize_equal_keys_ranges = aggregate_functions[i]->canOptimizeEqualKeysRanges();
    instruction.state_offset = offsets_of_aggregate_states[i];
    instruction.that = unwrapState(aggregate_functions[i]);
    instruction.batch_that = instruction.that;
    instruction.batch_arguments = arguments.data();

    if (const auto * array = typeid_cast<const AggregateFunctionArray *>(instruction.that))
    {
        instruction.batch_that = unwrapState(array->getNestedFunction().get());
        auto [elements, offsets] = checkAndGetNestedArrayOffset(arguments.data(), instruction.batch_that->getArgumentTypes().size());
        nested_columns.push_back(std::move(elements));
        instruction.batch_arguments = nested_columns.back().data();
        instruction.offsets = offsets;
    }
}

}
