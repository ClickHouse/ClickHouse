#pragma once

#include <Columns/IndexedBlockView.h>
#include <Interpreters/Aggregator.h>

namespace DB
{

/// A frozen producer needs the original argument of each missed row. For example,
/// `sumArray(a)` stages the whole array even though the batch sums its elements.
struct PreparedAggregateArgument
{
    const IColumn * column = nullptr;
    const ColumnIndex * indexes = nullptr;

    void consider(const IColumn * candidate, const ColumnIndex * candidate_indexes);
};

/// The keys and aggregate instructions for one block. A block can cross the adaptive
/// freeze threshold, so both halves borrow the same columns and indexes. The caller
/// reuses the raw pointer buffers for keys and arguments on the next block.
class Aggregator::PreparedAggregateInputs
{
public:
    PreparedAggregateInputs(const Aggregator & aggregator_, const Columns & columns_, ColumnRawPtrs & keys_)
        : aggregator(aggregator_), view(columns_), keys(keys_)
    {
    }
    PreparedAggregateInputs(const Aggregator &, Columns &&, ColumnRawPtrs &) = delete;

    void prepareKeys(const AggregatedDataVariants & result, bool non_empty);

    /// Run boundaries need one key per input row. A partially sorted grouping also
    /// hashes the keys within each run, using the same columns except for negative zeros.
    [[nodiscard]] Columns prepareInOrderKeys(bool hash_keys);

    void prepareArguments(AggregateColumns & arguments, bool may_stage = false);

    [[nodiscard]] const Columns & columns() const { return view.getColumns(); }
    [[nodiscard]] const ColumnRawPtrs & keyColumns() const { return keys; }
    [[nodiscard]] bool keysAreConstant() const { return constant_keys; }
    [[nodiscard]] const ColumnIndex * keyIndexes() const { return indexed_keys ? &indexed_keys->indexes : nullptr; }
    [[nodiscard]] AggregateFunctionInstruction * instructions() { return batch.data(); }
    [[nodiscard]] std::span<const PreparedAggregateArgument> stagingArguments() const { return staging_arguments; }

    /// For `max(price)`, repeated keys are enough to skip a row only if they also
    /// repeat the price. Even identical rows still matter to `count`.
    [[nodiscard]] bool repeatedValuesAddNothing();

private:
    using Input = AggregateFunctionInstruction::Input;

    [[nodiscard]] size_t constantBatchSize(const ColumnNumbers & positions, const IAggregateFunction & function) const;
    [[nodiscard]] const ColumnIndex * prepareIndexedArguments(const ColumnNumbers & positions, ColumnRawPtrs & arguments);
    [[nodiscard]] const IColumn * prepareArgument(size_t position, bool allow_sparse, bool allow_dictionary, AggregateFunctionInstruction & instruction);

    const Aggregator & aggregator;
    IndexedBlockView view;
    ColumnRawPtrs & keys;
    bool constant_keys = false;
    std::optional<IndexedValues> indexed_keys;

    Columns materialized_columns;
    NestedColumnsHolder nested_columns;
    AggregateFunctionInstructions batch;

    /// Allocated only for blocks with indexed arguments. A column used by several
    /// functions is normalized once. Its index has a stable address for the block.
    struct IndexedArgument
    {
        ColumnPtr values;
        std::optional<ColumnIndex> indexes;
    };
    VectorWithMemoryTracking<IndexedArgument> indexed_arguments;
    VectorWithMemoryTracking<PreparedAggregateArgument> staging_arguments;
};

}
