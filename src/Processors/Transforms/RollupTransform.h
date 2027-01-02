#pragma once
#include <memory>
#include <Core/ColumnNumbers.h>
#include <Processors/IAccumulatingTransform.h>
#include <Processors/Transforms/AggregatingTransform.h>
#include <Processors/Transforms/finalizeChunk.h>

namespace DB
{

/// The input has the keys and then the states of the aggregates, in the order of `params_`, as `Aggregator::mergeBlocks`
/// requires.
struct GroupByModifierTransform : public IAccumulatingTransform
{
    GroupByModifierTransform(SharedHeader header, AggregatingTransformParamsPtr params_, bool use_nulls_);

protected:
    void consume(Chunk chunk) override;

    void mergeConsumed();

    Chunk merge(Chunks && chunks, bool is_input, bool final);

    MutableColumnPtr getColumnWithDefaults(size_t key, size_t n) const;

    void makeKeysNullableIfNeeded(Columns & columns) const;

    /// Changes the states in a chunk of the input layout to the values.
    void finalize(Chunk & chunk) const;

    AggregatingTransformParamsPtr params;

    bool use_nulls;

    /// The keys are the first columns.
    const size_t keys_size;

    std::unique_ptr<Aggregator> output_aggregator;

    Block intermediate_header;
    /// The header of a generated chunk after `finalizeChunk`, without `__grouping_set`.
    const Block finalized_header;
    const ColumnsMask aggregates_mask;

    Chunks consumed_chunks;
    Chunk current_chunk;
};

/// Takes blocks after grouping, with non-finalized aggregate functions.
/// Calculates subtotals and grand totals values for a set of columns.
class RollupTransform final : public GroupByModifierTransform
{
public:
    RollupTransform(SharedHeader header, AggregatingTransformParamsPtr params, bool use_nulls_, bool input_keys_are_unique);
    String getName() const override { return "RollupTransform"; }

protected:
    Chunk generate() override;

private:
    const bool input_merge_is_redundant;

    size_t last_removed_key = 0;
    size_t set_counter = 0;
};

}
