#pragma once

#include <Core/SortDescription.h>
#include <Interpreters/Aggregator.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/Transforms/AggregatingTransform.h>
#include <Processors/Transforms/finalizeChunk.h>
#include <Processors/Chunk.h>

namespace DB
{

struct InputOrderInfo;
using InputOrderInfoPtr = std::shared_ptr<const InputOrderInfo>;

struct ChunkInfoWithAllocatedBytes : public ChunkInfoCloneable<ChunkInfoWithAllocatedBytes>
{
    ChunkInfoWithAllocatedBytes(const ChunkInfoWithAllocatedBytes & other) = default;
    explicit ChunkInfoWithAllocatedBytes(Int64 allocated_bytes_)
        : allocated_bytes(allocated_bytes_) {}

    Int64 allocated_bytes;
};

class AggregatingInOrderTransform final : public IProcessor
{
public:
    AggregatingInOrderTransform(
        SharedHeader header,
        AggregatingTransformParamsPtr params,
        const SortDescription & sort_description_for_merging,
        const SortDescription & group_by_description_,
        size_t max_block_size_,
        size_t max_block_bytes_,
        ManyAggregatedDataPtr many_data,
        size_t current_variant,
        size_t limit_hint_,
        size_t limit_prefix_columns_,
        RuntimeDataflowStatisticsCacheUpdaterPtr dataflow_cache_updater_);

    AggregatingInOrderTransform(
        SharedHeader header,
        AggregatingTransformParamsPtr params,
        const SortDescription & sort_description_for_merging,
        const SortDescription & group_by_description_,
        size_t max_block_size_,
        size_t max_block_bytes_,
        size_t limit_hint_,
        size_t limit_prefix_columns_,
        RuntimeDataflowStatisticsCacheUpdaterPtr dataflow_cache_updater_);

    ~AggregatingInOrderTransform() override;

    String getName() const override { return "AggregatingInOrderTransform"; }

    Status prepare() override;

    void work() override;

    void consume(Chunk chunk, size_t first_row);
    void setRowsBeforeAggregationCounter(RowsBeforeStepCounterPtr counter) override { rows_before_aggregation.swap(counter); }

private:
    void generate();
    void finalizeCurrentChunk(Chunk chunk, size_t key_end);
    void clearChunkPreparation();
    /// Whether the key at `row` of `key_columns` differs from the current key in the first
    /// `limit_prefix_columns` columns, i.e. whether a boundary of the `ORDER BY` prefix is reached.
    bool isLimitPrefixBoundary(size_t row) const;

    size_t max_block_size;
    size_t max_block_bytes;
    size_t cur_block_size = 0;
    size_t cur_block_bytes = 0;

    MutableColumns res_key_columns;
    MutableColumns res_aggregate_columns;

    AggregatingTransformParamsPtr params;
    ColumnsMask aggregates_mask;

    /// For sortBlock()
    SortDescription sort_description;
    SortDescriptionWithPositions group_by_description;
    bool group_by_key = false;
    Chunk group_by_chunk;
    ColumnRawPtrs key_columns_raw;

    Aggregator::AggregateColumns aggregate_columns;

    /// Prepared from the input chunk when its first row is consumed, reused when a block ends inside it.
    Columns materialized_columns;
    Columns key_columns;
    Aggregator::NestedColumnsHolder nested_columns_holder;
    Aggregator::AggregateFunctionInstructions aggregate_function_instructions;

    ManyAggregatedDataPtr many_data;
    AggregatedDataVariants & variants;

    UInt64 src_rows = 0;
    UInt64 src_bytes = 0;
    UInt64 res_rows = 0;

    /// The stream may stop early once it has emitted `limit_hint` groups, but only at a
    /// boundary of the first `limit_prefix_columns` columns of `group_by_description`, which
    /// are the columns the query is ordered by. Otherwise a group tied on those columns with
    /// the emitted ones could be cut off here while another stream emits its partial state,
    /// and the final sort could pick that partial group.
    size_t limit_hint = 0;
    size_t limit_prefix_columns = 0;
    bool limit_reached = false;

    bool need_generate = false;
    bool block_end_reached = false;
    bool is_consume_started = false;
    bool is_consume_finished = false;

    Block res_header;
    Chunk current_chunk;
    /// Rows of `current_chunk` before it are already aggregated.
    size_t current_chunk_first_row = 0;
    Chunk to_push_chunk;

    RowsBeforeStepCounterPtr rows_before_aggregation;

    RuntimeDataflowStatisticsCacheUpdaterPtr dataflow_cache_updater;

    LoggerPtr log = getLogger("AggregatingInOrderTransform");
};


class FinalizeAggregatedTransform final : public ISimpleTransform
{
public:
    FinalizeAggregatedTransform(SharedHeader header, const AggregatingTransformParamsPtr & params_);

    void transform(Chunk & chunk) override;
    String getName() const override { return "FinalizeAggregatedTransform"; }

private:
    AggregatingTransformParamsPtr params;
    ColumnsMask aggregates_mask;
};


}
