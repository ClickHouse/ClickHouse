#include <Processors/Transforms/AggregatingInOrderTransform.h>
#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Storages/SelectQueryInfo.h>
#include <Columns/findEqualRangeEndAssumeSorted.h>
#include <Columns/ColumnAggregateFunction.h>
#include <Columns/replaceNegativeZeros.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/logger_useful.h>
#include <Common/formatReadable.h>
#include <Common/MemoryTracker.h>
#include <Interpreters/Context.h>
#include <Interpreters/sortBlock.h>

namespace DB
{

namespace FailPoints
{
extern const char aggregating_in_order_transform_cancel_mid_loop[];
extern const char aggregating_in_order_transform_throw_after_first_key_states[];
}

namespace ErrorCodes
{
extern const int FAULT_INJECTED;
}

AggregatingInOrderTransform::AggregatingInOrderTransform(
    SharedHeader header,
    AggregatingTransformParamsPtr params_,
    const SortDescription & sort_description_for_merging,
    const SortDescription & group_by_description_,
    size_t max_block_size_, size_t max_block_bytes_,
    size_t limit_hint_,
    size_t limit_prefix_columns_,
    RuntimeDataflowStatisticsCacheUpdaterPtr dataflow_cache_updater_)
    : AggregatingInOrderTransform(std::move(header), std::move(params_),
        sort_description_for_merging, group_by_description_,
        max_block_size_, max_block_bytes_,
        std::make_unique<ManyAggregatedData>(1), 0,
        limit_hint_,
        limit_prefix_columns_,
        std::move(dataflow_cache_updater_))
{
}

AggregatingInOrderTransform::AggregatingInOrderTransform(
    SharedHeader header, AggregatingTransformParamsPtr params_,
    const SortDescription & sort_description_for_merging,
    const SortDescription & group_by_description_,
    size_t max_block_size_, size_t max_block_bytes_,
    ManyAggregatedDataPtr many_data_, size_t current_variant,
    size_t limit_hint_,
    size_t limit_prefix_columns_,
    RuntimeDataflowStatisticsCacheUpdaterPtr dataflow_cache_updater_)
    : IProcessor({std::move(header)}, {params_->getCustomHeader(false)})
    , max_block_size(max_block_size_)
    , max_block_bytes(max_block_bytes_)
    , params(std::move(params_))
    , aggregates_mask(getAggregatesMask(params->getHeader(), params->params.aggregates))
    , sort_description(group_by_description_)
    , aggregate_columns(params->params.aggregates_size)
    , many_data(std::move(many_data_))
    , variants(*many_data->variants[current_variant])
    , limit_hint(limit_hint_)
    , dataflow_cache_updater(std::move(dataflow_cache_updater_))
{
    /// We won't finalize states in order to merge same states (generated due to multi-thread execution) in AggregatingSortedTransform
    res_header = params->getCustomHeader(/* final_= */ false);

    for (size_t i = 0; i < sort_description_for_merging.size(); ++i)
    {
        const auto & column_description = group_by_description_[i];
        group_by_description.emplace_back(column_description, res_header.getPositionByName(column_description.column_name));
    }

    if (sort_description_for_merging.size() < group_by_description_.size())
    {
        group_by_key = true;
        /// group_by_description may contains duplicates, so we use keys_size from Aggregator::params
        key_columns_raw.resize(params->params.keys_size);
    }

    /// The `ORDER BY` may extend past the columns the input is sorted by; a boundary of the
    /// sorted columns alone is then a boundary of the `ORDER BY` prefix as well.
    limit_prefix_columns = std::min(limit_prefix_columns_, group_by_description.size());
}

bool AggregatingInOrderTransform::isLimitPrefixBoundary(const Columns & key_columns, size_t row) const
{
    /// Without a prefix, any group may be cut off.
    if (limit_prefix_columns == 0)
        return true;

    return !equalsCurrentKey(key_columns, row, limit_prefix_columns);
}

bool AggregatingInOrderTransform::equalsCurrentKey(const Columns & key_columns, size_t row, size_t num_columns) const
{
    for (size_t i = 0; i < num_columns; ++i)
    {
        const auto & elem = group_by_description[i];
        size_t ind = elem.column_number;
        if (res_key_columns[ind]->compareAt(cur_block_size - 1, row, *key_columns[ind], elem.base.nulls_direction) != 0)
            return false;
    }
    return true;
}

AggregatingInOrderTransform::~AggregatingInOrderTransform() = default;

static Int64 getCurrentMemoryUsage()
{
    Int64 current_memory_usage = 0;
    if (auto * memory_tracker = CurrentThread::getMemoryTracker())
        current_memory_usage = memory_tracker->get();
    return current_memory_usage;
}

void AggregatingInOrderTransform::consume(Chunk chunk)
{
    const Columns & columns = chunk.getColumns();

    size_t rows = chunk.getNumRows();
    if (rows == 0)
        return;

    if (!is_consume_started)
    {
        LOG_TRACE(log, "Aggregating in order");
        is_consume_started = true;
    }

    src_rows += rows;
    src_bytes += chunk.bytes();

    Columns materialized_columns;
    Columns key_columns(params->params.keys_size);
    for (size_t i = 0; i < params->params.keys_size; ++i)
    {
        const auto pos = inputs.front().getHeader().getPositionByName(params->params.keys[i]);
        materialized_columns.push_back(chunk.getColumns().at(pos)->convertToFullColumnIfConst());
        key_columns[i] = materialized_columns.back();
        if (group_by_key)
            key_columns_raw[i] = materialized_columns.back().get();
    }

    /// Hash tables compare floating point keys bitwise, but `-0.` is equal to `0.`.
    /// Only the hashed keys are replaced; `key_columns` keep the original values for finding the sorted ranges.
    if (group_by_key)
        replaceNegativeZeros(key_columns_raw, materialized_columns);

    Aggregator::NestedColumnsHolder nested_columns_holder;
    Aggregator::AggregateFunctionInstructions aggregate_function_instructions;
    if (!params->params.only_merge)
    {
        params->aggregator.prepareAggregateInstructions(
            columns, aggregate_columns, materialized_columns, aggregate_function_instructions, nested_columns_holder);
    }

    Aggregator::AggregateColumnsConstData aggregate_columns_data;
    if (params->params.only_merge)
    {
        aggregate_columns_data.reserve(params->params.aggregates_size);
        for (size_t i = 0; i < columns.size(); ++i)
        {
            if (!aggregates_mask[i])
                continue;
            aggregate_columns_data.push_back(typeid_cast<const ColumnAggregateFunction &>(*columns[i]).getData());
        }
    }

    size_t key_end = 0;
    size_t key_begin = 0;

    SortedKeyRuns key_runs(group_by_description.size());

    /// After this call's scratch (the materialized input, the pointers into it and the key runs), which is freed when it returns.
    Int64 initial_memory_usage = getCurrentMemoryUsage();

    /// If we don't have a block we create it and fill with first key
    if (!cur_block_size)
    {
        res_key_columns.resize(params->params.keys_size);
        for (size_t i = 0; i < params->params.keys_size; ++i)
            res_key_columns[i] = res_header.safeGetByPosition(i).type->createColumn();

        if (group_by_key)
        {
            params->aggregator.fillKeyColumnsWithSingleKey(key_columns, key_begin, res_key_columns);
        }
        else
        {
            params->aggregator.createStatesAndFillKeyColumnsWithSingleKey(variants, key_columns, key_begin, res_key_columns);
            fiu_do_on(FailPoints::aggregating_in_order_transform_throw_after_first_key_states, {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injected fault after the states of the first key were created");
            });
        }

        if (!group_by_key)
        {
            res_aggregate_columns.resize(params->params.aggregates_size);
            for (size_t i = 0; i < params->params.aggregates_size; ++i)
                res_aggregate_columns[i] = res_header.safeGetByPosition(i + params->params.keys_size).type->createColumn();

            params->aggregator.addArenasToAggregateColumns(variants, res_aggregate_columns);
        }
        ++cur_block_size;
    }

    Int64 current_memory_usage = 0;

    size_t interval_index = 0;

    /// The input is sorted, so the rows from `key_begin` that continue the current key form a run.
    /// Only the first row of the chunk may start a new key; afterwards `key_begin` is always the row
    /// the current key was taken from.
    bool key_begin_is_current_key = equalsCurrentKey(key_columns, key_begin, group_by_description.size());

    /// Will split block into segments with the same key
    while (key_end != rows)
    {
        /// Cancellation is only checked between work() calls, but one consume() over a chunk with many
        /// keys can run for a long time; check per key interval so a cancelled query stops promptly.
        if (isCancelled())
        {
            LOG_TEST(log, "Cancelled between key intervals");
            return;
        }

        if (interval_index == 5)
        {
            /// This runs inside `IProcessor::work()`, which must only use CPU and never wait, so the
            /// hook cancels the query the same way `KILL QUERY` does instead of blocking: the
            /// check above then observes the cancellation on the next interval.
            fiu_do_on(FailPoints::aggregating_in_order_transform_cancel_mid_loop, {
                if (auto query_context = CurrentThread::tryGetQueryContext())
                    query_context->killCurrentQuery();
            });
        }
        ++interval_index;

        /// Find the first position of new (not current) key in current chunk
        if (key_begin_is_current_key)
        {
            key_end = key_runs.findRunEnd(
                key_begin,
                rows,
                [&](size_t i, size_t from, size_t bound)
                {
                    const auto & elem = group_by_description[i];
                    return key_columns[elem.column_number]->getEqualRangeEndAssumeSorted(from, bound, elem.base.nulls_direction);
                });
        }
        else
        {
            key_end = key_begin;
        }

        /// Add data to aggr. state if interval is not empty. Empty when haven't found current key in new block.
        if (key_begin != key_end)
        {
            if (params->params.only_merge)
            {
                if (group_by_key)
                    params->aggregator.mergeOnBlockSmall(variants, key_begin, key_end, aggregate_columns_data, key_columns_raw);
                else
                    params->aggregator.mergeOnIntervalWithoutKey(variants, key_begin, key_end, aggregate_columns_data, is_cancelled);
            }
            else
            {
                if (group_by_key)
                    params->aggregator.executeOnBlockSmall(variants, key_begin, key_end, key_columns_raw, aggregate_function_instructions.data());
                else
                    params->aggregator.executeOnIntervalWithoutKey(variants, key_begin, key_end, aggregate_function_instructions.data());
            }
        }

        current_memory_usage = std::max<Int64>(getCurrentMemoryUsage() - initial_memory_usage, 0);

        /// We finalize last key aggregation state if a new key found.
        if (key_end != rows)
        {
            if (!group_by_key)
                params->aggregator.addSingleKeyToAggregateColumns(variants, res_aggregate_columns);

            /// Enough groups have been emitted and the new key starts a new value of the
            /// `ORDER BY` prefix, so the rest of the input cannot be needed (see `limit_prefix_columns`).
            /// With `group_by_key`, `cur_block_size` counts runs of the sorted key columns rather than
            /// groups; the groups accumulated for the current block are the entries of the hash table.
            size_t cur_block_groups = group_by_key ? variants.size() : cur_block_size;
            if (limit_hint && cur_block_groups + res_rows >= limit_hint && isLimitPrefixBoundary(key_columns, key_end))
                limit_reached = true;

            /// If max_block_size or limit_hint is reached we have to stop consuming and generate the block. Save the extra rows into new chunk.
            if (cur_block_size >= max_block_size || cur_block_bytes + current_memory_usage >= max_block_bytes || limit_reached)
            {
                if (group_by_key)
                    group_by_chunk
                        = params->aggregator.prepareChunkAndFillSingleLevel</* return_single_block */ true>(variants, /* final= */ false).chunk;
                cur_block_bytes += current_memory_usage;

                /// When limit is reached, don't save leftover rows — we're done.
                /// Set block_end_reached + need_generate to trigger generate(),
                /// which will produce the output and then set is_consume_finished.
                if (limit_reached)
                {
                    block_end_reached = true;
                    need_generate = true;
                    variants.invalidate();
                }
                else
                {
                    finalizeCurrentChunk(std::move(chunk), key_end);
                }

                if (rows_before_aggregation)
                    rows_before_aggregation->add(key_end);
                return;
            }

            /// Record the new key in res_key_columns; only full-key mode also creates its state
            if (group_by_key)
                params->aggregator.fillKeyColumnsWithSingleKey(key_columns, key_end, res_key_columns);
            else
                params->aggregator.createStatesAndFillKeyColumnsWithSingleKey(variants, key_columns, key_end, res_key_columns);
            ++cur_block_size;
            key_begin_is_current_key = true;
        }

        key_begin = key_end;
    }

    /// Without a prefix to respect, the stream may also stop inside a run of equal sort keys.
    if (limit_hint && limit_prefix_columns == 0 && (group_by_key ? variants.size() : cur_block_size) + res_rows >= limit_hint)
    {
        if (group_by_key)
            group_by_chunk = params->aggregator.prepareChunkAndFillSingleLevel</* return_single_block */ true>(variants, /* final= */ false).chunk;
        else
            params->aggregator.addSingleKeyToAggregateColumns(variants, res_aggregate_columns);

        limit_reached = true;
        block_end_reached = true;
        need_generate = true;
        variants.invalidate();

        if (rows_before_aggregation)
            rows_before_aggregation->add(rows);
        cur_block_bytes += current_memory_usage;
        return;
    }

    if (rows_before_aggregation)
        rows_before_aggregation->add(rows);

    cur_block_bytes += current_memory_usage;
    block_end_reached = false;
}

void AggregatingInOrderTransform::finalizeCurrentChunk(Chunk chunk, size_t key_end)
{
    size_t rows = chunk.getNumRows();
    Columns source_columns = chunk.detachColumns();

    for (auto & source_column : source_columns)
        source_column = source_column->cut(key_end, rows - key_end);

    current_chunk = Chunk(source_columns, rows - key_end);
    src_rows -= current_chunk.getNumRows();

    block_end_reached = true;
    need_generate = true;
    variants.invalidate();
}

void AggregatingInOrderTransform::work()
{
    if (is_consume_finished || need_generate)
    {
        generate();
    }
    else
    {
        consume(std::move(current_chunk));
    }
}


IProcessor::Status AggregatingInOrderTransform::prepare()
{
    auto & output = outputs.front();
    auto & input = inputs.back();

    /// Check can output.
    if (output.isFinished())
    {
        input.close();
        return Status::Finished;
    }

    if (!output.canPush())
    {
        input.setNotNeeded();
        return Status::PortFull;
    }

    if (block_end_reached)
    {
        if (need_generate)
        {
            return Status::Ready;
        }

        output.push(std::move(to_push_chunk));

        /// When limit is reached, we set is_consume_finished in generate()
        /// and don't save leftover rows. Finish immediately after pushing.
        if (is_consume_finished)
        {
            output.finish();
            input.close();
            LOG_DEBUG(log, "Aggregated. {} to {} rows (from {})", src_rows, res_rows, formatReadableSizeWithBinarySuffix(src_bytes));
            return Status::Finished;
        }

        return Status::Ready;
    }

    if (is_consume_finished)
    {
        output.push(std::move(to_push_chunk));
        output.finish();
        LOG_DEBUG(log, "Aggregated. {} to {} rows (from {})", src_rows, res_rows, formatReadableSizeWithBinarySuffix(src_bytes));
        return Status::Finished;
    }

    if (input.isFinished())
    {
        is_consume_finished = true;
        return Status::Ready;
    }

    if (!input.hasData())
    {
        input.setNeeded();
        return Status::NeedData;
    }

    chassert(!is_consume_finished);
    current_chunk = input.pull(true /* set_not_needed */);
    removeSpecialColumnRepresentations(current_chunk);
    return Status::Ready;
}

void AggregatingInOrderTransform::generate()
{
    if (cur_block_size && is_consume_finished)
    {
        if (group_by_key)
            group_by_chunk
                = params->aggregator.prepareChunkAndFillSingleLevel</* return_single_block */ true>(variants, /* final= */ false).chunk;
        else
            params->aggregator.addSingleKeyToAggregateColumns(variants, res_aggregate_columns);
        variants.invalidate();
    }

    bool group_by_key_needs_empty_block = is_consume_finished && !cur_block_size;
    if (!group_by_key || group_by_key_needs_empty_block)
    {
        Block res = res_header.cloneEmpty();

        for (size_t i = 0; i < res_key_columns.size(); ++i)
            res.getByPosition(i).column = std::move(res_key_columns[i]);

        for (size_t i = 0; i < res_aggregate_columns.size(); ++i)
            res.getByPosition(i + res_key_columns.size()).column = std::move(res_aggregate_columns[i]);

        to_push_chunk = convertToChunk(res);
    }
    else
    {
        /// Sorting is required after aggregation, for proper merging, via
        /// FinishAggregatingInOrderTransform/MergingAggregatedBucketTransform
        auto block = params->getHeader();
        block.setColumns(group_by_chunk.detachColumns());
        sortBlock(block, sort_description);
        to_push_chunk = convertToChunk(block);
    }

    if (!to_push_chunk.getNumRows())
        return;

    if (dataflow_cache_updater)
    {
        dataflow_cache_updater->recordAggregationKeySizes(
            to_push_chunk, params->aggregator.getKeysPositions(), params->aggregator.getKeyTypes());
        dataflow_cache_updater->recordAggregationStateColumnSizes(
            to_push_chunk, params->aggregator.getKeysPositions(), res_header);
    }

    /// Clear arenas to allow to free them, when chunk will reach the end of pipeline.
    /// It's safe clear them here, because columns with aggregate functions already holds them.
    variants.aggregates_pools = { std::make_shared<Arena>() };
    variants.aggregates_pool = variants.aggregates_pools.at(0).get();

    /// Pass info about used memory by aggregate functions further.
    to_push_chunk.getChunkInfos().add(std::make_shared<ChunkInfoWithAllocatedBytes>(cur_block_bytes));

    cur_block_bytes = 0;
    cur_block_size = 0;

    res_rows += to_push_chunk.getNumRows();
    need_generate = false;

    /// If we have emitted enough groups up to a boundary of the `ORDER BY` prefix, stop consuming more input.
    if (limit_reached)
        is_consume_finished = true;
}

FinalizeAggregatedTransform::FinalizeAggregatedTransform(SharedHeader header, const AggregatingTransformParamsPtr & params_)
    : ISimpleTransform({std::move(header)}, {std::make_shared<const Block>(params_->getHeader())}, true)
    , params(params_)
    , aggregates_mask(getAggregatesMask(params->getHeader(), params->params.aggregates))
{
}

void FinalizeAggregatedTransform::transform(Chunk & chunk)
{
    if (params->final)
    {
        finalizeChunk(chunk, aggregates_mask, getOutputPort().getHeader());
        if (!params->resultNeedsAggregatedChunkInfo())
            chunk.getChunkInfos().extract<AggregatedChunkInfo>();
    }
    else if (!chunk.getChunkInfos().get<AggregatedChunkInfo>())
    {
        chunk.getChunkInfos().add(std::make_shared<AggregatedChunkInfo>());
    }
}


}
