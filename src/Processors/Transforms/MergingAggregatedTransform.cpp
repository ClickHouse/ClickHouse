#include <Processors/Transforms/MergingAggregatedTransform.h>
#include <Processors/Transforms/AggregatingTransform.h>
#include <Processors/Transforms/AggregatingInOrderTransform.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Common/iota.h>
#include <Common/logger_useful.h>
#include <Interpreters/ExpressionActions.h>
#include <DataTypes/DataTypesNumber.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

Block MergingAggregatedTransform::appendGroupingIfNeeded(const Block & in_header, Block out_header)
{
    /// __grouping_set is neither GROUP BY key nor an aggregate function.
    /// It behaves like a GROUP BY key, but we cannot append it to keys
    /// because it changes hashing method and buckets for two level aggregation.
    /// Now, this column is processed "manually" by merging each group separately.
    if (in_header.has("__grouping_set"))
        out_header.insert(0, in_header.getByName("__grouping_set"));

    return out_header;
}

static Columns selectColumns(const Columns & columns, const ColumnNumbers & positions)
{
    Columns result;
    result.reserve(positions.size());
    for (const size_t position : positions)
        result.push_back(columns[position]);
    return result;
}

MergingAggregatedTransform::~MergingAggregatedTransform() = default;

MergingAggregatedTransform::MergingAggregatedTransform(
    SharedHeader header_, const Aggregator::Params & params, bool final, const GroupingSetsKeys & grouping_sets_keys, size_t output_streams_)
    : IAccumulatingTransform(header_, std::make_shared<const Block>(appendGroupingIfNeeded(*header_, params.getHeader(final))))
    , output_streams(output_streams_)
{
    if (!grouping_sets_keys.empty())
    {
        if (!header_->has("__grouping_set"))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Cannot find __grouping_set column in header of MergingAggregatedTransform with grouping sets. "
                "Header {}", header_->dumpStructure());

        grouping_column_position = header_->getPositionByName("__grouping_set");
        const auto out_header = params.getHeader(final);

        grouping_sets.reserve(grouping_sets_keys.size());
        for (const auto & used_keys : grouping_sets_keys)
        {
            size_t group = grouping_sets.size();

            /// We should keep the order for GROUPING SET keys.
            /// Initiator creates a separate Aggregator for every group, so should we do here.
            /// Otherwise, two-level aggregation will split the data into different buckets,
            /// and the result may have duplicating rows.
            const auto params_of_input = params.forGroupingSet(used_keys);
            ColumnNumbers input_columns = params_of_input.keys;
            for (const auto & aggregate : params_of_input.aggregates)
                input_columns.push_back(aggregate.arguments.at(0));

            /// The positions in the chunk with only `input_columns`.
            ColumnNumbers keys(used_keys.size());
            iota(keys.data(), keys.size(), size_t(0));
            BoundAggregates aggregates = params_of_input.aggregates;
            for (size_t i = 0; i < aggregates.size(); ++i)
                aggregates[i].arguments = {keys.size() + i};

            Aggregator::Params set_params(
                std::move(keys),
                std::move(aggregates),
                params_of_input.states_header,
                params.overflow_row,
                /*only_merge_=*/ true,
                AggregationSettings{
                    .max_block_size = params.settings.max_block_size,
                    .min_hit_rate_to_use_consecutive_keys_optimization = params.settings.min_hit_rate_to_use_consecutive_keys_optimization,
                    .max_threads = params.settings.max_threads},
                params.methods);

            auto transform_params = std::make_shared<AggregatingTransformParams>(
                std::make_shared<const Block>(params_of_input.states_header), std::move(set_params), final);

            auto creating = AggregatingStep::makeCreatingMissingKeysForGroupingSetDAG(
                transform_params->getHeader(), out_header, params.keys_size, grouping_sets_keys, group, false);

            auto & grouping_set = grouping_sets.emplace_back();
            grouping_set.input_columns = std::move(input_columns);
            grouping_set.creating_missing_keys_actions = std::make_shared<ExpressionActions>(std::move(creating));
            grouping_set.has_nullable_keys = std::ranges::any_of(used_keys, [&](size_t key)
            {
                return isNullableOrLowCardinalityNullable(params.states_header.getByPosition(key).type);
            });
            grouping_set.params = std::move(transform_params);
        }
    }
    else
    {
        auto & grouping_set = grouping_sets.emplace_back();
        grouping_set.params = std::make_shared<AggregatingTransformParams>(header_, params, final);
    }
}

void MergingAggregatedTransform::addChunk(Columns columns, size_t num_rows, Int32 bucket_num, bool is_overflows)
{
    if (grouping_sets.size() == 1)
    {
        if (grouping_column_position)
            columns = selectColumns(columns, grouping_sets[0].input_columns);
        grouping_sets[0].bucket_to_chunks[bucket_num].emplace_back(
            Chunk(std::move(columns), num_rows), bucket_num, is_overflows);
        return;
    }

    const auto & grouping_column = columns[*grouping_column_position];

    /// Split a block by __grouping_set values.

    const auto * grouping_column_typed = typeid_cast<const ColumnUInt64 *>(grouping_column.get());
    if (!grouping_column_typed)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected UInt64 column for __grouping_set, got {}", grouping_column->getName());

    IColumn::Selector selector;

    const auto & grouping_data = grouping_column_typed->getData();
    UInt64 last_group = grouping_data[0];
    UInt64 max_group = last_group;
    for (size_t row = 1; row < num_rows; ++row)
    {
        auto group = grouping_data[row];

        /// Optimization for equal ranges.
        if (last_group == group)
            continue;

        /// Optimization for single group.
        if (selector.empty())
            selector.reserve(num_rows);

        /// Fill the last equal range.
        selector.resize_fill(row, last_group);
        last_group = group;
        max_group = std::max(last_group, max_group);
    }

    if (max_group >= grouping_sets.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Invalid group number {}. Number of groups {}.", last_group, grouping_sets.size());

    /// Optimization for single group.
    if (selector.empty())
    {
        grouping_sets[last_group].bucket_to_chunks[bucket_num].emplace_back(
            Chunk(selectColumns(columns, grouping_sets[last_group].input_columns), num_rows), bucket_num, is_overflows);
        return;
    }

    /// Fill the last equal range.
    selector.resize_fill(num_rows, last_group);

    const size_t num_groups = max_group + 1;
    VectorWithMemoryTracking<size_t> rows_of_group(num_groups);
    for (const auto group : selector)
        ++rows_of_group[group];

    VectorWithMemoryTracking<Columns> columns_of_group(num_groups, Columns(columns.size()));
    for (size_t i = 0; i < columns.size(); ++i)
    {
        if (i == *grouping_column_position)
            continue;

        auto split_columns = columns[i]->scatter(num_groups, selector);
        for (size_t group = 0; group < num_groups; ++group)
            columns_of_group[group][i] = std::move(split_columns[group]);
    }

    for (size_t group = 0; group < num_groups; ++group)
        grouping_sets[group].bucket_to_chunks[bucket_num].emplace_back(
            Chunk(selectColumns(columns_of_group[group], grouping_sets[group].input_columns), rows_of_group[group]),
            bucket_num,
            is_overflows);
}

void MergingAggregatedTransform::consume(Chunk chunk)
{
    if (!consume_started)
    {
        consume_started = true;
        LOG_TRACE(log, "Reading blocks of partially aggregated data.");
    }

    size_t input_rows = chunk.getNumRows();
    if (!input_rows)
        return;

    total_input_rows += input_rows;
    ++total_input_blocks;

    if (chunk.getChunkInfos().empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Chunk info was not set for chunk in MergingAggregatedTransform.");

    if (auto agg_info = chunk.getChunkInfos().get<AggregatedChunkInfo>())
    {
        /** If the remote servers used a two-level aggregation method,
          * then blocks will contain information about the number of the bucket.
          * Then the calculations can be parallelized by buckets.
          * We decompose the blocks to the bucket numbers indicated in them.
          */
        addChunk(chunk.detachColumns(), input_rows, agg_info->bucket_num, agg_info->is_overflows);
    }
    else if (chunk.getChunkInfos().get<ChunkInfoWithAllocatedBytes>())
    {
        addChunk(chunk.detachColumns(), input_rows, -1, false);
    }
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Chunk should have AggregatedChunkInfo in MergingAggregatedTransform.");
}

static void mergeMixedLevelsAsSingleLevel(Aggregator::BucketToChunks & bucket_to_chunks)
{
    auto unknown_bucket = bucket_to_chunks.find(-1);
    if (unknown_bucket == bucket_to_chunks.end() || bucket_to_chunks.rbegin()->first < 0)
        return;

    auto & single_level_chunks = unknown_bucket->second;
    if (std::ranges::all_of(single_level_chunks, [](const auto & agg_chunk) { return agg_chunk.is_overflows; }))
        return;

    for (auto it = std::next(unknown_bucket); it != bucket_to_chunks.end(); it = bucket_to_chunks.erase(it))
    {
        for (auto & agg_chunk : it->second)
            agg_chunk.bucket_num = -1;
        single_level_chunks.splice(single_level_chunks.end(), it->second);
    }
}

Chunk MergingAggregatedTransform::generate()
{
    if (!generate_started)
    {
        generate_started = true;
        LOG_DEBUG(log, "Read {} blocks of partially aggregated data, total {} rows.", total_input_blocks, total_input_rows);

        /// Exception safety. Make iterator valid in case any method below throws.
        next_chunk = chunks.begin();

        for (auto & grouping_set : grouping_sets)
        {
            auto & params = grouping_set.params;
            auto & bucket_to_chunks = grouping_set.bucket_to_chunks;
            AggregatedDataVariants data_variants;

            /// With group_by_use_nulls, producers bucket a set by its keys before they become Nullable, so their
            /// bucket numbers may not match this merge's hash; mixed with single-level chunks, equal keys would split.
            if (grouping_set.has_nullable_keys)
                mergeMixedLevelsAsSingleLevel(bucket_to_chunks);

            /// TODO: this operation can be made async. Add async for IAccumulatingTransform.
            params->aggregator.mergeBlocks(std::move(bucket_to_chunks), data_variants, is_cancelled);
            const size_t max_rows_per_block = Aggregator::singleLevelChunkRowsForFanOut(data_variants.sizeWithoutOverflowRow(), output_streams);
            auto merged_chunks = params->aggregator.convertToChunks(data_variants, params->final, max_rows_per_block);

            if (grouping_set.creating_missing_keys_actions)
            {
                auto res_header = params->getHeader();
                for (auto & agg_chunk : merged_chunks)
                {
                    size_t num_rows = agg_chunk.chunk.getNumRows();
                    auto block = res_header.cloneWithColumns(agg_chunk.chunk.detachColumns());
                    grouping_set.creating_missing_keys_actions->execute(block, num_rows);
                    agg_chunk.chunk = Chunk(block.getColumns(), num_rows);
                }
            }

            chunks.splice(chunks.end(), std::move(merged_chunks));
        }

        next_chunk = chunks.begin();
    }

    if (next_chunk == chunks.end())
        return {};

    Chunk chunk = std::move(next_chunk->chunk);

    /// All grouping sets have the same `final` and `overflow_row`.
    if (grouping_sets.front().params->resultNeedsAggregatedChunkInfo())
    {
        auto info = std::make_shared<AggregatedChunkInfo>();
        info->bucket_num = next_chunk->bucket_num;
        info->is_overflows = next_chunk->is_overflows;
        chunk.getChunkInfos().add(std::move(info));
    }

    ++next_chunk;

    return chunk;
}

}
