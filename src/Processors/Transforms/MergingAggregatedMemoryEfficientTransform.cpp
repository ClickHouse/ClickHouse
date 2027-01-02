#include <Common/VectorWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <algorithm>
#include <limits>
#include <set>
#include <tuple>
#include <Interpreters/Aggregator.h>
#include <Interpreters/sortBlock.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/ResizeProcessor.h>
#include <Processors/Transforms/AggregatingInOrderTransform.h>
#include <Processors/Transforms/MergingAggregatedMemoryEfficientTransform.h>
#include <QueryPipeline/Pipe.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

GroupingAggregatedTransform::GroupingAggregatedTransform(const Block & header_, size_t num_inputs_, AggregatingTransformParamsPtr params_)
    : IProcessor(InputPorts(num_inputs_, header_), {Block()})
    , num_inputs(num_inputs_)
    , params(std::move(params_))
    , last_bucket_number(num_inputs, -1)
    , input_out_of_order_buckets(num_inputs)
{
}

VectorWithMemoryTracking<Int32> GroupingAggregatedTransform::getDelayedBucketsBefore(Int32 bucket) const
{
    /// A bucket with a smaller id can be pushed after `bucket` if either we already have its data buffered,
    /// or some of the inputs told us that it delayed that bucket and it still can arrive.
    SetWithMemoryTracking<Int32> delayed;

    for (const auto & [delayed_bucket, num_inputs_delayed_that_bucket] : out_of_order_buckets)
        if (delayed_bucket < bucket && num_inputs_delayed_that_bucket > 0)
            delayed.insert(delayed_bucket);

    for (const auto & [buffered_bucket, buffered_chunks] : chunks_map)
    {
        if (buffered_bucket >= bucket)
            break;
        if (!buffered_chunks.empty())
            delayed.insert(buffered_bucket);
    }

    return {delayed.begin(), delayed.end()};
}

void GroupingAggregatedTransform::pushData(Chunks chunks, Int32 bucket, bool is_overflows)
{
    auto & output = outputs.front();

    auto info = std::make_shared<ChunksToMerge>();
    info->bucket_num = bucket;
    info->is_overflows = is_overflows;
    info->chunks = std::make_shared<Chunks>(std::move(chunks));
    if (!is_overflows)
        info->out_of_order_buckets = getDelayedBucketsBefore(bucket);

    /// Pushing the same bucket twice means it is merged twice and the same keys are returned twice.
    /// This is the failure mode of a producer which sends buckets out of order without reporting them as delayed.
    if (bucket >= 0 && !pushed_buckets.insert(bucket).second)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "GroupingAggregatedTransform pushed bucket {} twice", bucket);

    Chunk chunk;
    chunk.getChunkInfos().add(std::move(info));
    output.push(std::move(chunk));
}

Chunks GroupingAggregatedTransform::takeInInputOrder(InputChunks & chunks)
{
    std::sort(chunks.begin(), chunks.end(), [](const InputChunk & lhs, const InputChunk & rhs)
    {
        return std::tie(lhs.input, lhs.arrival) < std::tie(rhs.input, rhs.arrival);
    });

    Chunks result;
    result.reserve(chunks.size());
    for (auto & input_chunk : chunks)
        result.emplace_back(std::move(input_chunk.chunk));

    chunks.clear();
    return result;
}

/// An input which has finished cannot send anything else, so it does not hold a bucket back. An input
/// port reports itself finished only when it has no data left on it, so nothing of the bucket is lost.
bool GroupingAggregatedTransform::everyLiveInputIsPastBucket(Int32 bucket)
{
    for (size_t input = 0; input < num_inputs; ++input)
        if (last_bucket_number[input] <= bucket && !index_to_input[input]->isFinished())
            return false;

    return true;
}

GroupingAggregatedTransform::ChunksMap::iterator GroupingAggregatedTransform::findCompleteBucket()
{
    /// Chunks are sorted by bucket.
    if (all_inputs_finished)
        return chunks_map.begin();

    for (const auto & [bucket, inputs_delayed_that_bucket] : out_of_order_buckets)
    {
        /// The bucket is no longer delayed by any of the inputs.
        /// Either we received it from all sources (where it was not empty),
        /// or we received buckets with higher id-s and no delayed bucket information.
        ///
        /// Every input which can still send something has to be strictly past the bucket, not at it:
        /// an input whose last chunk is of this bucket can send more chunks of the same bucket, they
        /// would be merged and pushed a second time, and the keys of the bucket would be returned
        /// twice. The in order search below relies on the same: it takes the buckets before
        /// `current_bucket`, and `current_bucket` only moves on when every input has read a bucket
        /// after it.
        if (inputs_delayed_that_bucket == 0 && everyLiveInputIsPastBucket(bucket))
            if (auto it = chunks_map.find(bucket); it != chunks_map.end())
                return it;
    }

    for (; next_bucket_to_push < current_bucket; ++next_bucket_to_push)
    {
        /// If bucket is delayed by any of the inputs, we cannot push it. The loop above will take care of it at some point.
        if (out_of_order_buckets.contains(next_bucket_to_push))
            continue;

        if (auto it = chunks_map.find(next_bucket_to_push); it != chunks_map.end())
            return it;
    }

    return chunks_map.end();
}

bool GroupingAggregatedTransform::tryPushTwoLevelData()
{
    auto it = findCompleteBucket();
    if (it == chunks_map.end())
        return false;

    const Int32 bucket = it->first;
    pushData(takeInInputOrder(it->second), bucket, false);
    chunks_map.erase(it);
    out_of_order_buckets.erase(bucket);
    return true;
}

bool GroupingAggregatedTransform::tryPushSingleLevelData()
{
    if (single_level_chunks.empty())
        return false;

    pushData(takeInInputOrder(single_level_chunks), -1, false);
    return true;
}

bool GroupingAggregatedTransform::tryPushOverflowData()
{
    if (overflow_chunks.empty())
        return false;

    pushData(takeInInputOrder(overflow_chunks), -1, true);
    return true;
}

IProcessor::Status GroupingAggregatedTransform::prepare(const UpdatedInputPorts & updated_input_ports, const UpdatedOutputPorts &)
{
    /// Check can output.
    auto & output = outputs.front();

    if (output.isFinished())
    {
        for (auto & input : inputs)
            input.close();

        chunks_map.clear();
        last_bucket_number.clear();
        return Status::Finished;
    }

    if (!initialized_index_to_input)
    {
        initialized_index_to_input = true;
        auto in = inputs.begin();
        index_to_input.resize(num_inputs);

        for (size_t i = 0; i < num_inputs; ++i, ++in)
        {
            index_to_input[i] = in;
            input_port_to_index[&*in] = i;
        }
    }

    auto need_input = [this](size_t input_num) { return last_bucket_number[input_num] <= current_bucket; };

    if (!wait_input_ports_numbers.empty())
    {
        for (const auto * updated_input_port : updated_input_ports)
        {
            const auto updated_input_port_number = input_port_to_index.at(updated_input_port);
            if (!wait_input_ports_numbers.contains(updated_input_port_number))
                continue;

            auto & input = index_to_input[updated_input_port_number];
            if (!input->hasData())
            {
                wait_input_ports_numbers.erase(updated_input_port_number);
                continue;
            }

            auto chunk = input->pull();
            addChunk(std::move(chunk), updated_input_port_number);

            if (!input->isFinished() && need_input(updated_input_port_number))
                continue;

            wait_input_ports_numbers.erase(updated_input_port_number);
        }

        if (!wait_input_ports_numbers.empty())
            return Status::NeedData;
    }

    if (!output.canPush())
    {
        for (auto & input : inputs)
            input.setNotNeeded();

        return Status::PortFull;
    }

    /// Convert single level to two levels if have two-level input.
    if (has_two_level && !single_level_chunks.empty())
        return Status::Ready;

    bool pushed_to_output = false;

    /// Read next bucket if can.
    for (; ; ++current_bucket)
    {
        if (has_two_level)
        {
            /// Output if has data.
            if (!pushed_to_output)
                pushed_to_output = tryPushTwoLevelData();

            /// Do not read while a complete bucket is waiting for the output. We push at most one bucket per call,
            /// but one call can complete several of them, if the inputs already have data and some of them skip buckets.
            /// So otherwise the complete buckets would accumulate in `chunks_map` without any limit.
            if (pushed_to_output && findCompleteBucket() != chunks_map.end())
                return Status::PortFull;
        }

        bool finished = true;
        bool need_data = false;

        auto in = inputs.begin();
        for (size_t input_num = 0; input_num < num_inputs; ++input_num, ++in)
        {
            if (in->isFinished())
            {
                forgetOutOfOrderBucketsOfInput(input_num);
                continue;
            }

            finished = false;

            if (!need_input(input_num))
                continue;

            in->setNeeded();

            if (!in->hasData())
            {
                wait_input_ports_numbers.insert(input_num);
                need_data = true;
                continue;
            }

            auto chunk = in->pull();
            addChunk(std::move(chunk), input_num);

            if (!in->isFinished() && need_input(input_num))
            {
                wait_input_ports_numbers.insert(input_num);
                need_data = true;
            }
        }

        if (has_two_level && !single_level_chunks.empty())
            return Status::Ready;

        if (finished)
        {
            all_inputs_finished = true;
            break;
        }

        if (out_of_order_buckets.contains(current_bucket))
            continue;

        if (need_data)
            return Status::NeedData;
    }

    if (pushed_to_output)
        return Status::PortFull;

    if (has_two_level)
    {
        if (tryPushTwoLevelData())
            return Status::PortFull;

        /// Sanity check. If new bucket was read, we should be able to push it.
        /// This is always false, but we still keep this condition in case the code will be changed.
        if (!all_inputs_finished)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "GroupingAggregatedTransform has read new two-level bucket, but couldn't push it.");
    }
    else
    {
        if (!all_inputs_finished)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "GroupingAggregatedTransform should have read all chunks for single level aggregation, "
                            "but not all of the inputs are finished.");

        if (tryPushSingleLevelData())
            return Status::PortFull;
    }

    /// If we haven't pushed to output, then all data was read. Push overflows if have.
    if (tryPushOverflowData())
        return Status::PortFull;

    output.finish();
    return Status::Finished;
}

void GroupingAggregatedTransform::forgetOutOfOrderBucketsOfInput(size_t input)
{
    for (const auto ooo_bucket : input_out_of_order_buckets[input])
        out_of_order_buckets[ooo_bucket]--;

    input_out_of_order_buckets[input].clear();
}

void GroupingAggregatedTransform::addChunk(Chunk chunk, size_t input)
{
    if (!chunk.hasRows())
        return;

    if (chunk.getChunkInfos().empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Chunk info was not set for chunk in GroupingAggregatedTransform.");

    const size_t arrival = next_arrival;
    ++next_arrival;

    if (auto agg_info = chunk.getChunkInfos().get<AggregatedChunkInfo>())
    {
        Int32 bucket = agg_info->bucket_num;
        bool is_overflows = agg_info->is_overflows;

        if (is_overflows)
            overflow_chunks.emplace_back(InputChunk{input, arrival, std::move(chunk)});
        else if (bucket < 0)
            single_level_chunks.emplace_back(InputChunk{input, arrival, std::move(chunk)});
        else
        {
            chunks_map[bucket].emplace_back(InputChunk{input, arrival, std::move(chunk)});
            has_two_level = true;
            last_bucket_number[input] = bucket;
            forgetOutOfOrderBucketsOfInput(input);
            input_out_of_order_buckets[input] = agg_info->out_of_order_buckets;
            for (const auto ooo_bucket : input_out_of_order_buckets[input])
                out_of_order_buckets[ooo_bucket]++;
        }
    }
    else if (chunk.getChunkInfos().get<ChunkInfoWithAllocatedBytes>())
    {
        single_level_chunks.emplace_back(InputChunk{input, arrival, std::move(chunk)});
    }
    else
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Chunk should have AggregatedChunkInfo/ChunkInfoWithAllocatedBytes in GroupingAggregatedTransform.");
    }
}

void GroupingAggregatedTransform::work()
{
    /// Convert single level data to two level.
    if (!single_level_chunks.empty())
    {
        auto & src = single_level_chunks.back();
        const size_t input = src.input;
        const size_t arrival = src.arrival;
        auto rows = src.chunk.getNumRows();
        auto columns = src.chunk.detachColumns();
        single_level_chunks.pop_back();
        auto split_chunks = params->aggregator.convertBlockToTwoLevel(columns, rows);

        for (auto & agg_chunk : split_chunks)
        {
            if (agg_chunk.chunk.empty())
                continue;

            Int32 bucket = agg_chunk.bucket_num;
            auto chunk_info = std::make_shared<AggregatedChunkInfo>();
            chunk_info->bucket_num = bucket;

            agg_chunk.chunk.getChunkInfos().add(std::move(chunk_info));

            chunks_map[bucket].emplace_back(InputChunk{input, arrival, std::move(agg_chunk.chunk)});
        }
    }
}


MergingAggregatedBucketTransform::MergingAggregatedBucketTransform(
    AggregatingTransformParamsPtr params_,
    bool output_is_sorted_by_bucket,
    const PositionalSortDescription & required_sort_description_,
    RuntimeDataflowStatisticsCacheUpdaterPtr dataflow_cache_updater_)
    : ISimpleTransform({}, params_->getHeader(), false)
    , params(std::move(params_))
    , set_aggregated_chunk_info(output_is_sorted_by_bucket || params->resultNeedsAggregatedChunkInfo())
    , required_sort_description(required_sort_description_)
    , dataflow_cache_updater(std::move(dataflow_cache_updater_))
{
    setInputNotNeededAfterRead(true);
}

void MergingAggregatedBucketTransform::transform(Chunk & chunk)
{
    auto chunks_to_merge = chunk.getChunkInfos().get<ChunksToMerge>();
    if (!chunks_to_merge)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MergingAggregatedSimpleTransform chunk must have ChunkInfo with type ChunksToMerge.");

    Aggregator::AggregatedChunks chunks_list;
    for (auto & cur_chunk : *chunks_to_merge->chunks)
    {
        if (cur_chunk.getChunkInfos().empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Chunk info was not set for chunk in MergingAggregatedBucketTransform.");

        if (auto agg_info = cur_chunk.getChunkInfos().get<AggregatedChunkInfo>())
        {
            auto num_rows = cur_chunk.getNumRows();
            chunks_list.emplace_back(
                Chunk(cur_chunk.detachColumns(), num_rows),
                agg_info->bucket_num,
                agg_info->is_overflows);
        }
        else if (cur_chunk.getChunkInfos().get<ChunkInfoWithAllocatedBytes>())
        {
            auto num_rows = cur_chunk.getNumRows();
            chunks_list.emplace_back(Chunk(cur_chunk.detachColumns(), num_rows));
        }
        else
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Chunk should have AggregatedChunkInfo/ChunkInfoWithAllocatedBytes in MergingAggregatedBucketTransform.");
        }
    }

    if (set_aggregated_chunk_info)
    {
        auto res_info = std::make_shared<AggregatedChunkInfo>();
        res_info->is_overflows = chunks_to_merge->is_overflows;
        res_info->bucket_num = chunks_to_merge->bucket_num;
        res_info->chunk_num = chunks_to_merge->chunk_num;
        res_info->out_of_order_buckets = chunks_to_merge->out_of_order_buckets;
        chunk.getChunkInfos().add(std::move(res_info));
    }

    auto agg_chunk = params->aggregator.mergeBlocks(chunks_list, params->final, is_cancelled, dataflow_cache_updater);

    if (!required_sort_description.empty() && agg_chunk.chunk)
    {
        auto header = params->getHeader();
        auto block = header.cloneWithColumns(agg_chunk.chunk.detachColumns());
        sortBlock(block, required_sort_description);
        agg_chunk.chunk = Chunk(block.getColumns(), block.rows());
    }

    size_t num_rows = agg_chunk.chunk.getNumRows();
    chunk.setColumns(agg_chunk.chunk.detachColumns(), num_rows);
}


SortingAggregatedTransform::SortingAggregatedTransform(size_t num_inputs_, AggregatingTransformParamsPtr params_)
    : IProcessor(InputPorts(num_inputs_, params_->getHeader()), {params_->getHeader()})
    , num_inputs(num_inputs_)
    , params(std::move(params_))
    , last_bucket_number(num_inputs, std::numeric_limits<Int32>::min())
    , is_input_finished(num_inputs, false)
    , input_out_of_order_buckets(num_inputs)
{
}

VectorWithMemoryTracking<Int32> SortingAggregatedTransform::getDelayedBucketsBefore(Int32 bucket) const
{
    /// This transform never delays a bucket on its own: it always pushes the smallest bucket it has.
    /// Hence a bucket with a smaller id can be pushed after `bucket` only if it hasn't arrived yet,
    /// and in that case the input which will deliver it has already reported it as delayed.
    SetWithMemoryTracking<Int32> delayed;

    for (const auto & buckets_of_input : input_out_of_order_buckets)
        for (const auto delayed_bucket : buckets_of_input)
            if (delayed_bucket < bucket && !pushed_buckets.contains(delayed_bucket))
                delayed.insert(delayed_bucket);

    return {delayed.begin(), delayed.end()};
}

bool SortingAggregatedTransform::tryPushChunk()
{
    auto & output = outputs.front();

    if (chunks.empty())
        return false;

    /// Chunk with min current bucket.
    auto it = chunks.begin();
    auto cur_bucket = it->first;

    /// Check that can push it
    for (size_t input = 0; input < num_inputs; ++input)
        if (!is_input_finished[input] && last_bucket_number[input] < cur_bucket)
            return false;

    it->second.getChunkInfos().get<AggregatedChunkInfo>()->out_of_order_buckets = getDelayedBucketsBefore(cur_bucket);
    pushed_buckets.insert(cur_bucket);

    output.push(std::move(it->second));
    chunks.erase(it);
    return true;
}

void SortingAggregatedTransform::addChunk(Chunk chunk, size_t from_input)
{
    auto agg_info = chunk.getChunkInfos().get<AggregatedChunkInfo>();
    if (!agg_info)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Chunk should have AggregatedChunkInfo in SortingAggregatedTransform.");

    Int32 bucket = agg_info->bucket_num;
    bool is_overflows = agg_info->is_overflows;

    if (is_overflows)
        overflow_chunk = std::move(chunk);
    else
    {
        if (chunks[bucket])
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "SortingAggregatedTransform already got bucket with number {}", bucket);
        }

        input_out_of_order_buckets[from_input] = agg_info->out_of_order_buckets;
        chunks[bucket] = std::move(chunk);
        last_bucket_number[from_input] = bucket;
    }
}

IProcessor::Status SortingAggregatedTransform::prepare()
{
    /// Check can output.
    auto & output = outputs.front();

    if (output.isFinished())
    {
        for (auto & input : inputs)
            input.close();

        chunks.clear();
        last_bucket_number.clear();
        return Status::Finished;
    }

    /// Check can push (to avoid data caching).
    if (!output.canPush())
    {
        for (auto & input : inputs)
            input.setNotNeeded();

        return Status::PortFull;
    }

    /// Push if have min version.
    bool pushed_to_output = tryPushChunk();

    bool need_data = false;
    bool all_finished = true;

    /// Try read anything.
    auto in = inputs.begin();
    for (size_t input_num = 0; input_num < num_inputs; ++input_num, ++in)
    {
        if (in->isFinished())
        {
            is_input_finished[input_num] = true;
            /// The buckets delayed by this input cannot arrive anymore.
            input_out_of_order_buckets[input_num].clear();
            continue;
        }

        /// We want to keep not more than `num_inputs` buckets in memory (and there will be only a single chunk with the given `bucket_id`).
        const bool bucket_from_this_input_still_in_memory = chunks.contains(last_bucket_number[input_num]);
        if (bucket_from_this_input_still_in_memory)
        {
            all_finished = false;
            continue;
        }

        in->setNeeded();

        if (!in->hasData())
        {
            need_data = true;
            all_finished = false;
            continue;
        }

        auto chunk = in->pull();
        addChunk(std::move(chunk), input_num);

        if (in->isFinished())
        {
            is_input_finished[input_num] = true;
            /// The buckets delayed by this input cannot arrive anymore.
            input_out_of_order_buckets[input_num].clear();
        }
        else
        {
            /// If chunk was pulled, then we need data from this port.
            need_data = true;
            all_finished = false;
        }
    }

    if (pushed_to_output)
        return Status::PortFull;

    if (tryPushChunk())
        return Status::PortFull;

    if (need_data)
        return Status::NeedData;

    if (!all_finished)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "SortingAggregatedTransform has read bucket, but couldn't push it.");

    if (overflow_chunk)
    {
        output.push(std::move(overflow_chunk));
        return Status::PortFull;
    }

    output.finish();
    return Status::Finished;
}


void addMergingAggregatedMemoryEfficientTransform(
    Pipe & pipe, AggregatingTransformParamsPtr params, size_t num_merging_processors, bool should_produce_results_in_order_of_bucket_number)
{
    pipe.addTransform(std::make_shared<GroupingAggregatedTransform>(pipe.getHeader(), pipe.numOutputPorts(), params));

    if (num_merging_processors <= 1)
    {
        /// --> GroupingAggregated --> MergingAggregatedBucket -->
        pipe.addTransform(std::make_shared<MergingAggregatedBucketTransform>(params, /*output_is_sorted_by_bucket=*/ false));
        return;
    }

    /// -->                                        --> MergingAggregatedBucket -->
    /// --> GroupingAggregated --> ResizeProcessor --> MergingAggregatedBucket --> SortingAggregated -->
    /// -->                                        --> MergingAggregatedBucket -->

    pipe.resize(num_merging_processors);

    pipe.addSimpleTransform([&](const SharedHeader &)
    {
        return std::make_shared<MergingAggregatedBucketTransform>(params, should_produce_results_in_order_of_bucket_number);
    });

    if (should_produce_results_in_order_of_bucket_number)
        pipe.addTransform(std::make_shared<SortingAggregatedTransform>(num_merging_processors, params));
}

}
