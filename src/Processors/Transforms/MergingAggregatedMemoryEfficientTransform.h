#pragma once

#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/SortDescription.h>
#include <Interpreters/Aggregator.h>
#include <Processors/Chunk.h>
#include <Processors/IProcessor.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/ResizeProcessor.h>
#include <Processors/Transforms/AggregatingTransform.h>
#include <Common/HashTable/HashSet.h>

#include <unordered_map>
#include <unordered_set>

namespace DB
{

/** Pre-aggregates data from ports, holding in RAM only one or more (up to merging_threads) blocks from each source.
  * This saves RAM in case of using two-level aggregation, where in each source there will be up to 256 blocks with parts of the result.
  *
  * Aggregate functions in blocks should not be finalized so that their states can be combined.
  *
  * Used to solve two tasks:
  *
  * 1. External aggregation with data flush to disk.
  * Partially aggregated data (previously divided into 256 buckets) is flushed to some number of files on the disk.
  * We need to read them and merge them by buckets - keeping only a few buckets from each file in RAM simultaneously.
  *
  * 2. Merge aggregation results for distributed query processing.
  * Partially aggregated data arrives from different servers, which can be split down or not, into 256 buckets,
  *  and these buckets are passed to us by the network from each server in sequence, one by one.
  * You should also read and merge by the buckets.
  *
  * The essence of the work:
  *
  * There are a number of sources. They give out blocks with partially aggregated data.
  * Each source can return one of the following block sequences:
  * 1. "unsplitted" block with bucket_num = -1;
  * 2. "split" (two_level) blocks with bucket_num from 0 to 255;
  * In both cases, there may also be a block of "overflows" with bucket_num = -1 and is_overflows = true;
  *
  * We start from the convention that split blocks are always passed in the order of bucket_num.
  * That is, if a < b, then the bucket_num = a block goes before bucket_num = b.
  * This is needed for a memory-efficient merge
  * - so that you do not need to read the blocks up front, but go all the way up by bucket_num.
  * Note, that sometimes we slightly violate this convention for performance reasons, see the comment around `input_out_of_order_buckets` below.
  *
  * In this case, not all bucket_num from the range of 0..255 can be present.
  * The overflow block can be presented in any order relative to other blocks (but it can be only one).
  *
  * It is necessary to combine these sequences of blocks and return the result as a sequence with the same properties.
  * That is, at the output, if there are "split" blocks in the sequence, then they should go in the order of bucket_num.
  *
  * The merge can be performed using several (merging_threads) threads.
  * For this, receiving of a set of blocks for the next bucket_num should be done sequentially,
  *  and then, when we have several received sets, they can be merged in parallel.
  *
  * When you receive next blocks from different sources,
  *  data from sources can also be read in several threads (reading_threads)
  *  for optimal performance in the presence of a fast network or disks (from where these blocks are read).
  */

/// Has several inputs and single output.
/// Read from inputs chunks with partially aggregated data, group them by bucket number
///  and write data from single bucket as single chunk.
class GroupingAggregatedTransform final : public IProcessor
{
public:
    GroupingAggregatedTransform(const Block & header_, size_t num_inputs_, AggregatingTransformParamsPtr params_);
    String getName() const override { return "GroupingAggregatedTransform"; }

protected:
    Status prepare(const UpdatedInputPorts & updated_input_ports, const UpdatedOutputPorts &) override;
    void work() override;

private:
    size_t num_inputs;
    AggregatingTransformParamsPtr params;

    VectorWithMemoryTracking<Int32> last_bucket_number; /// Last bucket read from each input.

    /// See `ConvertingAggregatedToChunksTransform` to learn about sending buckets out of order.
    VectorWithMemoryTracking<VectorWithMemoryTracking<Int32>> input_out_of_order_buckets; /// Out of order bucket ids for each input.
    UnorderedMapWithMemoryTracking<Int32, size_t> out_of_order_buckets; /// Mapping bucket_id -> number of inputs delayed that bucket.

    struct InputChunk
    {
        size_t input;
        size_t arrival;
        Chunk chunk;
    };
    using InputChunks = VectorWithMemoryTracking<InputChunk>;

    /// The chunks of a bucket go out in the order of their inputs, and of arrival within an input: the parts one producer
    /// writes to disk are its inputs in order, so each key's states merge in the order of its rows.
    using ChunksMap = MapWithMemoryTracking<Int32, InputChunks>;
    ChunksMap chunks_map; /// bucket -> chunks
    InputChunks overflow_chunks;
    InputChunks single_level_chunks;
    size_t next_arrival = 0;
    Int32 current_bucket = 0; /// Currently processing bucket.
    Int32 next_bucket_to_push = 0; /// Always <= current_bucket.
    bool has_two_level = false;

    bool all_inputs_finished = false;
    bool initialized_index_to_input = false;
    VectorWithMemoryTracking<InputPorts::iterator> index_to_input;
    UnorderedMapWithMemoryTracking<const InputPort *, uint64_t> input_port_to_index;
    HashSet<uint64_t> wait_input_ports_numbers;

    /// Ids of the buckets already pushed, to check that none of them is pushed twice.
    UnorderedSetWithMemoryTracking<Int32> pushed_buckets;

    /// Add chunk read from input to chunks_map, overflow_chunks or single_level_chunks according to it's chunk info.
    void addChunk(Chunk chunk, size_t input);
    /// Drop the out of order buckets reported by an input which has finished, they cannot arrive anymore.
    void forgetOutOfOrderBucketsOfInput(size_t input);
    /// Ids of the buckets smaller than `bucket` which still can be pushed after it.
    VectorWithMemoryTracking<Int32> getDelayedBucketsBefore(Int32 bucket) const;
    /// Whether no input which can still send something is at `bucket` or before it.
    bool everyLiveInputIsPastBucket(Int32 bucket);
    /// The next bucket of `chunks_map` which can be pushed because no input can send more of it, or `end` if there is none.
    ChunksMap::iterator findCompleteBucket();
    /// Push chunks if all inputs has single level.
    bool tryPushSingleLevelData();
    /// Push chunks from ready bucket if has one.
    bool tryPushTwoLevelData();
    /// Push overflow chunks if has any.
    bool tryPushOverflowData();
    /// Push chunks from bucket to output port.
    void pushData(Chunks chunks, Int32 bucket, bool is_overflows);
    /// Sort by (input, arrival) and move the chunks out.
    static Chunks takeInInputOrder(InputChunks & chunks);
};

/// Merge aggregated data from single bucket.
class MergingAggregatedBucketTransform final : public ISimpleTransform
{
public:
    /// `output_is_sorted_by_bucket`: the next processor puts the merged buckets in order, so it needs their
    /// `AggregatedChunkInfo` also when the aggregation is final.
    MergingAggregatedBucketTransform(
        AggregatingTransformParamsPtr params,
        bool output_is_sorted_by_bucket,
        const PositionalSortDescription & required_sort_description_ = {},
        RuntimeDataflowStatisticsCacheUpdaterPtr dataflow_cache_updater_ = nullptr);
    String getName() const override { return "MergingAggregatedBucketTransform"; }

protected:
    void transform(Chunk & chunk) override;

private:
    AggregatingTransformParamsPtr params;
    const bool set_aggregated_chunk_info;
    const PositionalSortDescription required_sort_description;
    RuntimeDataflowStatisticsCacheUpdaterPtr dataflow_cache_updater;
};

/// Has several inputs and single output.
/// Read from inputs merged bucket with aggregated data, sort them by bucket number and write to output.
/// Presumption: inputs return chunks with increasing bucket number (except for the buckets reported as delayed,
/// see `input_out_of_order_buckets`), there is at most one chunk per bucket.
class SortingAggregatedTransform final : public IProcessor
{
public:
    SortingAggregatedTransform(size_t num_inputs, AggregatingTransformParamsPtr params);
    String getName() const override { return "SortingAggregatedTransform"; }
    Status prepare() override;

private:
    size_t num_inputs;
    AggregatingTransformParamsPtr params;
    VectorWithMemoryTracking<Int32> last_bucket_number;
    VectorWithMemoryTracking<bool> is_input_finished;
    MapWithMemoryTracking<Int32, Chunk> chunks;
    Chunk overflow_chunk;

    /// Out of order buckets reported by the last chunk read from each input.
    /// They are used to re-calculate the same information for the chunks we push, because this transform
    /// can also produce buckets out of order (it just cannot delay a bucket which was not delayed by an input).
    VectorWithMemoryTracking<VectorWithMemoryTracking<Int32>> input_out_of_order_buckets;
    UnorderedSetWithMemoryTracking<Int32> pushed_buckets;

    /// Ids of the buckets smaller than `bucket` which still can be pushed after it.
    VectorWithMemoryTracking<Int32> getDelayedBucketsBefore(Int32 bucket) const;

    bool tryPushChunk();
    void addChunk(Chunk chunk, size_t from_input);
};

struct ChunksToMerge : public ChunkInfoCloneable<ChunksToMerge>
{
    std::shared_ptr<Chunks> chunks;
    Int32 bucket_num = -1;
    bool is_overflows = false;
    UInt64 chunk_num = 0; // chunk number in order of generation, used during memory bound merging to restore chunks order
    VectorWithMemoryTracking<Int32> out_of_order_buckets; // buckets with smaller id-s which still can be pushed after this one
};

class Pipe;

/// Adds processors to pipe which performs memory efficient merging of partially aggregated data from several sources.
void addMergingAggregatedMemoryEfficientTransform(
    Pipe & pipe,
    AggregatingTransformParamsPtr params,
    size_t num_merging_processors,
    bool should_produce_results_in_order_of_bucket_number);
}

