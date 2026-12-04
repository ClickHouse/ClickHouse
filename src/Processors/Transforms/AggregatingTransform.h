#pragma once
#include <array>
#include <mutex>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <optional>
#include <Compression/CompressedReadBuffer.h>
#include <IO/ReadBufferFromFile.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/Cache/PartialAggregateCache.h>
#include <Processors/Chunk.h>
#include <Processors/IAccumulatingTransform.h>
#include <Processors/SpillableAdapter.h>
#include <Processors/RowsBeforeStepCounter.h>
#include <Common/CurrentMetrics.h>
#include <Common/Stopwatch.h>
#include <Common/scope_guard_safe.h>
#include <Common/setThreadName.h>

#include <Parsers/IASTHash.h>

#include <unordered_map>
#include <unordered_set>


namespace DB
{

class AdaptiveSessionSpillable;

class AggregatedChunkInfo final : public ChunkInfoCloneable<AggregatedChunkInfo>
{
public:
    bool is_overflows = false;
    Int32 bucket_num = -1;
    UInt64 chunk_num = 0; // chunk number in order of generation, used during memory bound merging to restore chunks order
    VectorWithMemoryTracking<Int32> out_of_order_buckets; // out of order buckets for two level aggregation
};

using AggregatorList = ListWithMemoryTracking<Aggregator>;
using AggregatorListPtr = std::shared_ptr<AggregatorList>;

class RuntimeDataflowStatisticsCacheUpdater;
using RuntimeDataflowStatisticsCacheUpdaterPtr = std::shared_ptr<RuntimeDataflowStatisticsCacheUpdater>;

struct AggregatingTransformParams
{
    Aggregator::Params params;

    /// Each params holds a list of aggregators which are used in query. It's needed because we need
    /// to use a pointer of aggregator to proper destroy complex aggregation states on exception
    /// (See comments in AggregatedDataVariants). However, this pointer might not be valid because
    /// we can have two different aggregators at the same time due to mixed pipeline of aggregate
    /// projections, and one of them might gets destroyed before used.
    AggregatorListPtr aggregator_list_ptr;
    Aggregator & aggregator;
    bool final;
    Block header;

    AggregatingTransformParams(SharedHeader header_, const Aggregator::Params & params_, bool final_)
        : params(params_)
        , aggregator_list_ptr(std::make_shared<AggregatorList>())
        , aggregator(*aggregator_list_ptr->emplace(aggregator_list_ptr->end(), *header_, params))
        , final(final_)
        , header(*header_)
    {
    }

    AggregatingTransformParams(
        const Block & header_, const Aggregator::Params & params_, const AggregatorListPtr & aggregator_list_ptr_, bool final_)
        : params(params_)
        , aggregator_list_ptr(aggregator_list_ptr_)
        , aggregator(*aggregator_list_ptr->emplace(aggregator_list_ptr->end(), header_, params))
        , final(final_)
        , header(header_)
    {
    }

    [[nodiscard]] Block getHeader() const { return params.getHeader(header, final); }

    [[nodiscard]] Block getCustomHeader(bool final_) const { return params.getHeader(header, final_); }

    /// Per-part partial aggregate cache (MergeTree, use_partial_aggregate_cache).
    std::shared_ptr<PartialAggregateCache> partial_aggregate_cache;
    std::optional<IASTHash> partial_aggregate_query_hash;

    /// Parts for which execution-time `PartialAggregateCache::get` already ran in this query step (hit or miss).
    /// Shared by all `AggregatingTransform` instances created from this params object.
    std::mutex partial_aggregate_cache_lookup_done_mutex;
    UnorderedSetWithMemoryTracking<PartialAggregateCache::Key, PartialAggregateCache::KeyHasher> partial_aggregate_cache_lookup_done;
};

struct ManyAggregatedData
{
    /// Shared state of the kept-keys cutoff (`Aggregator::Params::shared_kept_keys_for_overflow_any`).
    ///
    /// The streams aggregate completely normally until the first stream exceeds
    /// `max_rows_to_group_by` (`checkLimits` sets its `no_more_keys` in `ANY` mode). That stream
    /// publishes a `seed` block of exactly `max_rows_to_group_by` of its keys with empty aggregate
    /// states and sets `frozen`. Every stream then rebuilds its `AggregatedDataVariants` to exactly
    /// the kept key set — before consuming its next chunk, or at merge preparation for the streams
    /// that had already finished — keeping the states it accumulated for the kept keys and dropping
    /// the rest, and continues on the regular `no_more_keys` path against the rebuilt table.
    ///
    /// The merged values of the kept keys are exact: every row consumed before the stream applied
    /// the cutoff was aggregated normally, and every later row of a kept key finds the key in the
    /// rebuilt table. Rows of the dropped keys are irrelevant — the keys are absent from every
    /// rebuilt table, so they never reach the merged result (an unspecified subset of the groups
    /// is a valid result for the LIMIT-without-ORDER-BY queries this serves).
    struct SharedKeptKeys
    {
        std::mutex mutex;
        std::atomic<bool> frozen{false};
        /// Kept keys + empty aggregate states in the mergeable block layout.
        /// Written once under `mutex`; immutable after `frozen` is set (readers synchronize
        /// with an acquire load of `frozen`). Shared with every rebuilt
        /// `AggregatedDataVariants::kept_keys_seed`, which the `Aggregator` re-seeds from after
        /// an external-aggregation spill.
        ConstBlockPtr seed;
        /// Per-variant: the variant was rebuilt to the kept key set. Written only by the variant's
        /// owning stream during consumption; read by the last finishing stream in `initGenerate`,
        /// synchronized via `num_finished`.
        VectorWithMemoryTracking<char> applied;
    };

    ManyAggregatedDataVariants variants;
    std::atomic<UInt32> num_finished = 0;
    std::shared_ptr<SharedKeptKeys> shared_kept_keys;

    /// The number of producers that have to reach the finish barrier in
    /// `AggregatingTransform::initGenerate`, fixed at construction time.
    const size_t num_producers;

    /// Set when the adaptive aggregation is enabled for this aggregation (see
    /// `AdaptiveAggregationSession`); shared by all the participating transforms.
    AdaptiveAggregationSessionPtr adaptive_session;
    /// The spillable component of the staged records the finished producers handed over to `adaptive_session`, created
    /// with the first producer and registered by every producer (see `AdaptiveSessionSpillable`).
    std::shared_ptr<AdaptiveSessionSpillable> adaptive_spillable;

    explicit ManyAggregatedData(size_t num_threads = 0) : variants(num_threads), num_producers(num_threads)
    {
        for (auto & elem : variants)
            elem = std::make_shared<AggregatedDataVariants>();
    }

    void enableSharedKeptKeys()
    {
        shared_kept_keys = std::make_shared<SharedKeptKeys>();
        shared_kept_keys->applied.resize(variants.size(), 0);
    }

    ~ManyAggregatedData();
};

using AggregatingTransformParamsPtr = std::shared_ptr<AggregatingTransformParams>;
using ManyAggregatedDataPtr = std::shared_ptr<ManyAggregatedData>;

/** Aggregates the stream of blocks using the specified key columns and aggregate functions.
  * Columns with aggregate functions adds to the end of the block.
  * If final = false, the aggregate functions are not finalized, that is, they are not replaced by their value, but contain an intermediate state of calculations.
  * This is necessary so that aggregation can continue (for example, by combining streams of partially aggregated data).
  *
  * For every separate stream of data separate AggregatingTransform is created.
  * Every AggregatingTransform reads data from the first port till is is not run out, or max_rows_to_group_by reached.
  * When the last AggregatingTransform finish reading, the result of aggregation is needed to be merged together.
  * This task is performed by ConvertingAggregatedToChunksTransform.
  * Last AggregatingTransform expands pipeline and adds second input port, which reads from ConvertingAggregated.
  *
  * Aggregation data is passed by ManyAggregatedData structure, which is shared between all aggregating transforms.
  * At aggregation step, every transform uses it's own AggregatedDataVariants structure.
  * At merging step, all structures pass to ConvertingAggregatedToChunksTransform.
  */
class AggregatingTransform final : public IProcessor
{
public:
    AggregatingTransform(SharedHeader header, AggregatingTransformParamsPtr params_, RuntimeDataflowStatisticsCacheUpdaterPtr updater_, size_t output_streams_ = 1);

    /// For Parallel aggregating.
    AggregatingTransform(
        SharedHeader header,
        AggregatingTransformParamsPtr params_,
        ManyAggregatedDataPtr many_data,
        size_t current_variant,
        size_t max_threads,
        size_t temporary_data_merge_threads,
        bool should_produce_results_in_order_of_bucket_number_ = true,
        bool skip_merging_ = false,
        RuntimeDataflowStatisticsCacheUpdaterPtr updater_ = nullptr,
        size_t output_streams_ = 1);

    ~AggregatingTransform() override;

    const Aggregator & getAggregator() const { return params->aggregator; }

    String getName() const override { return "AggregatingTransform"; }
    Status prepare() override;
    void work() override;
    void updatePipeline(PipelineUpdate & update) override;
    void setRowsBeforeAggregationCounter(RowsBeforeStepCounterPtr counter) override { rows_before_aggregation.swap(counter); }

    std::span<ISpillable * const> getSpillables() override { return {spillables.data(), adaptive_spillable ? 2uz : 1uz}; }
    ProcessorMemoryStats getMemoryStats() const;
    size_t spill(size_t at_least_bytes);
    const TemporaryDataOnDiskScope * getSpillScope() const { return params->aggregator.getSpillScope(); }

protected:
    void consume(Chunk chunk);

private:
    SpillableAdapter<AggregatingTransform> spillable{*this};
    /// The transform's own component, preceded by the adaptive session's when the transform is an adaptive producer.
    std::array<ISpillable *, 2> spillables{&spillable, nullptr};

    size_t getGeneratingStepGroup() const;

    /// Rebuilds `variants` to the shared kept key set (see ManyAggregatedData::SharedKeptKeys).
    /// With `may_freeze` (this stream has just exceeded `max_rows_to_group_by`), publishes the
    /// kept key set first unless another stream has already frozen it.
    void applySharedKeptKeysCutoff(bool may_freeze);

    /// On the branches that do not share one kept key set (`skip_merging`, a single stream, the
    /// sharded aggregation) every stream caps itself, so its table already holds nothing but its
    /// own kept keys. Capture them as the stream's seed so that external aggregation stays
    /// available under the cutoff (see `Aggregator::spillAllowedUnderKeptKeysCutoff`).
    void capturePerStreamKeptKeysSeed();

    /// To read the data that was flushed into the temporary data file.
    Processors processors;

    AggregatingTransformParamsPtr params;
    LoggerPtr log = getLogger("AggregatingTransform");

    ColumnRawPtrs key_columns;
    Aggregator::AggregateColumns aggregate_columns;

    /** Used if there is a limit on the maximum number of rows in the aggregation,
     *   and if group_by_overflow_mode == ANY.
     *  In this case, new keys are not added to the set, but aggregation is performed only by
     *   keys that have already managed to get into the set.
     */
    bool no_more_keys = false;

    ManyAggregatedDataPtr many_data;
    AggregatedDataVariants & variants;
    /// Index of `variants` in `many_data->variants` (for `SharedKeptKeys::applied`).
    size_t variant_index = 0;

    /// Per-transform context of the adaptive aggregation, created when the shared state exists
    /// on `many_data`. Held by pointer: the producer's definition stays out of this widely
    /// included header (see `AdaptiveAggregationImpl.h`).
    std::unique_ptr<AdaptiveAggregationProducer> adaptive_context;
    /// Held past the reset of `many_data` at the finish of this producer: the executor keeps the registration of the
    /// component until this transform finishes.
    std::shared_ptr<AdaptiveSessionSpillable> adaptive_spillable;
    /// The merge threads of the step: the most that an in-memory merge takes (see `initGenerate`).
    size_t max_threads = 1;
    size_t temporary_data_merge_threads = 1;
    bool should_produce_results_in_order_of_bucket_number = true;
    /// If we aggregate partitioned data merging is not needed.
    bool skip_merging = false;

    /// TODO: calculate time only for aggregation.
    Stopwatch watch;

    UInt64 src_rows = 0;
    UInt64 src_bytes = 0;

    std::atomic_flag is_generate_initialized;
    bool is_consume_finished = false;
    bool is_pipeline_created = false;

    Chunk current_chunk;
    bool read_current_chunk = false;

    bool is_consume_started = false;

    RowsBeforeStepCounterPtr rows_before_aggregation;

    ListWithMemoryTracking<TemporaryBlockStreamHolder> tmp_files;

    RuntimeDataflowStatisticsCacheUpdaterPtr updater;

    /// Part keys already merged (plan-time hits via `PartialAggregatePlanHitInfo` or execution-time `PartialAggregateCache::get` hits).
    UnorderedSetWithMemoryTracking<PartialAggregateCache::Key, PartialAggregateCache::KeyHasher> partial_aggregate_cache_parts_served;

    /// Per-part incremental aggregation on execution-time cache miss; `flushPartialAggregateMissBuffers` then `put` and merges into main variants.
    struct PartialAggregateMissBuffer
    {
        std::unique_ptr<Aggregator> local_aggregator;
        AggregatedDataVariants local_variants;
        bool local_no_more_keys = false;
    };
    UnorderedMapWithMemoryTracking<PartialAggregateCache::Key, PartialAggregateMissBuffer, PartialAggregateCache::KeyHasher> partial_aggregate_miss_buffers;
    /// Keys flushed early before end-of-part; never `put` to cache to avoid storing incomplete per-part states.
    UnorderedSetWithMemoryTracking<PartialAggregateCache::Key, PartialAggregateCache::KeyHasher> partial_aggregate_skip_cache_put_keys;
    /// Input bytes accumulated across parts in `partial_aggregate_miss_buffers` (for early flush).
    size_t partial_aggregate_miss_buffered_input_bytes = 0;

    void tryFlushPartialAggregateMissBuffersIfNeeded();
    void flushPartialAggregateMissBuffers(bool allow_cache_put);

    /// How many streams `AggregatingStep` spreads this transform's output over; 1 when it doesn't.
    size_t output_streams = 1;

    void initGenerate();
};

Chunk convertToChunk(const Block & block);

}
