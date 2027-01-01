#pragma once
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <condition_variable>
#include <mutex>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ListWithMemoryTracking.h>
#include <optional>
#include <span>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <Compression/CompressedReadBuffer.h>
#include <IO/ReadBufferFromFile.h>
#include <Interpreters/Aggregator.h>
#include <Processors/Chunk.h>
#include <Processors/IAccumulatingTransform.h>
#include <Processors/SpillableAdapter.h>
#include <Processors/RowsBeforeStepCounter.h>
#include <Common/Stopwatch.h>
#include <Common/scope_guard_safe.h>
#include <Common/setThreadName.h>

#include <Processors/QueryPlan/AggregatingStep.h>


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

    AggregatingTransformParams(SharedHeader header_, const Aggregator::Params & params_, bool final_)
        : params(params_)
        , aggregator_list_ptr(std::make_shared<AggregatorList>())
        , aggregator(*aggregator_list_ptr->emplace(aggregator_list_ptr->end(), *header_, params))
        , final(final_)
    {
    }

    AggregatingTransformParams(
        const Block & header_, const Aggregator::Params & params_, const AggregatorListPtr & aggregator_list_ptr_, bool final_)
        : params(params_)
        , aggregator_list_ptr(aggregator_list_ptr_)
        , aggregator(*aggregator_list_ptr->emplace(aggregator_list_ptr->end(), header_, params))
        , final(final_)
    {
    }

    [[nodiscard]] Block getHeader() const { return params.getHeader(final); }

    [[nodiscard]] Block getCustomHeader(bool final_) const { return params.getHeader(final_); }

    /// Only a merge of aggregation states needs `AggregatedChunkInfo`, so the chunks that leave a final aggregation do
    /// not have it, and later steps can combine them like any other rows. With an overflow row every chunk keeps the
    /// info, because `TotalsHavingTransform` requires it.
    [[nodiscard]] bool resultNeedsAggregatedChunkInfo() const { return !final || params.overflow_row; }
};

struct ManyAggregatedData
{
    /// Throttle between input chunks, never while a producer owns a shard. The limit is a
    /// high-water mark: producers may overshoot it by the chunks they are already processing.
    struct DictionaryAggregationBackpressure : std::enable_shared_from_this<DictionaryAggregationBackpressure>
    {
        struct DictionaryRetention
        {
            explicit DictionaryRetention(std::shared_ptr<DictionaryAggregationBackpressure> backpressure_)
                : backpressure(std::move(backpressure_))
            {
            }
            ~DictionaryRetention();
            DictionaryRetention(const DictionaryRetention &) = delete;
            DictionaryRetention & operator=(const DictionaryRetention &) = delete;

            std::shared_ptr<DictionaryAggregationBackpressure> backpressure;
            Columns dictionaries;
        };

        DictionaryAggregationBackpressure();

        std::shared_ptr<DictionaryRetention> retainDictionaries(std::span<const Columns> blocks, const IColumn * grouping_dictionary);
        static size_t getBlockBytes(const Columns & columns);
        void add(size_t bytes)
        {
            outstanding_bytes.fetch_add(bytes, std::memory_order_relaxed);
        }
        void release(size_t bytes);
        bool wait();
        void cancel();

    private:
        void releaseDictionaries(Columns & dictionaries);
        struct DictionaryUsage
        {
            size_t references = 0;
            size_t bytes = 0;
        };
        UnorderedMapWithMemoryTracking<const IColumn *, DictionaryUsage> dictionary_usage;

        /// Upper bound; `wait` also accounts for the query memory limit and current headroom.
        size_t high_watermark = 256 << 20;
        std::atomic<size_t> outstanding_bytes = 0;
        std::atomic<size_t> num_waiters = 0;
        std::atomic<bool> cancelled = false;
        std::mutex mutex;
        std::condition_variable cv;
    };

    struct DictionaryAggregationBlock
    {
        /// Shared by every fragment of one input chunk. Destroy columns before releasing its dictionaries.
        std::shared_ptr<DictionaryAggregationBackpressure::DictionaryRetention> retained_dictionaries;
        Columns columns;
        size_t rows = 0;
    };

    struct DictionaryAggregationShard;

    struct DictionaryAggregationLease
    {
        AggregatedDataVariantsPtr variants;
        DictionaryAggregationShard * shard = nullptr;
        VectorWithMemoryTracking<DictionaryAggregationBlock> blocks;
        size_t bytes = 0;

        explicit operator bool() const { return shard != nullptr; }
    };

    struct DictionaryAggregationShard
    {
        AggregatedDataVariantsPtr variants;
        /// Protects the queue and ownership flag, not aggregation itself. While `is_processing`
        /// is set, exactly one producer owns `variants` and drains everything queued here.
        /// The owner does not return from `consume` until the queue is empty, so the existing
        /// producer finish barrier also guarantees that no queued blocks remain.
        std::mutex mutex;
        VectorWithMemoryTracking<DictionaryAggregationBlock> pending_blocks;
        size_t pending_bytes = 0;
        bool is_processing = false;
    };

    struct DictionaryAggregationShards
    {
        DictionaryAggregationShards(
            ColumnPtr dictionary_, size_t max_shards, std::shared_ptr<std::atomic<size_t>> shard_budget_);
        ~DictionaryAggregationShards();

        ColumnPtr dictionary;
        /// Keep the slots stable while producers own leases. New slots are initialized
        /// before publishing a larger `num_shards`; unused slots remain null.
        VectorWithMemoryTracking<std::unique_ptr<DictionaryAggregationShard>> shards;
        std::atomic<size_t> num_shards = 1;
        /// Number of producers retaining this as their current dictionary. Protected by
        /// `dictionary_shards_mutex`; an owner keeps its registration until it drains all leases.
        size_t num_users = 0;

        /// Retain the reservation during retirement, until the tables have been destroyed.
        const std::shared_ptr<std::atomic<size_t>> shard_budget;
    };

    /// Shared state of the kept-keys cutoff (`AggregationSettings::shared_kept_keys_for_overflow_any`).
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
    /// One lazy value-keyed table per producer for results from retired dictionaries.
    /// Keep it separate from the initial local index table so that table can still pre-merge
    /// by index if its dictionary reappears at the end of the input.
    ManyAggregatedDataVariants dictionary_aggregation_results;
    std::atomic<UInt32> num_finished = 0;
    std::shared_ptr<SharedKeptKeys> shared_kept_keys;

    /// The number of producers that have to reach the finish barrier in
    /// `AggregatingTransform::initGenerate`, fixed at construction time.
    /// `variants.size()` cannot be used instead: the last finisher appends dictionary tables
    /// to `variants`, and reading the size of a vector that is concurrently grown is a data race.
    const size_t num_producers;

    /// Set when the adaptive aggregation is enabled for this aggregation (see
    /// `AdaptiveAggregationSession`); shared by all the participating transforms.
    AdaptiveAggregationSessionPtr adaptive_session;
    /// The spillable component of the staged records the finished producers handed over to `adaptive_session`, created
    /// with the first producer and registered by every producer (see `AdaptiveSessionSpillable`).
    std::shared_ptr<AdaptiveSessionSpillable> adaptive_spillable;

    const std::shared_ptr<DictionaryAggregationBackpressure> dictionary_backpressure
        = std::make_shared<DictionaryAggregationBackpressure>();

    explicit ManyAggregatedData(size_t num_threads = 0)
        : variants(num_threads)
        , dictionary_aggregation_results(num_threads)
        , num_producers(num_threads)
        , max_shards_per_dictionary(std::bit_floor(std::max<size_t>(1, std::min(max_dictionary_shards, num_threads))))
        , dictionary_shard_budget(std::make_shared<std::atomic<size_t>>(max_shards_per_dictionary - 1))
    {
        for (auto & elem : variants)
            elem = std::make_shared<AggregatedDataVariants>();
    }

    DictionaryAggregationShards & acquireDictionaryAggregationShards(const ColumnPtr & dictionary);

    /// Drop a producer's registration after it has drained all its leases. The last user
    /// takes exclusive ownership and retires the dictionary outside the registry mutex.
    std::unique_ptr<DictionaryAggregationShards> releaseDictionaryAggregationShards(DictionaryAggregationShards & shards);

    /// Called only after the producer finish barrier or from the destructor.
    void collectDictionaryAggregationVariants();

    DictionaryAggregationLease enqueueDictionaryAggregationBlock(
        DictionaryAggregationShards & shards_for_dictionary,
        size_t shard,
        Columns columns,
        size_t rows,
        size_t bytes,
        std::shared_ptr<DictionaryAggregationBackpressure::DictionaryRetention> retained_dictionaries);

    bool continueDictionaryAggregationShard(DictionaryAggregationLease & lease);

    void releaseDictionaryAggregationShard(DictionaryAggregationLease & lease);

    /// Once shards have been created, their sizes cannot serve as per-producer size hints.
    std::atomic<bool> has_created_dictionary_shards = false;

    void enableSharedKeptKeys()
    {
        shared_kept_keys = std::make_shared<SharedKeptKeys>();
        shared_kept_keys->applied.resize(variants.size(), 0);
    }

    ~ManyAggregatedData();

private:
    static constexpr size_t max_dictionary_shards = 64;
    const size_t max_shards_per_dictionary;
    /// Each dictionary gets one shard. At most `num_producers` dictionaries are registered
    /// or being retired, and extra shards share this budget instead of multiplying by it.
    const std::shared_ptr<std::atomic<size_t>> dictionary_shard_budget;

    std::mutex dictionary_shards_mutex;
    UnorderedMapWithMemoryTracking<const IColumn *, std::unique_ptr<DictionaryAggregationShards>> dictionary_shards;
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
  * At aggregation step, every transform normally uses its own AggregatedDataVariants structure.
  * A transform aggregates a single-part `LowCardinality` dictionary into its local variant until
  * its input switches dictionaries. It then retains the local variant and uses bounded shared
  * shards, independently of which transform receives later read tasks. Each producer registers
  * only its current dictionary; the last user of an abandoned dictionary merges its shards into
  * a producer-local value table and releases them. Final dictionaries join the parallel merge.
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
    void onCancel() noexcept override;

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

    static constexpr size_t getGeneratingStepGroup()
    {
        /// After consumption finishes, this transform generates the child processors that perform
        /// the merge / final part of aggregation. Those children belong to the generating stage,
        /// not to the AggregatingTransform's own (partial) aggregation stage.
        return std::to_underlying(AggregatingStep::AggregatingStage::FinalAggregation);
    }

    bool executeDictionaryAggregationLease(ManyAggregatedData::DictionaryAggregationLease lease);
    bool retireCurrentDictionary();

    /// The slot stays with this stream until the finish barrier. An adaptive producer can replace
    /// the table in it between blocks.
    [[nodiscard]] AggregatedDataVariantsPtr & activeTable() const { return many_data->variants[variant_index]; }

    /// Rebuilds the active table with the shared kept keys (see `ManyAggregatedData::SharedKeptKeys`).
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
    /// `onCancel` can run concurrently with the reset of `many_data` after aggregation.
    /// Keep only the wakeup state alive, not the aggregation tables.
    const std::shared_ptr<ManyAggregatedData::DictionaryAggregationBackpressure> dictionary_backpressure;
    /// Non-owning: completed transforms must not extend this table's lifetime after
    /// releasing `many_data`.
    AggregatedDataVariantsPtr & dictionary_aggregation_result;
    ManyAggregatedData::DictionaryAggregationShards * current_dictionary_shards = nullptr;
    const IColumn * previous_single_dictionary = nullptr;
    bool dictionary_sharding_enabled = false;
    /// Dictionary shards are not spillable: see the constructor.
    bool spilling_under_memory_pressure = false;
    size_t dictionary_shard_offset = 0;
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

    /// How many streams `AggregatingStep` spreads this transform's output over; 1 when it doesn't.
    size_t output_streams = 1;

    void initGenerate();
};

Chunk convertToChunk(const Block & block);

}
