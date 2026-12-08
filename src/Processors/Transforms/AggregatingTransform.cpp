#include <bit>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/ListWithMemoryTracking.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <Processors/Transforms/AggregatingTransform.h>

#include <Common/Arena.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregationImpl.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/ThreadStatus.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Core/ProtocolDefines.h>
#include <Formats/NativeReader.h>
#include <Processors/Chunk.h>
#include <Processors/ISource.h>
#include <Processors/Transforms/MergingAggregatedMemoryEfficientTransform.h>
#include <Processors/Transforms/SquashingTransform.h>
#include <QueryPipeline/Pipe.h>
#include <base/types.h>
#include <Common/formatReadable.h>
#include <Common/scope_guard_safe.h>
#include <Common/logger_useful.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadPool.h>
#include <Processors/QueryPlan/AggregatingStep.h>

#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>

#include <algorithm>
#include <atomic>
#include <utility>

namespace CurrentMetrics
{
    extern const Metric DestroyAggregatesThreads;
    extern const Metric DestroyAggregatesThreadsActive;
    extern const Metric DestroyAggregatesThreadsScheduled;
}

namespace ProfileEvents
{
    extern const Event ExternalAggregationMerge;
    extern const Event AggregationSharedKeptKeysRebuilds;
    extern const Event AggregationSingleLowCardinalityDictionarySwitches;
    extern const Event AggregationDictionaryBackpressureWaits;
    extern const Event AggregationDictionaryBackpressureCancelledWaits;
}

namespace DB
{
namespace FailPoints
{
    extern const char dictionary_aggregation_low_backpressure_threshold[];
    extern const char dictionary_aggregation_argument_backpressure_threshold[];
    extern const char dictionary_aggregation_before_drain[];
    extern const char dictionary_aggregation_throw_before_drain[];
}

namespace ErrorCodes
{
    extern const int UNKNOWN_AGGREGATED_DATA_VARIANT;
    extern const int LOGICAL_ERROR;
    extern const int FAULT_INJECTED;
}

ManyAggregatedData::DictionaryAggregationBackpressure::DictionaryAggregationBackpressure()
{
    fiu_do_on(FailPoints::dictionary_aggregation_argument_backpressure_threshold,
    {
        high_watermark = 64 << 10;
    });
    fiu_do_on(FailPoints::dictionary_aggregation_low_backpressure_threshold,
    {
        high_watermark = 1;
    });
}

ManyAggregatedData::DictionaryAggregationBackpressure::DictionaryRetention::~DictionaryRetention()
{
    backpressure->releaseDictionaries(dictionaries);
}

std::shared_ptr<ManyAggregatedData::DictionaryAggregationBackpressure::DictionaryRetention>
ManyAggregatedData::DictionaryAggregationBackpressure::retainDictionaries(
    std::span<const Columns> blocks, const IColumn * grouping_dictionary)
{
    Columns dictionaries;
    auto collect = [&](const IColumn & column)
    {
        const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(&column);
        if (low_cardinality && low_cardinality->getDictionaryPtr().get() != grouping_dictionary)
            dictionaries.push_back(low_cardinality->getDictionaryPtr());
    };
    for (const auto & columns : blocks)
    {
        for (const auto & column : columns)
        {
            collect(*column);
            column->forEachSubcolumnRecursively(collect);
        }
    }
    if (dictionaries.empty())
        return {};

    /// Indexing can reuse a private dictionary across fragments without setting `isSharedDictionary`.
    /// Retain each identity once per chunk, including repeated references in nested columns.
    std::ranges::sort(dictionaries, {}, [](const auto & dictionary)
    {
        return dictionary.get();
    });
    dictionaries.erase(std::unique(dictionaries.begin(), dictionaries.end()), dictionaries.end());

    /// `getBlockBytes` excludes dictionaries. Unlike the grouping dictionary, argument dictionaries
    /// are not retained by the shard table, so charge them until their last retained chunk is released.
    auto retained = std::make_shared<DictionaryRetention>(shared_from_this());
    retained->dictionaries.reserve(dictionaries.size());
    /// On an allocation failure, unlock before `retained` releases the registered prefix.
    std::lock_guard lock(mutex);
    for (auto & dictionary : dictionaries)
    {
        auto [it, inserted] = dictionary_usage.try_emplace(dictionary.get(), DictionaryUsage{0, dictionary->byteSize()});
        ++it->second.references;
        if (inserted)
            add(it->second.bytes);
        /// Capacity is reserved, so recording ownership cannot throw after updating the accounting.
        retained->dictionaries.push_back(std::move(dictionary));
    }
    return retained;
}

void ManyAggregatedData::DictionaryAggregationBackpressure::releaseDictionaries(Columns & dictionaries)
{
    if (dictionaries.empty())
        return;

    size_t bytes = 0;
    {
        std::lock_guard lock(mutex);
        for (const auto & dictionary : dictionaries)
        {
            auto it = dictionary_usage.find(dictionary.get());
            chassert(it != dictionary_usage.end() && it->second.references != 0);
            if (--it->second.references == 0)
            {
                bytes += it->second.bytes;
                dictionary_usage.erase(it);
            }
        }
    }
    /// Keep identities alive until they are unregistered, but free payloads before waking producers.
    dictionaries.clear();
    release(bytes);
}

void ManyAggregatedData::DictionaryAggregationBackpressure::release(size_t bytes)
{
    if (bytes == 0)
        return;

    /// Pair sequentially consistent accounting with waiter registration and its predicate
    /// check, so skipping the mutex when there are no waiters cannot lose a wakeup.
    const size_t previous_bytes = outstanding_bytes.fetch_sub(bytes);
    chassert(previous_bytes >= bytes);
    /// Waiters can use a lower, memory-dependent watermark. Notify on every release below
    /// the upper bound, not only when crossing it, so those waiters cannot miss their threshold.
    if (num_waiters.load() != 0 && previous_bytes - bytes <= high_watermark)
    {
        /// Synchronize with the predicate check before a waiter releases the mutex and sleeps.
        {
            std::lock_guard lock(mutex);
        }
        cv.notify_all();
    }
}

/// The strictest hard memory limit of the current thread's memory trackers (the query, the user, the server), if any.
static std::optional<UInt64> getCurrentHardMemoryLimit()
{
    Int64 hard_limit = std::numeric_limits<Int64>::max();
    for (MemoryTracker * memory_tracker = CurrentThread::getMemoryTracker(); memory_tracker; memory_tracker = memory_tracker->getParent())
    {
        if (Int64 tracker_limit = memory_tracker->getHardLimit(); tracker_limit > 0)
            hard_limit = std::min(hard_limit, tracker_limit);
    }
    if (hard_limit == std::numeric_limits<Int64>::max())
        return {};
    return hard_limit;
}

bool ManyAggregatedData::DictionaryAggregationBackpressure::wait()
{
    if (outstanding_bytes.load(std::memory_order_relaxed) == 0)
        return !cancelled.load(std::memory_order_relaxed);

    size_t watermark = high_watermark;
    if (auto memory_limit = getCurrentHardMemoryLimit())
    {
        const UInt64 memory_usage = std::max<Int64>(getCurrentQueryMemoryUsage(), 0);
        const UInt64 headroom = *memory_limit - std::min(*memory_limit, memory_usage);
        /// Leave room for aggregate states and input chunks already in flight. Snapshot the
        /// threshold: waiting for unrelated memory to be freed could block after all owners drain.
        watermark = std::min<UInt64>({watermark, *memory_limit / 8, headroom / 2});
    }

    if (outstanding_bytes.load(std::memory_order_relaxed) > watermark)
    {
        std::unique_lock lock(mutex);
        ++num_waiters;
        SCOPE_EXIT({ --num_waiters; });
        if (!cancelled.load(std::memory_order_relaxed) && outstanding_bytes.load() > watermark)
        {
            ProfileEvents::increment(ProfileEvents::AggregationDictionaryBackpressureWaits);
            cv.wait(lock, [&]
            {
                return cancelled.load(std::memory_order_relaxed) || outstanding_bytes.load() <= watermark;
            });
            if (cancelled.load(std::memory_order_relaxed))
                ProfileEvents::increment(ProfileEvents::AggregationDictionaryBackpressureCancelledWaits);
        }
    }
    return !cancelled.load(std::memory_order_relaxed);
}

void ManyAggregatedData::DictionaryAggregationBackpressure::cancel()
{
    cancelled.store(true, std::memory_order_relaxed);
    {
        std::lock_guard lock(mutex);
    }
    cv.notify_all();
}

size_t ManyAggregatedData::DictionaryAggregationBackpressure::getBlockBytes(const Columns & columns)
{
    size_t bytes = sizeof(ManyAggregatedData::DictionaryAggregationBlock) + columns.capacity() * sizeof(ColumnPtr);
    /// All dictionaries are charged separately. `byteSize` already excludes shared dictionaries,
    /// but includes private ones even when several indexed fragments reuse the same dictionary.
    auto exclude_private_dictionary = [&](const IColumn & column)
    {
        const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(&column);
        if (low_cardinality && !low_cardinality->isSharedDictionary())
            bytes -= low_cardinality->getDictionary().byteSize();
    };
    for (const auto & column : columns)
    {
        bytes += column->byteSize();
        exclude_private_dictionary(*column);
        column->forEachSubcolumnRecursively(exclude_private_dictionary);
    }
    return bytes;
}

ManyAggregatedData::DictionaryAggregationShards::DictionaryAggregationShards(
    ColumnPtr dictionary_, size_t max_shards, std::shared_ptr<std::atomic<size_t>> shard_budget_)
    : dictionary(std::move(dictionary_))
    , shards(max_shards)
    , shard_budget(std::move(shard_budget_))
{
    shards.front() = std::make_unique<DictionaryAggregationShard>();
}

ManyAggregatedData::DictionaryAggregationShards::~DictionaryAggregationShards()
{
    shards.clear();
    shard_budget->fetch_add(num_shards.load(std::memory_order_relaxed) - 1, std::memory_order_relaxed);
}

ManyAggregatedData::DictionaryAggregationShards & ManyAggregatedData::acquireDictionaryAggregationShards(const ColumnPtr & dictionary)
{
    std::unique_lock registry_lock(dictionary_shards_mutex);
    auto entry_it = dictionary_shards.find(dictionary.get());
    if (entry_it == dictionary_shards.end())
    {
        auto entry = std::make_unique<DictionaryAggregationShards>(dictionary, max_shards_per_dictionary, dictionary_shard_budget);
        entry_it = dictionary_shards.emplace(dictionary.get(), std::move(entry)).first;
    }

    auto & entry = *entry_it->second;
    ++entry.num_users;
    const size_t old_num_shards = entry.num_shards.load(std::memory_order_relaxed);
    const size_t new_num_shards = std::bit_floor(std::min({
        entry.num_users, max_shards_per_dictionary,
        old_num_shards + dictionary_shard_budget->load(std::memory_order_relaxed)}));
    if (new_num_shards > old_num_shards)
    {
        for (size_t shard = old_num_shards; shard < new_num_shards; ++shard)
            entry.shards[shard] = std::make_unique<DictionaryAggregationShard>();

        /// Only acquisitions spend the budget, under the registry mutex. Destructors may
        /// return it concurrently, but cannot invalidate the availability checked above.
        dictionary_shard_budget->fetch_sub(new_num_shards - old_num_shards, std::memory_order_relaxed);
        /// Do not move existing states or queues: chunks already in flight can use the old
        /// count. Retirement and the final dictionary pre-merge combine any overlapping keys.
        entry.num_shards.store(new_num_shards, std::memory_order_release);
    }
    return entry;
}

std::unique_ptr<ManyAggregatedData::DictionaryAggregationShards> ManyAggregatedData::releaseDictionaryAggregationShards(
    DictionaryAggregationShards & shards)
{
    std::lock_guard registry_lock(dictionary_shards_mutex);
    chassert(shards.num_users != 0);
    if (--shards.num_users != 0)
        return {};

    auto entry_it = dictionary_shards.find(shards.dictionary.get());
    chassert(entry_it != dictionary_shards.end() && entry_it->second.get() == &shards);
    auto retired = std::move(entry_it->second);
    dictionary_shards.erase(entry_it);
    return retired;
}

void ManyAggregatedData::collectDictionaryAggregationVariants()
{
    for (auto & result : dictionary_aggregation_results)
        if (result)
            variants.push_back(std::move(result));

    for (auto & [dictionary, shards] : dictionary_shards)
        for (auto & shard : shards->shards)
            if (shard && shard->variants)
                variants.push_back(std::move(shard->variants));
    dictionary_shards.clear();
}

ManyAggregatedData::DictionaryAggregationLease ManyAggregatedData::enqueueDictionaryAggregationBlock(
    DictionaryAggregationShards & shards_for_dictionary,
    size_t shard,
    Columns columns,
    size_t rows,
    size_t bytes,
    std::shared_ptr<DictionaryAggregationBackpressure::DictionaryRetention> retained_dictionaries)
{
    chassert(shard < shards_for_dictionary.num_shards.load(std::memory_order_acquire));

    auto & dictionary_shard = *shards_for_dictionary.shards[shard];
    std::unique_lock shard_lock(dictionary_shard.mutex);

    dictionary_shard.pending_blocks.push_back({std::move(retained_dictionaries), std::move(columns), rows});
    dictionary_shard.pending_bytes += bytes;
    if (dictionary_shard.is_processing)
        return {};

    dictionary_shard.is_processing = true;

    if (!dictionary_shard.variants)
    {
        dictionary_shard.variants = std::make_shared<AggregatedDataVariants>();
        has_created_dictionary_shards.store(true, std::memory_order_relaxed);
    }

    auto variant = dictionary_shard.variants;
    DictionaryAggregationLease lease{
        .variants = std::move(variant),
        .shard = &dictionary_shard,
        .blocks = {},
        .bytes = std::exchange(dictionary_shard.pending_bytes, 0),
    };
    lease.blocks.swap(dictionary_shard.pending_blocks);
    return lease;
}

bool ManyAggregatedData::continueDictionaryAggregationShard(DictionaryAggregationLease & lease)
{
    chassert(lease.shard);
    lease.blocks.clear();
    dictionary_backpressure->release(std::exchange(lease.bytes, 0));

    std::unique_lock shard_lock(lease.shard->mutex);
    if (lease.shard->pending_blocks.empty())
    {
        lease.shard->is_processing = false;
        lease.shard = nullptr;
        lease.variants.reset();
        return false;
    }

    lease.blocks.swap(lease.shard->pending_blocks);
    lease.bytes = std::exchange(lease.shard->pending_bytes, 0);
    return true;
}

void ManyAggregatedData::releaseDictionaryAggregationShard(DictionaryAggregationLease & lease)
{
    lease.blocks.clear();
    dictionary_backpressure->release(std::exchange(lease.bytes, 0));
    if (!lease.shard)
        return;

    std::lock_guard lock(lease.shard->mutex);
    lease.shard->is_processing = false;
    lease.shard = nullptr;
    lease.variants.reset();
}

ManyAggregatedData::~ManyAggregatedData()
{
    try
    {
        /// Also collect unfinished dictionaries when aggregation was cancelled, so their
        /// states can be destroyed in parallel below.
        collectDictionaryAggregationVariants();

        if (variants.size() <= 1)
            return;

        // Aggregation states destruction may be very time-consuming.
        // In the case of a query with LIMIT, most states won't be destroyed during conversion to blocks.
        // Without the following code, they would be destroyed in the destructor of AggregatedDataVariants in the current thread (i.e. sequentially).
        const size_t num_threads = std::min(variants.size(), num_producers);
        const auto pool = std::make_unique<ThreadPool>(
            CurrentMetrics::DestroyAggregatesThreads,
            CurrentMetrics::DestroyAggregatesThreadsActive,
            CurrentMetrics::DestroyAggregatesThreadsScheduled,
            num_threads);

        for (auto && variant : variants)
        {
            if (variant->size() < 100'000) // some seemingly reasonable constant
                continue;

            // It doesn't make sense to spawn a thread if the variant is not going to actually destroy anything.
            if (variant->aggregator)
            {
                pool->scheduleOrThrowOnError(attachedJob(
                    ThreadName::AGGREGATOR_DESTRUCTION, [my_variant = std::move(variant)]() mutable { my_variant.reset(); }));
            }
        }

        pool->wait();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

/// Convert block to chunk.
/// Adds additional info about aggregation.
Chunk convertToChunk(const Block & block)
{
    auto info = std::make_shared<AggregatedChunkInfo>();
    info->bucket_num = block.info.bucket_num;
    info->is_overflows = block.info.is_overflows;
    info->out_of_order_buckets = block.info.out_of_order_buckets;

    UInt64 num_rows = block.rows();
    Chunk chunk(block.getColumns(), num_rows);
    chunk.getChunkInfos().add(std::move(info));

    return chunk;
}

static Chunk convertToChunk(Aggregator::AggregatedChunk && agg_chunk)
{
    Aggregator::compactSharedDictionaries(agg_chunk.chunk);

    auto info = std::make_shared<AggregatedChunkInfo>();
    info->bucket_num = agg_chunk.bucket_num;
    info->is_overflows = agg_chunk.is_overflows;

    agg_chunk.chunk.getChunkInfos().add(std::move(info));
    return std::move(agg_chunk.chunk);
}

namespace
{
    /// Squashing copies states one by one: every copy creates a state and merges the old one into it. A
    /// partial result holds states, and so does a final one with a column of states, of `sumState` or of
    /// `any` over states, also inside `Dynamic` or `JSON`.
    bool resultSquashesWithoutStates(const AggregatingTransformParams & params)
    {
        return params.final
            && std::ranges::none_of(
                params.getHeader(),
                [](const ColumnWithTypeAndName & column)
                { return hasAggregateFunctionType(column.type) || column.type->hasDynamicStructure(); });
    }

    /// Joins the chunks that the claims of a source of the adaptive bucket merge produce for a final result
    /// without aggregate states (see `AdaptiveBucketMergingSource`) into blocks of `max_block_size` rows or
    /// `adaptive_merge_block_bytes`, whichever comes first. The merge sources hand their chunks to one
    /// processor, which forwards them one at a time, and a source takes its next claim only after its chunks
    /// are gone, so a chunk per unit, thousands of them in a large aggregation, makes the merge tasks wait
    /// for that processor. Consecutive chunks join until the next one would pass a block, and a unit converts
    /// into chunks of about a block at most (see `Aggregator::mergeAndConvertAdaptiveBucket`). For example,
    /// with `max_block_size` of 65,409 and narrow rows, a claim of 16 units of 24,000 rows gives 8 chunks of
    /// 48,000 rows. After a claim, the joined chunk goes out once it holds an output stream's share of a
    /// block, in rows or in bytes, or of the claims (see `Aggregator::singleLevelPartitionChunkEndsForFanOut`
    /// for the latter). A smaller one waits for the chunks of the next claims: a claim is sized by its
    /// records, so keys that repeat over many records, a top-K and a small result still give small chunks,
    /// and a claim of 16 units of 10 rows leaves 160 rows waiting. The first chunk of a joined one is not
    /// copied, so neither is a chunk that goes out alone.
    class AdaptiveClaimChunkSquashing
    {
    public:
        AdaptiveClaimChunkSquashing(size_t max_block_size_, size_t output_streams_, size_t claims_)
            : max_block_size(max_block_size_)
            , output_streams(output_streams_)
            , claims(claims_)
            , share_rows(max_block_size_ / output_streams_)
            , share_bytes(adaptive_merge_block_bytes / output_streams_)
        {
        }

        /// Takes the chunks of a claim and sends the blocks that they fill to `ready`.
        void add(Aggregator::AggregatedChunks && claim_chunks, DequeWithMemoryTracking<Chunk> & ready)
        {
            for (auto & agg_chunk : claim_chunks)
            {
                const size_t rows = agg_chunk.chunk.getNumRows();
                if (!rows)
                    continue;
                const size_t bytes = agg_chunk.chunk.bytes();
                if (pending_rows + rows > max_block_size || pending_bytes + bytes > adaptive_merge_block_bytes)
                    flush(ready);
                chassert(!agg_chunk.is_overflows);
                pending_rows += rows;
                pending_bytes += bytes;
                pending.push_back(std::move(agg_chunk.chunk));
                if (pending_rows >= max_block_size || pending_bytes >= adaptive_merge_block_bytes)
                    flush(ready);
            }
            ++pending_claims;
            if (pending_rows >= share_rows || pending_bytes >= share_bytes
                || Aggregator::singleLevelPartitionChunkEndsForFanOut(pending_rows, pending_claims, claims, output_streams))
                flush(ready);
        }

        /// Sends the pending chunks to `ready` as one chunk.
        void flush(DequeWithMemoryTracking<Chunk> & ready)
        {
            if (!pending.empty())
                ready.push_back(convertToChunk(Aggregator::AggregatedChunk{.chunk = Squashing::squashWithoutChunkInfo(std::move(pending))}));
            pending.clear();
            pending_rows = 0;
            pending_bytes = 0;
            pending_claims = 0;
        }

    private:
        const size_t max_block_size;
        const size_t output_streams;
        const size_t claims;
        const size_t share_rows;
        const size_t share_bytes;
        Chunks pending;
        size_t pending_rows = 0;
        size_t pending_bytes = 0;
        size_t pending_claims = 0;
    };

    const AggregatedChunkInfo * getInfoFromChunk(const Chunk & chunk)
    {
        auto agg_info = chunk.getChunkInfos().get<AggregatedChunkInfo>();
        if (!agg_info)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Chunk should have AggregatedChunkInfo.");

        return agg_info.get();
    }

    /// Reads chunks from file in native format. Provide chunks with aggregation info.
    class SourceFromNativeStream final : public ISource
    {
    public:
        explicit SourceFromNativeStream(SharedHeader header, TemporaryBlockStreamReaderHolder tmp_stream_)
            : ISource(header)
            , tmp_stream(std::move(tmp_stream_))
        {}

        String getName() const override { return "SourceFromNativeStream"; }

        Chunk generate() override
        {
            if (!tmp_stream)
                return {};

            auto block = tmp_stream->read();
            if (block.empty())
            {
                tmp_stream.reset();
                return {};
            }
            return convertToChunk(block);
        }

        std::optional<ReadProgress> getReadProgress() override { return std::nullopt; }

    private:
        TemporaryBlockStreamReaderHolder tmp_stream;
    };

    /// Feeds the staged records of an engaged adaptive aggregation into the external merge in the form of the spilled
    /// parts it reads: chunks of aggregate states, in ascending order of their buckets. The sources split the buckets,
    /// every `step`-th one from `first_bucket`, and merge each one as the adaptive merge does, a merge unit at a time
    /// (see `Aggregator::mergeAndConvertAdaptiveBucket`), into the destination they share: the table slot and the
    /// arena slot of a bucket belong to the source of the bucket. The records of a unit are freed once it is
    /// converted, those read back from a spill as soon as they are drained, and the states of a chunk once the
    /// external merge has merged it.
    ///
    /// The sources hold a throw-mode group limit against the staged groups of the buckets they merge, which
    /// they count together in `merged_groups`. The groups that only the parts of the producers' tables hold
    /// are not counted: the external merge of the parts checks no limit, as in the ordinary external
    /// aggregation.
    ///
    /// The external merge takes a bucket once every input has passed it (see `GroupingAggregatedTransform`), which it
    /// learns from the input's first chunk of a later bucket, and pulls nothing more from an input until it reaches
    /// that bucket. So a source merges its next bucket right after it hands out the first chunk of a bucket, while
    /// the merge works through the buckets before it: merging it only once the chunks run out would make the merge
    /// wait for every bucket of the source.
    class AdaptiveStagedRecordsSource final : public ISource
    {
    public:
        AdaptiveStagedRecordsSource(
            SharedHeader header,
            AggregatingTransformParamsPtr params_,
            AdaptiveAggregationSessionPtr session_,
            ManyAggregatedDataVariantsPtr destination_,
            std::shared_ptr<std::atomic<size_t>> merged_groups_,
            size_t first_bucket,
            size_t num_sources)
            : ISource(std::move(header), false)
            , params(std::move(params_))
            , session(std::move(session_))
            , destination(std::move(destination_))
            , merged_groups(std::move(merged_groups_))
            , parallel_merge(params->aggregator.parallelMergeThreshold(session.get(), num_sources))
            , next_bucket(first_bucket)
            , step(num_sources)
        {
        }

        String getName() const override { return "AdaptiveStagedRecordsSource"; }

    protected:
        Chunk generate() override
        {
            if (chunks.empty() || handed_out_first_chunk)
            {
                /// A bucket without staged records has no chunks, so the next bucket with some is merged.
                const size_t chunks_before = chunks.size();
                while (chunks.size() == chunks_before && next_bucket < ADAPTIVE_AGGREGATION_NUM_BUCKETS)
                {
                    const auto bucket = static_cast<Int32>(next_bucket);
                    next_bucket += step;

                    size_t merged_group_count = 0;
                    auto agg_chunks = params->aggregator.mergeAndConvertAdaptiveBucket(
                        *destination,
                        *session,
                        task,
                        /*final=*/false,
                        bucket,
                        /*buckets=*/1,
                        parallel_merge,
                        is_cancelled,
                        /*updater=*/nullptr,
                        &merged_group_count);
                    if (is_cancelled.load(std::memory_order_seq_cst))
                        return {};
                    params->aggregator.checkMergedGroupLimit(*merged_groups, merged_group_count);

                    chunks.splice(chunks.end(), agg_chunks);
                }
            }

            if (chunks.empty())
            {
                params->aggregator.releaseAdaptiveMergeTable(*destination, task);
                return {};
            }

            auto agg_chunk = std::move(chunks.front());
            chunks.pop_front();
            handed_out_first_chunk = agg_chunk.bucket_num != last_handed_out_bucket;
            last_handed_out_bucket = agg_chunk.bucket_num;
            return convertToChunk(std::move(agg_chunk));
        }

    private:
        AggregatingTransformParamsPtr params;
        AdaptiveAggregationSessionPtr session;
        ManyAggregatedDataVariantsPtr destination;
        std::shared_ptr<std::atomic<size_t>> merged_groups;
        /// The sources take their buckets in a fixed stride, not from a shared counter, so they count as busy throughout.
        const Aggregator::ParallelMergeThreshold parallel_merge;
        AdaptiveMergeTask task;
        Aggregator::AggregatedChunks chunks;
        size_t next_bucket;
        /// The stride of the source's buckets, which is the number of the sources.
        const size_t step;
        Int32 last_handed_out_bucket = -1;
        bool handed_out_first_chunk = false;
    };
}

/// Worker which merges states for single-level aggregation of FixedHashMap.
/// Each worker is assigned to a subset of the keys, so that we can merge in-place without race conditions.
class ConvertingAggregatedToChunksWithMergingSourceForFixedHashMap final : public ISource
{
public:
    struct SharedData
    {
        std::atomic<bool> is_cancelled = false;
    };

    using SharedDataPtr = std::shared_ptr<SharedData>;

    ConvertingAggregatedToChunksWithMergingSourceForFixedHashMap(AggregatingTransformParamsPtr params_, ManyAggregatedDataVariantsPtr data_, UInt32 thread_index_, UInt32 num_threads_, Arena * arena_)
        : ISource(std::make_shared<const Block>(params_->getHeader()), false)
        , params(std::move(params_))
        , data(std::move(data_))
        , shared_data(std::make_shared<SharedData>())
        , thread_index(thread_index_)
        , num_threads(num_threads_)
        , arena(arena_)
    {
    }

    String getName() const override { return "ConvertingAggregatedToChunksWithMergingSourceForFixedHashMap"; }

protected:
    Chunk generate() override
    {
        params->aggregator.mergeSingleLevelDataImplFixedMap(*data, arena, thread_index, num_threads, shared_data->is_cancelled);

        finished = true;
        data.reset();
        return Chunk{};
    }

private:
    AggregatingTransformParamsPtr params;
    ManyAggregatedDataVariantsPtr data;
    SharedDataPtr shared_data;
    UInt32 thread_index;
    UInt32 num_threads;
    Arena * arena;
};

/// Worker which merges buckets for two-level aggregation.
/// Atomically increments bucket counter and returns merged result.
class ConvertingAggregatedToChunksWithMergingSource final : public ISource
{
public:
    static constexpr UInt32 NUM_BUCKETS = 256;

    struct SharedData
    {
        std::atomic<UInt32> next_bucket_to_merge = 0;
        std::array<std::atomic<bool>, NUM_BUCKETS> is_bucket_processed{};
        std::atomic<bool> is_cancelled = false;

        /// Rows merged so far across all partitions of the parallel single-level merge; the group
        /// limit is checked against this running total.
        std::atomic<size_t> single_level_merged_rows = 0;

        /// The convergence verdict of the top-K threshold merge, shared across the buckets: the
        /// number of buckets whose walk exhausted its budget. The buckets partition the groups by
        /// hash, so their value distributions are alike, and once two buckets failed to converge,
        /// the remaining ones take the ordinary merge (see `Aggregator::Params::threshold_top_k`).
        std::atomic<int> threshold_top_k_verdict{0};

        /// Groups the two-level bucket merge has built so far; a throw-mode group limit is
        /// checked against this running total. The merge reports the groups it built rather
        /// than the rows of the converted chunks, which the bucket-local Top-K conversion
        /// truncates. For the adaptive aggregator this is the only enforcement the staged keys
        /// get unless the merge goes external (see `AdaptiveStagedRecordsSource`): the frozen
        /// tables are bounded and the staged cardinality is unknown until the merge. The buckets
        /// partition the key space, so the sum counts every built group exactly once. The groups
        /// that the top-K threshold merge and the adaptive top-K pruning skip go uncounted.
        std::atomic<size_t> two_level_merged_groups = 0;

        /// How many of the claimed partitions of the single-level merge, or claims of the adaptive merge (see
        /// `next_bucket_to_merge`), merged without a cancellation. Each takes the states out of the cells of the source
        /// tables that belong to it (a unit that the adaptive merge skips leaves those that need no destructor), so
        /// once all of them merged, the source tables hold no states to destroy, and the last one stops the tables
        /// owning states. Their destruction then frees their buffers without walking their cells, which one thread
        /// would otherwise do for every table at the end of the query. The adaptive merge frees the tables right
        /// then, in parallel (see `Aggregator::releaseAdaptiveMergeSources`). A cancelled merge leaves the tables to
        /// destroy the states they keep.
        std::atomic<size_t> merged_claims = 0;

        SharedData()
        {
            for (auto & flag : is_bucket_processed)
                flag = false;
        }
    };

    using SharedDataPtr = std::shared_ptr<SharedData>;

    ConvertingAggregatedToChunksWithMergingSource(
        AggregatingTransformParamsPtr params_,
        ManyAggregatedDataVariantsPtr data_,
        SharedDataPtr shared_data_,
        Arena * arena_,
        RuntimeDataflowStatisticsCacheUpdaterPtr updater_)
        : ISource(std::make_shared<const Block>(params_->getHeader()), false)
        , params(std::move(params_))
        , data(std::move(data_))
        , shared_data(std::move(shared_data_))
        , arena(arena_)
        , updater(std::move(updater_))
    {
    }

    String getName() const override { return "ConvertingAggregatedToChunksWithMergingSource"; }

    void cancel(CancelReason reason) noexcept override
    {
        /// When 2-level aggregation is being used ConvertingAggregatedToChunksTransform expects
        /// to receive data from all sources, so we do not need to stop the processor here.
        if (reason == CancelReason::PartialResult)
            return;

        ISource::cancel(reason);
    }

protected:
    Chunk generate() override
    {
        UInt32 bucket_num = shared_data->next_bucket_to_merge.fetch_add(1);

        if (bucket_num >= NUM_BUCKETS)
        {
            data.reset();
            return {};
        }

        /// The bucket's group count comes from the merge rather than from the chunk: the
        /// bucket-local Top-K conversion truncates the chunk to its n best groups, while the
        /// group limit counts every group that the merge built (see `checkMergedGroupLimit`).
        size_t merged_group_count = 0;
        auto agg_chunk = params->aggregator.mergeAndConvertOneBucketToChunk(
            *data,
            arena,
            params->final,
            bucket_num,
            shared_data->is_cancelled,
            updater,
            &merged_group_count,
            &shared_data->threshold_top_k_verdict);
        Chunk chunk = convertToChunk(std::move(agg_chunk));

        if (!shared_data->is_cancelled.load(std::memory_order_seq_cst))
            params->aggregator.checkMergedGroupLimit(shared_data->two_level_merged_groups, merged_group_count);
        shared_data->is_bucket_processed[bucket_num] = true;

        return chunk;
    }

private:
    AggregatingTransformParamsPtr params;
    ManyAggregatedDataVariantsPtr data;
    SharedDataPtr shared_data;
    Arena * arena;
    RuntimeDataflowStatisticsCacheUpdaterPtr updater;
};

/// Worker of the adaptive bucket merge: claims runs of `buckets_per_claim` consecutive buckets (see
/// `Aggregator::adaptiveMergeBucketsPerClaim`) in the order of the session, which takes the heaviest bucket
/// first under the top-K pruning, and merges each run as one bucket, whose units convert into chunks of at
/// most a block (see `Aggregator::mergeAndConvertAdaptiveBucket`). Without aggregate states in the result,
/// the worker joins its chunks into blocks across its claims (see `AdaptiveClaimChunkSquashing`), and a
/// result of states keeps them as they are. The chunks are handed out one per call, and the next run is
/// claimed once the queued ones are gone; the downstream transform forwards them as they come, since the
/// adaptive output order is free. The task keeps the table of the run merged last for the next run.
class AdaptiveBucketMergingSource final : public ISource
{
public:
    using SharedDataPtr = ConvertingAggregatedToChunksWithMergingSource::SharedDataPtr;

    AdaptiveBucketMergingSource(
        AggregatingTransformParamsPtr params_,
        ManyAggregatedDataVariantsPtr data_,
        SharedDataPtr shared_data_,
        RuntimeDataflowStatisticsCacheUpdaterPtr updater_,
        AdaptiveAggregationSessionPtr session_,
        Aggregator::ParallelMergeThreshold parallel_merge_,
        size_t buckets_per_claim_,
        size_t output_streams)
        : ISource(std::make_shared<const Block>(params_->getHeader()), false)
        , params(std::move(params_))
        , data(std::move(data_))
        , shared_data(std::move(shared_data_))
        , updater(std::move(updater_))
        , session(std::move(session_))
        , parallel_merge(parallel_merge_)
        , buckets_per_claim(static_cast<UInt32>(buckets_per_claim_))
        , claims(static_cast<UInt32>(ADAPTIVE_AGGREGATION_NUM_BUCKETS / buckets_per_claim_))
    {
        parallel_merge.taken = &shared_data->next_bucket_to_merge;
        parallel_merge.total = claims;
        if (resultSquashesWithoutStates(*params))
            squashing.emplace(params->params.max_block_size, output_streams, claims);
    }

    String getName() const override { return "AdaptiveBucketMergingSource"; }

    void cancel(CancelReason reason) noexcept override
    {
        /// Like the classic bucket merge, `ConvertingAggregatedToChunksTransform` expects to receive data from all
        /// sources, so a partial result does not stop the processor.
        if (reason == CancelReason::PartialResult)
            return;

        ISource::cancel(reason);
    }

protected:
    Chunk generate() override
    {
        /// The source drops `data` once the claims run out.
        while (chunks.empty() && data)
        {
            const UInt32 claim = shared_data->next_bucket_to_merge.fetch_add(1);
            if (claim >= claims)
            {
                params->aggregator.releaseAdaptiveMergeTable(*data, task);
                data.reset();
                if (squashing)
                    squashing->flush(chunks);
                break;
            }
            const UInt32 bucket_num = session->bucketToMerge(claim, buckets_per_claim);

            size_t merged_group_count = 0;
            auto agg_chunks = params->aggregator.mergeAndConvertAdaptiveBucket(
                *data,
                *session,
                task,
                params->final,
                bucket_num,
                buckets_per_claim,
                parallel_merge,
                shared_data->is_cancelled,
                updater,
                &merged_group_count);
            if (shared_data->is_cancelled.load(std::memory_order_seq_cst))
                return {};

            params->aggregator.checkMergedGroupLimit(shared_data->two_level_merged_groups, merged_group_count);
            if (shared_data->merged_claims.fetch_add(1) + 1 == claims)
                params->aggregator.releaseAdaptiveMergeSources(*data, *session);

            if (squashing)
                squashing->add(std::move(agg_chunks), chunks);
            else
                for (auto & agg_chunk : agg_chunks)
                    chunks.push_back(convertToChunk(std::move(agg_chunk)));
        }

        if (chunks.empty())
            return {};
        Chunk chunk = std::move(chunks.front());
        chunks.pop_front();
        return chunk;
    }

private:
    AggregatingTransformParamsPtr params;
    ManyAggregatedDataVariantsPtr data;
    SharedDataPtr shared_data;
    RuntimeDataflowStatisticsCacheUpdaterPtr updater;
    AdaptiveAggregationSessionPtr session;
    Aggregator::ParallelMergeThreshold parallel_merge;
    const UInt32 buckets_per_claim;
    /// How many claims the merge has: they cover the buckets in runs of `buckets_per_claim`.
    const UInt32 claims;
    DequeWithMemoryTracking<Chunk> chunks;
    AdaptiveMergeTask task;
    /// None for a result that holds aggregate states, whose chunks are never squashed.
    std::optional<AdaptiveClaimChunkSquashing> squashing;
};

/// Worker of the parallel single-level merge: atomically takes hash partitions one after another, merges them out of
/// every per-thread table into one table and emits it as one chunk (see `generate`).
class ConvertingAggregatedToChunksByPartitionMergingSource final : public ISource
{
public:
    using SharedDataPtr = ConvertingAggregatedToChunksWithMergingSource::SharedDataPtr;

    ConvertingAggregatedToChunksByPartitionMergingSource(
        AggregatingTransformParamsPtr params_,
        ManyAggregatedDataVariantsPtr data_,
        SharedDataPtr shared_data_,
        UInt32 num_partitions_,
        size_t rows_per_chunk_,
        size_t output_streams_,
        size_t destination_size_hint_,
        Aggregator::ParallelMergeThreshold parallel_merge_,
        RuntimeDataflowStatisticsCacheUpdaterPtr updater_)
        : ISource(std::make_shared<const Block>(params_->getHeader()), false)
        , params(std::move(params_))
        , data(std::move(data_))
        , shared_data(std::move(shared_data_))
        , num_partitions(num_partitions_)
        , rows_per_chunk(rows_per_chunk_)
        , output_streams(output_streams_)
        , destination_size_hint(destination_size_hint_)
        , parallel_merge(parallel_merge_)
        , updater(std::move(updater_))
    {
        parallel_merge.taken = &shared_data->next_bucket_to_merge;
        parallel_merge.total = num_partitions;
    }

    String getName() const override { return "ConvertingAggregatedToChunksByPartitionMergingSource"; }

    void cancel(CancelReason reason) noexcept override
    {
        if (reason == CancelReason::PartialResult)
            return;

        ISource::cancel(reason);
    }

protected:
    Chunk generate() override
    {
        /// The worker merges the partitions it claims into one table, which goes downstream as one chunk once
        /// it holds `rows_per_chunk` rows (see `planPartitionMerge`), or its share of the result for the
        /// fan-out of the output (see `Aggregator::singleLevelPartitionChunkEndsForFanOut`), or once the
        /// partitions run out. The chunks go downstream before the merge ends, so an early `LIMIT` stops it.
        /// The transform forwards the chunks of all workers one at a time, so a chunk per partition would
        /// make every partition pay a hop of the pipeline. A call claims its first partition before the merge
        /// builds the table, so a worker whose claims ran out finishes without building one.
        size_t claimed = 0;
        const auto claim = [&](size_t rows) -> std::optional<size_t>
        {
            if (rows >= rows_per_chunk)
                return std::nullopt;
            if (Aggregator::singleLevelPartitionChunkEndsForFanOut(rows, claimed, num_partitions, output_streams))
                return std::nullopt;

            /// The serial merge stops merging further tables once the group limit breaks; the parallel
            /// equivalent is to stop taking further partitions once the merged total has crossed.
            bool no_more_keys = false;
            if (!params->aggregator.checkLimits(shared_data->single_level_merged_rows.load() + rows, no_more_keys))
                return std::nullopt;

            const UInt32 partition = shared_data->next_bucket_to_merge.fetch_add(1);
            if (partition >= num_partitions)
                return std::nullopt;
            ++claimed;
            return partition;
        };

        const auto first_partition = claim(0);
        if (!first_partition)
        {
            data.reset();
            return {};
        }

        auto agg_chunk = params->aggregator.mergeSingleLevelPartitionsAndConvertToChunk(
            *data,
            params->final,
            num_partitions,
            *first_partition,
            claim,
            destination_size_hint,
            parallel_merge,
            shared_data->is_cancelled,
            updater);
        if (!shared_data->is_cancelled.load(std::memory_order_seq_cst)
            && shared_data->merged_claims.fetch_add(claimed) + claimed == num_partitions)
            for (const auto & variants : *data)
                variants->aggregator = nullptr;

        /// Under the `throw` overflow mode this raises as soon as the running total exceeds the
        /// limit — the same condition on which the serial merge would have thrown between tables.
        const size_t total = shared_data->single_level_merged_rows.fetch_add(agg_chunk.chunk.getNumRows()) + agg_chunk.chunk.getNumRows();
        bool no_more_keys = false;
        params->aggregator.checkLimits(total, no_more_keys);

        return convertToChunk(std::move(agg_chunk));
    }

private:
    AggregatingTransformParamsPtr params;
    ManyAggregatedDataVariantsPtr data;
    SharedDataPtr shared_data;
    UInt32 num_partitions;
    size_t rows_per_chunk;
    size_t output_streams;
    size_t destination_size_hint;
    Aggregator::ParallelMergeThreshold parallel_merge;
    RuntimeDataflowStatisticsCacheUpdaterPtr updater;
};

/// Asks Aggregator to convert accumulated aggregation state into blocks (without merging) and pushes them to later steps.
class ConvertingAggregatedToChunksSource final : public ISource
{
public:
    ConvertingAggregatedToChunksSource(
        AggregatingTransformParamsPtr params_, AggregatedDataVariantsPtr variant_, RuntimeDataflowStatisticsCacheUpdaterPtr updater_)
        : ISource(std::make_shared<const Block>(params_->getHeader()), false)
        , params(params_)
        , variant(variant_)
        , updater(std::move(updater_))
    {
    }

    String getName() const override { return "ConvertingAggregatedToChunksSource"; }

protected:
    Chunk generate() override
    {
        /// The states are recorded before the conversion, which finalizes and destroys them, and the
        /// keys after it - the order `Aggregator::mergeBucket` records in. This source converts one
        /// thread's own table, and the tables the sources are given are disjoint, so their records sum
        /// to the whole result without counting a group twice.
        if (variant->isTwoLevel())
        {
            if (current_bucket_num < NUM_BUCKETS)
            {
                Arena * arena = variant->aggregates_pool;
                const Int32 bucket = current_bucket_num++;
                if (updater)
                    updater->recordAggregationStateSizes(*variant, bucket);

                /// Filled by the Top-K conversion when the statistics ask for it (zero otherwise):
                /// `Params::bucket_top_k` survives into the skip-merging pipeline, because the plan
                /// pass that sets it runs before the one that skips the merge. The truncated chunk
                /// carries only the kept groups, so its keys are not what the fragment would ship.
                UntruncatedAggregationKeys untruncated_keys;
                auto agg_chunk = params->aggregator.convertOneBucketToChunk(
                    *variant, arena, params->final, bucket, updater ? &untruncated_keys : nullptr);
                if (updater)
                {
                    if (untruncated_keys.bytes)
                        updater->recordAggregationKeySizes(
                            agg_chunk.chunk,
                            params->aggregator.getKeysPositions(),
                            params->aggregator.getKeyTypes(),
                            untruncated_keys.bytes,
                            untruncated_keys.sample_columns);
                    else
                        updater->recordAggregationKeySizes(
                            agg_chunk.chunk, params->aggregator.getKeysPositions(), params->aggregator.getKeyTypes());
                }
                return convertToChunk(std::move(agg_chunk));
            }
        }
        else if (!single_level_converted)
        {
            if (updater)
                updater->recordAggregationStateSizes(*variant, /*bucket=*/-1);
            auto agg_chunk = params->aggregator.prepareChunkAndFillSingleLevel<true /* return_single_block */>(*variant, params->final);
            single_level_converted = true;
            if (updater)
                updater->recordAggregationKeySizes(
                    agg_chunk.chunk, params->aggregator.getKeysPositions(), params->aggregator.getKeyTypes());
            return convertToChunk(std::move(agg_chunk));
        }

        variant.reset();

        return {};
    }

private:
    static constexpr UInt32 NUM_BUCKETS = 256;

    AggregatingTransformParamsPtr params;
    AggregatedDataVariantsPtr variant;
    RuntimeDataflowStatisticsCacheUpdaterPtr updater;

    UInt32 current_bucket_num = 0;
    bool single_level_converted = false;
};

/// Reads chunks from GroupingAggregatedTransform (stored in ChunksToMerge structure) and outputs them.
class FlattenChunksToMergeTransform final : public IProcessor
{
public:
    explicit FlattenChunksToMergeTransform(const Block & input_header, const Block & output_header)
        : IProcessor({input_header}, {output_header})
    {
    }

    String getName() const override { return "FlattenChunksToMergeTransform"; }

private:
    void work() override
    {
    }

    void process(Chunk && chunk)
    {
        auto chunks_to_merge = chunk.getChunkInfos().get<ChunksToMerge>();
        if (!chunks_to_merge)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected chunk with ChunksToMerge info in {}", getName());

        /// This transform drops the `ChunksToMerge` wrapper and emits the chunks it holds, so the ids of the
        /// buckets which `GroupingAggregatedTransform` still owes would be lost. It is used only over
        /// `ConvertingAggregatedToChunksSource`, which produces the buckets in order of their id-s and never
        /// delays any of them, so there is nothing to report and nothing to lose. If that ever changes, the
        /// chunks have to be stamped here with `chunks_to_merge->out_of_order_buckets`, otherwise the node
        /// which merges this result can finalize a bucket before all of its data is sent.
        chassert(chunks_to_merge->out_of_order_buckets.empty());

        if (chunks_to_merge->chunks)
            for (auto & cur_chunk : *chunks_to_merge->chunks)
                chunks.emplace_back(std::move(cur_chunk));
    }

    Status prepare() override
    {
        auto & input = inputs.front();
        auto & output = outputs.front();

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

        if (!chunks.empty())
        {
            output.push(std::move(chunks.front()));
            chunks.pop_front();

            if (!chunks.empty())
                return Status::Ready;
        }

        if (input.isFinished() && chunks.empty())
        {
            output.finish();
            return Status::Finished;
        }

        if (input.isFinished())
            return Status::Ready;

        input.setNeeded();

        if (!input.hasData())
            return Status::NeedData;

        Chunk chunk = input.pull(true /* set_not_needed */);
        process(std::move(chunk));

        return Status::Ready;
    }

    ListWithMemoryTracking<Chunk> chunks;
};

/// Generates chunks with aggregated data.
/// In single level case, aggregates data itself.
/// In two-level case, creates `ConvertingAggregatedToChunksWithMergingSource` workers:
///
/// ConvertingAggregatedToChunksWithMergingSource ->
/// ConvertingAggregatedToChunksWithMergingSource -> ConvertingAggregatedToChunksTransform -> AggregatingTransform
/// ConvertingAggregatedToChunksWithMergingSource ->
///
/// Result chunks guaranteed to be sorted by bucket number.
class ConvertingAggregatedToChunksTransform final : public IProcessor
{
public:
    ConvertingAggregatedToChunksTransform(
        AggregatingTransformParamsPtr params_,
        ManyAggregatedDataVariantsPtr data_,
        size_t num_threads_,
        size_t output_streams_,
        RuntimeDataflowStatisticsCacheUpdaterPtr updater_,
        AdaptiveAggregationSessionPtr adaptive_session_,
        size_t adaptive_buckets_per_claim_,
        Aggregator::ParallelMergeThreshold parallel_merge_)
        : IProcessor({}, {params_->getHeader()})
        , params(std::move(params_))
        , data(std::move(data_))
        , shared_data(std::make_shared<ConvertingAggregatedToChunksWithMergingSource::SharedData>())
        , num_threads(num_threads_)
        , output_streams(output_streams_)
        , updater(std::move(updater_))
        , adaptive_session(std::move(adaptive_session_))
        , adaptive_buckets_per_claim(adaptive_buckets_per_claim_)
        , parallel_merge(parallel_merge_)
    {
    }

    String getName() const override { return "ConvertingAggregatedToChunksTransform"; }

    void work() override
    {
        if (data->empty())
        {
            finished = true;
            return;
        }

        if (!is_initialized)
        {
            initialize();
            return;
        }

        if (data->at(0)->isTwoLevel())
        {
            /// In two-level case will only create sources.
            if (inputs.empty())
                createSources();
        }
        else if (parallelize_single_level_merge || worthParallelMergeSingleLevel())
        {
            if (!parallelize_single_level_merge)
            {
                parallelize_single_level_merge = true;
                LOG_TRACE(getLogger("AggregatingTransform"), "Use parallel merge for single level fixed hash map.");
            }
            if (inputs.empty())
                createSourcesForFixedHashMap();
            else
                mergeSingleLevel();
        }
        else
        {
            if (!partition_merge_plan)
                partition_merge_plan = planPartitionMerge();
            if (!partition_merge_plan)
                mergeSingleLevel();
            else if (inputs.empty())
                createSourcesForPartitionMerge(*partition_merge_plan);
        }
    }

    void updatePipeline(PipelineUpdate & update) override
    {
        update.to_add = std::move(processors);

        for (auto & source : update.to_add)
        {
            auto & out = source->getOutputs().front();
            inputs.emplace_back(out.getHeader(), this);
            connect(out, inputs.back());
            inputs.back().setNeeded();
            source->inheritQueryPlanStepFromParent(*this, getQueryPlanStepGroup());
        }
    }

    IProcessor::Status prepare() override
    {
        auto & output = outputs.front();

        if (finished && single_level_chunks.empty())
        {
            output.finish();
            return Status::Finished;
        }

        /// Check can output.
        if (output.isFinished())
        {
            for (auto & input : inputs)
                input.close();

            shared_data->is_cancelled.store(true, std::memory_order_seq_cst);

            return Status::Finished;
        }

        if (!output.canPush())
            return Status::PortFull;

        if (!is_initialized)
            return Status::Ready;

        if (!processors.empty())
            return Status::UpdatePipeline;

        if (!single_level_chunks.empty())
            return preparePushToOutput();

        /// Single level case.
        if (inputs.empty())
            return Status::Ready;
        else if (parallelize_single_level_merge)
            // Also single level, but need to check all input ports are finished.
            return prepareParallelizeSingleLevel();
        else if (partition_merge_plan)
            // Also single level: the partition sources emit finished chunks, forward them as they come.
            return preparePartitionMerge();

        /// Two-level case.
        if (adaptive_session)
            return preparePartitionMerge();
        return prepareTwoLevel();
    }

    void onCancel() noexcept override
    {
        shared_data->is_cancelled.store(true, std::memory_order_seq_cst);
    }

private:
    bool worthParallelMergeSingleLevel()
    {
        if (num_threads <= 1)
            return false;

        if (!params->aggregator.isTypeFixedSize(*data))
            return false;

        return true;
    }

    /// How the parallel single-level merge by hash partitions runs: the partitions, the workers that claim
    /// them, the rows at which a worker emits its table as a chunk, and the initial size of that table. The
    /// fan-out of the output can end a chunk earlier (see
    /// `Aggregator::singleLevelPartitionChunkEndsForFanOut`).
    struct PartitionMergePlan
    {
        size_t partitions = 0;
        size_t workers = 0;
        size_t rows_per_chunk = 0;
        size_t destination_size_hint = 0;
    };

    /// The plan of the merge by hash partitions, or nothing when the tables cannot be merged so or the serial merge is
    /// cheaper. It measures the source tables, so it is planned before any partition source runs: the merge mutates the
    /// source tables concurrently, so the workers must not read their sizes.
    std::optional<PartitionMergePlan> planPartitionMerge() const
    {
        if (!params->params.enable_parallel_single_level_merge)
            return {};

        /// The overflow row lives outside the partitioned cells, and under the `any` overflow mode
        /// the tables hold diverged key sets that the merge must reconcile key by key — both need
        /// the serial merge. Under `throw` and `break` the tables are ordinary, and the partition
        /// sources re-check the group limit against their shared running total.
        if (params->params.overflow_row)
            return {};
        if (params->params.max_rows_to_group_by != 0 && params->params.group_by_overflow_mode == OverflowMode::ANY)
            return {};

        if (!params->aggregator.canMergeSingleLevelInPartitions(*data->at(0)))
            return {};

        size_t max_source_table_size = 0;
        size_t source_cells = 0;
        size_t source_memory = 0;
        for (const auto & variants : *data)
        {
            const size_t table_size = variants->sizeWithoutOverflowRow();
            max_source_table_size = std::max(max_source_table_size, table_size);
            source_cells += table_size;
            source_memory += variants->memoryUsage();
        }

        /// A single partition would rebuild the whole result into a fresh table with no parallelism at all; the serial
        /// merge into the largest existing table is strictly cheaper, because that table's own cells do not move. The
        /// count of a scanning merge decides it for the merge by cell index too: it tells whether the merge is large
        /// enough to share.
        const size_t scanning_partitions = singleLevelMergePartitionCount(max_source_table_size, source_cells, source_memory);
        if (scanning_partitions <= 1)
            return {};

        /// A worker finalizes the states of the partitions it claimed when it emits them as a chunk. Where finalizing
        /// outweighs merging, as for tables of disjoint keys with large states, the first workers would claim most
        /// partitions and finalize them alone, so a worker emits a chunk once it holds about 4 MiB of states, estimated
        /// by the memory of the source tables per cell, and others take the next partitions meanwhile. The states it
        /// finalizes are still in the cache then. The bound is at most `max_block_size` rows. A worker checks it between
        /// partitions, so a chunk exceeds it by up to one partition.
        static constexpr size_t MEMORY_PER_CHUNK = 4 << 20;
        const size_t bytes_per_cell = std::max<size_t>(source_memory / std::max<size_t>(source_cells, 1), 1);
        PartitionMergePlan plan;
        plan.rows_per_chunk = std::clamp<size_t>(MEMORY_PER_CHUNK / bytes_per_cell, 1, params->params.max_block_size);

        /// The producers of an adaptive aggregation index the cells of their tables (see
        /// `AggregatedDataVariants::indexCells`), so that a partition reads only its own cells instead of
        /// scanning every cell of every table, unless `enable_parallel_single_level_merge_by_index` is off.
        /// The partitions are those of the indexes then, and the workers claim them one by one, so a worker
        /// beyond the partitions would claim none. The layout of more than 256 producers can have fewer
        /// partitions than producers when an external-aggregation threshold reduces it. A single worker only
        /// rebuilds the result into fresh tables, which pays only when the result spans more than one chunk: the
        /// serial path converts the result whole into one chunk, which holds all the results while all the states
        /// are still alive. A lone table needs no merge, so splitting it into chunks is all that the merge does.
        if (params->aggregator.mergesByCellIndex(*data))
        {
            plan.partitions = data->at(0)->cellIndex().numPartitions();
            plan.workers = std::min(singleLevelMergeWorkerCount(source_cells, source_memory), plan.partitions);
            if (plan.workers <= 1 && source_cells <= plan.rows_per_chunk)
                return {};
        }
        else
        {
            /// A scanning merge reads every table for each of its partitions, so it pays only when several workers
            /// share it over several tables: a single worker would only rebuild the result, and a lone table would
            /// be read whole for every partition.
            if (num_threads <= 1 || data->size() <= 1)
                return {};
            plan.partitions = scanning_partitions;
            plan.workers = std::min(num_threads, scanning_partitions);
        }

        /// A worker's table takes the keys of one chunk: the worker's share of the partitions, or the smaller
        /// share at which the fan-out of the output ends the chunk, which is at least one partition (see
        /// `Aggregator::singleLevelPartitionChunkEndsForFanOut`). For example, 4 workers that merge 512
        /// partitions for 64 output streams end their chunks at 8 partitions, a 64th of the keys. The largest
        /// source table bounds those keys from below by the same share, up to `rows_per_chunk`.
        const size_t shares = std::max(plan.workers, std::min(output_streams, plan.partitions));
        plan.destination_size_hint = std::min<size_t>(max_source_table_size / shares, plan.rows_per_chunk);
        LOG_TRACE(
            getLogger("AggregatingTransform"),
            "Use parallel hash-partition merge for single level aggregation data: {} tables of {} cells and {} bytes by {} "
            "partitions in {} workers, {} rows per chunk, for {} output streams",
            data->size(),
            source_cells,
            source_memory,
            plan.partitions,
            plan.workers,
            plan.rows_per_chunk,
            output_streams);
        return plan;
    }

    /// The partitions of a merge that scans the tables, which is every merge but the merge by cell index (see
    /// `Aggregator::mergesByCellIndex`). Each partition scans the cells of all the tables for its two-level buckets, so
    /// the count is a power of two up to the 256 buckets. It also tells whether a merge of any tables is large enough
    /// to share: at one partition, the serial merge is cheaper (see `planPartitionMerge`). More
    /// partitions than workers, handed out dynamically, so that a worker that got a light partition does not stay idle:
    /// the keys take up to twice the workers. Heavy states (see `Aggregator::hasHeavyStates`) always take that many,
    /// because their merge work dwarfs the partitioning overhead at any key count. Cheap states take a partition per 512
    /// keys of the largest source table, a lower bound on the distinct-key count. The memory of the tables takes a
    /// partition per 4 MiB, so that a worker that takes the large states of a few keys does not hold up the end of the
    /// merge, up to 16M scanned cells.
    size_t singleLevelMergePartitionCount(size_t max_table_size, size_t source_cells, size_t source_memory) const
    {
        static constexpr size_t MIN_KEYS_PER_PARTITION = 512;
        static constexpr size_t MEMORY_PER_PARTITION = 4 << 20;
        static constexpr size_t MAX_SCANNED_CELLS = 16 << 20;

        const size_t max_partitions = std::bit_floor(std::min<size_t>(NUM_BUCKETS, num_threads * 2));
        const size_t for_keys = params->aggregator.hasHeavyStates()
            ? max_partitions
            : std::clamp<size_t>(max_table_size / MIN_KEYS_PER_PARTITION, 1, max_partitions);
        const size_t for_memory = std::min(source_memory / MEMORY_PER_PARTITION, MAX_SCANNED_CELLS / std::max<size_t>(source_cells, 1));
        return std::bit_floor(std::clamp<size_t>(std::max(for_keys, for_memory), 1, NUM_BUCKETS));
    }

    /// The workers of a merge by cell index (see `Aggregator::mergesByCellIndex`). The workers claim the partitions of
    /// the indexes one by one, which balances them, so the count only follows the work, up to a worker per thread.
    /// Heavy states (see `Aggregator::hasHeavyStates`) take that many, because their merge work dwarfs the fixed costs
    /// of a worker, its table and its chunks, at any key count. Cheap states take a worker per 2048 cells of the
    /// tables, and the memory of the tables a worker per 4 MiB, whether the states are heavy or hold their memory in
    /// the arena, as the arrays of `-ForEach` do.
    size_t singleLevelMergeWorkerCount(size_t source_cells, size_t source_memory) const
    {
        static constexpr size_t MIN_CELLS_PER_WORKER = 2048;
        static constexpr size_t MEMORY_PER_WORKER = 4 << 20;

        if (params->aggregator.hasHeavyStates())
            return num_threads;
        return std::clamp<size_t>(std::max(source_cells / MIN_CELLS_PER_WORKER, source_memory / MEMORY_PER_WORKER), 1, num_threads);
    }

    /// The partition sources of the single-level merge and the bucket sources of the adaptive merge
    /// emit finished chunks in no particular order; forward them as they come.
    IProcessor::Status preparePartitionMerge()
    {
        auto & output = outputs.front();

        bool all_finished = true;
        for (auto & input : inputs)
        {
            if (input.isFinished())
                continue;
            all_finished = false;

            if (input.hasData())
            {
                auto chunk = input.pull();
                if (chunk.hasRows())
                {
                    output.push(std::move(chunk));
                    return Status::PortFull;
                }
            }
        }

        if (all_finished)
        {
            output.finish();
            return Status::Finished;
        }

        return Status::NeedData;
    }

    IProcessor::Status prepareParallelizeSingleLevel()
    {
        for (auto & input : inputs)
        {
            if (!input.isFinished())
                return Status::NeedData;
        }

        return Status::Ready;
    }

    IProcessor::Status preparePushToOutput()
    {
        if (single_level_chunks.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Some ready chunks expected");

        auto & output = outputs.front();
        auto chunk = std::move(single_level_chunks.back());
        single_level_chunks.pop_back();
        output.push(std::move(chunk));

        if (finished && single_level_chunks.empty())
        {
            output.finish();
            return Status::Finished;
        }

        return Status::PortFull;
    }

    /// Read all sources and try to push current bucket.
    IProcessor::Status prepareTwoLevel()
    {
        auto & output = outputs.front();

        for (auto & input : inputs)
        {
            if (!input.isFinished() && input.hasData())
            {
                auto chunk = input.pull();
                auto bucket = getInfoFromChunk(chunk)->bucket_num;
                two_level_chunks[bucket] = std::move(chunk);
            }
        }

        auto get_bucket_if_ready = [&](UInt32 bucket_num) -> Chunk
        {
            if (!shared_data->is_bucket_processed[bucket_num])
                return {};

            if (!two_level_chunks[bucket_num])
                return {};

            return std::move(two_level_chunks[bucket_num]);
        };

        auto get_ready_out_of_order_bucket = [&]() -> Chunk
        {
            for (auto it = out_of_order_buckets.begin(); it != out_of_order_buckets.end(); ++it)
            {
                if (auto chunk = get_bucket_if_ready(*it))
                {
                    out_of_order_buckets.erase(it);
                    return chunk;
                }
            }
            return {};
        };

        while (current_bucket_num < NUM_BUCKETS)
        {
            // Try find a ready bucket among out of order buckets first.
            Chunk chunk = get_ready_out_of_order_bucket();

            // Then try the current bucket.
            if (!chunk)
            {
                /// Try push the current bucket.
                chunk = get_bucket_if_ready(current_bucket_num);
                if (chunk)
                {
                    ++current_bucket_num;
                }
                else if (params->params.enable_producing_buckets_out_of_order_in_aggregation)
                {
                    /// Otherwise, if there is an empty slot, postpone the current bucket until it is ready.
                    if (out_of_order_buckets.size() < NUM_OOO_BUCKETS)
                    {
                        out_of_order_buckets.push_back(current_bucket_num);
                        chassert(std::ranges::is_sorted(out_of_order_buckets));
                        ++current_bucket_num;
                        continue;
                    }
                }
            }

            // No ready buckets.
            if (!chunk)
                return Status::NeedData;

            const auto has_rows = chunk.hasRows();
            if (has_rows)
            {
                chunk.getChunkInfos().get<AggregatedChunkInfo>()->out_of_order_buckets = out_of_order_buckets;
                output.push(std::move(chunk));
                return Status::PortFull;
            }
        }

        /// We want to prevent the following situation:
        /// 1. all inputs are finished and we tried to push all buckets (i.e., current_bucket_num == NUM_BUCKETS)
        /// 2. the next in order out of order bucket (and there are still some more) is empty, so we won't push it
        /// 3. if in that case we won't loop and make another `get_ready_out_of_order_bucket()`,
        ///    but proceed straight to `return NeedData`, we'll get `Pipeline stuck`, because, again, all inputs are finished
        while (auto chunk = get_ready_out_of_order_bucket())
        {
            if (chunk.hasRows())
            {
                chunk.getChunkInfos().template get<AggregatedChunkInfo>()->out_of_order_buckets = out_of_order_buckets;
                output.push(std::move(chunk));
                return Status::PortFull;
            }
        }

        if (!out_of_order_buckets.empty())
            return Status::NeedData;

        output.finish();
        /// Do not close inputs, they must be finished.
        return Status::Finished;
    }

    AggregatingTransformParamsPtr params;
    ManyAggregatedDataVariantsPtr data;
    ConvertingAggregatedToChunksWithMergingSource::SharedDataPtr shared_data;

    size_t num_threads;

    /// How many streams the output is spread over downstream. It is not `num_threads`: a merge of the tables
    /// takes at most one thread per aggregating stream (1 for a single input stream), while the `Resize`
    /// after the aggregation fans out to `max_threads`. 1 when the results must go out in bucket order.
    size_t output_streams;

    RuntimeDataflowStatisticsCacheUpdaterPtr updater;
    /// The session of an adaptive aggregation whose tables take the adaptive bucket merge (see
    /// `AdaptiveAggregationSession::mergesByBuckets`).
    AdaptiveAggregationSessionPtr adaptive_session;
    /// How many consecutive buckets a claim of the adaptive bucket merge takes (see
    /// `Aggregator::adaptiveMergeBucketsPerClaim`).
    size_t adaptive_buckets_per_claim;
    /// When the states of one group merge together on the pool (see `Aggregator::mergeSourceStates`), in the merge by
    /// partitions and in the adaptive merge. The sources complete it with their progress.
    Aggregator::ParallelMergeThreshold parallel_merge;

    bool is_initialized = false;
    bool finished = false;
    bool parallelize_single_level_merge = false;
    /// Set once the single-level merge by hash partitions starts.
    std::optional<PartitionMergePlan> partition_merge_plan;

    Chunks single_level_chunks;

    UInt32 current_bucket_num = 0;
    static constexpr Int32 NUM_BUCKETS = 256;
    std::array<Chunk, NUM_BUCKETS> two_level_chunks;

    /// In principle we should produce buckets in order of their id-s for memory efficient merging.
    /// The problem is that on the initiator we cannot start merging buckets #(N+1) until we received all buckets #(<=N).
    /// Sometimes this dependency introduces a noticeable slowdown and in order to eliminate it we allow a few buckets
    /// to be delayed for a while and at that time merging still can be performed for some buckets with bigger id-s.
    /// It works because we don't actually require any specific order of buckets anywhere, we only need to make sure that
    /// `GroupingAggregatedTransform` will output all buckets (from all the nodes) with the same id together.
    static constexpr UInt32 NUM_OOO_BUCKETS = 4;
    VectorWithMemoryTracking<Int32> out_of_order_buckets;

    Processors processors;

    void initialize()
    {
        is_initialized = true;

        AggregatedDataVariantsPtr & first = data->at(0);

        /// At least we need one arena in first data item per thread. The sources of the adaptive bucket merge
        /// take their arenas per claim instead (see `createSources`), and they can outnumber the tables.
        if (!adaptive_session && num_threads > first->aggregates_pools.size())
        {
            Arenas & first_pool = first->aggregates_pools;
            for (size_t j = first_pool.size(); j < num_threads; ++j)
                first_pool.emplace_back(std::make_shared<Arena>());
        }

        if (first->type == AggregatedDataVariants::Type::without_key || params->params.overflow_row)
        {
            params->aggregator.mergeWithoutKeyDataImpl(*data, shared_data->is_cancelled);
            if (updater)
                updater->recordAggregationStateSizes(*first, /*bucket=*/-1);

            /// The merge of single-level tables under `group_by_overflow_mode = 'any'` folds the keys that do not
            /// fit into `max_rows_to_group_by` into the overflow row, so for them the overflow row is emitted only
            /// after that merge, in `mergeSingleLevel`.
            if (first->type == AggregatedDataVariants::Type::without_key || first->isTwoLevel())
                emitWithoutKeyChunk();
        }
    }

    void emitWithoutKeyChunk()
    {
        AggregatedDataVariantsPtr & first = data->at(0);
        auto agg_chunk = params->aggregator.prepareChunkAndFillWithoutKey(
            *first, params->final, first->type != AggregatedDataVariants::Type::without_key);
        if (updater)
            updater->recordAggregationKeySizes(
                agg_chunk.chunk, params->aggregator.getKeysPositions(), params->aggregator.getKeyTypes());

        if (agg_chunk.chunk.getNumRows() > 0)
            single_level_chunks.emplace_back(convertToChunk(std::move(agg_chunk)));
    }

    void mergeSingleLevel()
    {
        AggregatedDataVariantsPtr & first = data->at(0);
        if (parallelize_single_level_merge)
        {
            params->aggregator.resetAggregatorExceptFirst(*data);

            /// We skip the `max_rows_to_group_by` limit check during the merge to avoid race condition.
            /// Therefore here we need to check additional after merges are completed from different threads.
            params->aggregator.ensureLimitsFixedMapMerge(first);

            /// The sources of the parallel merge only merge into `first` and emit nothing, so this is the
            /// first point at which the merged states exist - the same point the serial branch below records
            /// them at. Without this the aggregate states are missing from the statistics and only the group
            /// keys are counted, which understates what replicas ship.
            if (updater)
                updater->recordAggregationStateSizes(*first, /*bucket=*/-1);
        }
        else
        {
            // In case of single threaded single level merge, we have to merge the data here before converting to blocks.
            if (current_bucket_num > 0 || first->type == AggregatedDataVariants::Type::without_key)
            {
                finished = true;
                return;
            }

            ++current_bucket_num;

#define M(NAME) \
    else if (first->type == AggregatedDataVariants::Type::NAME) \
    { \
        params->aggregator.mergeSingleLevelDataImpl<decltype(first->NAME)::element_type>(*data, shared_data->is_cancelled); \
        if (updater) \
            updater->recordAggregationStateSizes(*first, /*bucket=*/-1); \
    }
            /// The variants of `mergeBlocks` never get here: their tables are not merged with each other.
            if (false) {} // NOLINT
            APPLY_FOR_VARIANTS_SINGLE_LEVEL_AGGREGATING_ROWS(M)
#undef M
            else
                throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant.");
        }

        /// The overflow row of single-level data, deferred by `initialize` until the merge has folded the refused keys into it.
        if (params->params.overflow_row)
            emitWithoutKeyChunk();

        const size_t max_rows_per_block = Aggregator::singleLevelChunkRowsForFanOut(first->sizeWithoutOverflowRow(), output_streams);
        if (max_rows_per_block)
            LOG_TRACE(getLogger("AggregatingTransform"), "Split single level result into chunks of at most {} rows.", max_rows_per_block);

        auto agg_chunks = params->aggregator.prepareChunkAndFillSingleLevel</* return_single_block */ false>(*first, params->final, max_rows_per_block);
        for (auto & agg_chunk : agg_chunks)
        {
            if (agg_chunk.chunk.getNumRows() > 0)
            {
                if (updater)
                    updater->recordAggregationKeySizes(
                        agg_chunk.chunk, params->aggregator.getKeysPositions(), params->aggregator.getKeyTypes());
                single_level_chunks.emplace_back(convertToChunk(std::move(agg_chunk)));
            }
        }

        finished = true;
        data.reset();
    }

    void createSources()
    {
        AggregatedDataVariantsPtr & first = data->at(0);

        for (size_t thread = 0; thread < num_threads; ++thread)
        {
            /// The adaptive workers pick their arena per claim.
            if (adaptive_session)
            {
                processors.emplace_back(std::make_shared<AdaptiveBucketMergingSource>(
                    params,
                    data,
                    shared_data,
                    updater,
                    adaptive_session,
                    parallel_merge,
                    adaptive_buckets_per_claim,
                    output_streams));
                continue;
            }

            /// Select Arena to avoid race conditions
            Arena * arena = first->aggregates_pools.at(thread).get();
            auto source = std::make_shared<ConvertingAggregatedToChunksWithMergingSource>(params, data, shared_data, arena, updater);

            processors.emplace_back(std::move(source));
        }

        data.reset();
    }

    void createSourcesForPartitionMerge(const PartitionMergePlan & plan)
    {
        /// `planPartitionMerge` plans the merge for more than one worker, or for one that splits the result into chunks.
        chassert(plan.workers >= 1 && plan.workers <= plan.partitions);
        for (size_t worker = 0; worker < plan.workers; ++worker)
        {
            auto source = std::make_shared<ConvertingAggregatedToChunksByPartitionMergingSource>(
                params,
                data,
                shared_data,
                static_cast<UInt32>(plan.partitions),
                plan.rows_per_chunk,
                output_streams,
                plan.destination_size_hint,
                parallel_merge,
                updater);
            processors.emplace_back(std::move(source));
        }

        data.reset();
    }

    void createSourcesForFixedHashMap()
    {
        /// Disable min max optimization to avoid race condition.
        params->aggregator.disableMinMaxOptimizationForFixedHashMaps(*data);

        AggregatedDataVariantsPtr & first = data->at(0);
        for (size_t thread = 0; thread < num_threads; ++thread)
        {
            auto source = std::make_shared<ConvertingAggregatedToChunksWithMergingSourceForFixedHashMap>(params, data, thread, num_threads, first->aggregates_pools.at(thread).get());
            processors.emplace_back(std::move(source));
        }
    }
};

namespace
{

/// Builds the seed block of the kept-keys cutoff: the first `max_rows` keys of the freezing
/// stream in the mergeable block layout, with empty aggregate states. Merging the seed into an
/// empty `AggregatedDataVariants` pre-seeds the hash table with exactly the kept keys; merging
/// the stream's own converted data on top with `no_more_keys` then merges the states of the kept
/// keys and drops everything else.
Block buildKeptKeysSeedBlock(
    const Aggregator::AggregatedChunks & own_chunks, const Block & mergeable_header, size_t keys_size, size_t max_rows)
{
    MutableColumns seed_columns = mergeable_header.cloneEmptyColumns();

    size_t rows_left = max_rows;
    for (const auto & agg_chunk : own_chunks)
    {
        if (!rows_left)
            break;
        chassert(!agg_chunk.is_overflows);
        size_t rows_to_take = std::min(rows_left, static_cast<size_t>(agg_chunk.chunk.getNumRows()));
        const auto & columns = agg_chunk.chunk.getColumns();
        for (size_t i = 0; i < keys_size; ++i)
            seed_columns[i]->insertRangeFrom(*columns[i], 0, rows_to_take);
        rows_left -= rows_to_take;
    }

    /// `checkLimits` freezes only when the table size exceeds `max_rows`, so the freezing
    /// stream always has enough keys for a full seed.
    chassert(rows_left == 0);

    /// Empty aggregate states for the kept keys: `insertDefault` of `ColumnAggregateFunction`
    /// creates a freshly initialized state, and merging such a state into another is a no-op.
    for (size_t i = keys_size; i < seed_columns.size(); ++i)
        seed_columns[i]->insertManyDefaults(max_rows - rows_left);

    Block seed = mergeable_header.cloneEmpty();
    seed.setColumns(std::move(seed_columns));
    return seed;
}

/// Rebuilds `variants` in place to contain exactly the kept keys of the seed block, preserving
/// the states the stream has accumulated for them. `own_chunks` must be the result of
/// `convertToChunks(variants, final = false)` on the same variants (empty when the variants held
/// no data). The states of the dropped keys are destroyed together with `own_chunks`.
void rebuildVariantsToKeptKeys(
    const Aggregator & aggregator,
    AggregatedDataVariants & variants,
    ConstBlockPtr seed,
    Aggregator::AggregatedChunks own_chunks,
    std::atomic<bool> & is_cancelled)
{
    /// After `convertToChunks` the chunks own the states. Reset the table and the arenas so the
    /// old arenas die with the chunks instead of staying referenced for the rest of the query.
    variants.resetAfterStateOwnershipTransfer();
    variants.aggregates_pools = AggregatedDataVariants::Arenas(1, std::make_shared<Arena>());
    variants.aggregates_pool = variants.aggregates_pools.back().get();
    chassert(!variants.without_key);

    /// None of the merges below may spill: they only re-insert what the table already held, and
    /// a flush in the middle of them would drop the rest of the rebuild.
    variants.kept_keys_rebuild_in_progress = true;
    SCOPE_EXIT({ variants.kept_keys_rebuild_in_progress = false; });

    bool rebuild_no_more_keys = false;
    aggregator.mergeOnBlock(seed->getColumns(), seed->rows(), /*is_overflows=*/false, variants, rebuild_no_more_keys, is_cancelled);
    rebuild_no_more_keys = true;

    for (auto & agg_chunk : own_chunks)
    {
        size_t num_rows = agg_chunk.chunk.getNumRows();
        aggregator.mergeOnBlock(
            agg_chunk.chunk.detachColumns(), num_rows, /*is_overflows=*/false, variants, rebuild_no_more_keys, is_cancelled);
    }

    /// From here on the table admits no key outside the kept set, which is what makes it safe to
    /// flush it to a temporary file under the cutoff (see `Aggregator::Params::SharedKeptKeysControl`).
    variants.restricted_to_kept_keys = true;
    variants.kept_keys_seed = std::move(seed);

    ProfileEvents::increment(ProfileEvents::AggregationSharedKeptKeysRebuilds);
}

}

/// The spillable component of the staged records that the finished producers of an adaptive aggregation handed over to
/// its session (see `AdaptiveAggregationSession::producer_buffers`). Every producer registers it, so it stays
/// registered while any producer still runs, and the scheduler spills it through whichever of them runs.
class AdaptiveSessionSpillable
{
public:
    AdaptiveSessionSpillable(AggregatingTransformParamsPtr params_, AdaptiveAggregationSessionPtr session_)
        : params(std::move(params_)), session(std::move(session_))
    {
    }

    SpillableAdapter<AdaptiveSessionSpillable> spillable{*this};

    ProcessorMemoryStats getMemoryStats() const
    {
        if (!params->params.tmp_data_scope)
            return {};
        return {.spillable_memory_bytes = static_cast<Int64>(session->spillable_handed_over_bytes.load(std::memory_order_relaxed))};
    }

    size_t spill(size_t /*at_least_bytes*/)
    {
        if (!getMemoryStats().spillable_memory_bytes)
            return 0;
        return params->aggregator.spillHandedOverStagedRecords(*session);
    }

    const TemporaryDataOnDiskScope * getSpillScope() const { return params->aggregator.getSpillScope(); }

private:
    AggregatingTransformParamsPtr params;
    AdaptiveAggregationSessionPtr session;
};

AggregatingTransform::AggregatingTransform(
    SharedHeader header, AggregatingTransformParamsPtr params_, RuntimeDataflowStatisticsCacheUpdaterPtr updater_, size_t output_streams_)
    : AggregatingTransform(
          std::move(header),
          std::move(params_),
          std::make_unique<ManyAggregatedData>(1),
          0,
          1,
          1,
          true /* should_produce_results_in_order_of_bucket_number */,
          false /* skip_merging */,
          updater_,
          output_streams_)
{
}

AggregatingTransform::AggregatingTransform(
    SharedHeader header,
    AggregatingTransformParamsPtr params_,
    ManyAggregatedDataPtr many_data_,
    size_t current_variant,
    size_t max_threads_,
    size_t temporary_data_merge_threads_,
    bool should_produce_results_in_order_of_bucket_number_,
    bool skip_merging_,
    RuntimeDataflowStatisticsCacheUpdaterPtr updater_,
    size_t output_streams_)
    : IProcessor({std::move(header)}, {params_->getHeader()})
    , params(std::move(params_))
    , key_columns(params->params.keys_size)
    , aggregate_columns(params->params.aggregates_size)
    , many_data(std::move(many_data_))
    , dictionary_backpressure(many_data->dictionary_backpressure)
    , variants(*many_data->variants[current_variant])
    , dictionary_aggregation_result(many_data->dictionary_aggregation_results[current_variant])
    , dictionary_shard_offset(current_variant)
    , variant_index(current_variant)
    , max_threads(max_threads_)
    , temporary_data_merge_threads(temporary_data_merge_threads_)
    , should_produce_results_in_order_of_bucket_number(should_produce_results_in_order_of_bucket_number_)
    , skip_merging(skip_merging_)
    , updater(std::move(updater_))
    , output_streams(output_streams_)
{
    /// `AggregatingStep` leaves its engagement verdict in the flag. Without a producer nothing is ever
    /// staged, so the merge-time drains find empty backlogs and do nothing.
    if (many_data->adaptive_session && params->aggregator.getParams().enable_adaptive_aggregator)
    {
        adaptive_context = std::make_unique<AdaptiveAggregationProducer>(
            many_data->adaptive_session, params->aggregator.getParams().max_rows_to_group_by);
        if (!many_data->adaptive_spillable)
            many_data->adaptive_spillable = std::make_shared<AdaptiveSessionSpillable>(params, many_data->adaptive_session);
        adaptive_spillable = many_data->adaptive_spillable;
        /// The records of the finished producers go to disk before a running producer gives up its own.
        spillables = {&adaptive_spillable->spillable, &spillable};
    }

    /// `getMemoryStats` and `spill` see only `variants`, not the shared dictionary shards and the
    /// retired dictionary results. When the query may be spilled under memory pressure for a
    /// workload memory reservation, keep every producer on its own spillable table across
    /// dictionary switches.
    if (params->params.tmp_data_scope)
    {
        if (auto thread_group = CurrentThread::getGroup())
        {
            if (auto query_context = thread_group->query_context.lock())
            {
                const auto query_status = query_context->getProcessListElementSafe();
                spilling_under_memory_pressure = query_status && query_status->getMemoryReservation();
            }
        }
    }
}

AggregatingTransform::~AggregatingTransform() = default;

void AggregatingTransform::onCancel() noexcept
{
    dictionary_backpressure->cancel();
}

size_t AggregatingTransform::getGeneratingStepGroup() const
{
    /// After consumption finishes, this transform generates the child processors that perform
    /// the merge / final part of aggregation. Those children belong to the generating stage,
    /// not to the AggregatingTransform's own (partial) aggregation stage.
    return static_cast<size_t>(AggregatingStep::AggregatingStage::FinalAggregation);
}

IProcessor::Status AggregatingTransform::prepare()
{
    /// There are one or two input ports.
    /// The first one is used at aggregation step, the second one - while reading merged data from ConvertingAggregated

    auto & output = outputs.front();
    /// Last output is current. All other outputs should already be closed.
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

    /// Finish data processing, prepare to generating.
    if (is_consume_finished && !is_generate_initialized.test())
    {
        /// Close input port in case max_rows_to_group_by was reached but not all data was read.
        inputs.front().close();

        return Status::Ready;
    }

    if (is_generate_initialized.test() && !is_pipeline_created && !processors.empty())
        return Status::UpdatePipeline;

    /// Only possible while consuming.
    if (read_current_chunk)
        return Status::Ready;

    /// Get chunk from input.
    if (input.isFinished())
    {
        if (is_consume_finished)
        {
            output.finish();
            /// input.isFinished() means that merging is done. Now we can release our reference to aggregation states.
            /// TODO: there is another case, when output port is getting closed first.
            /// E.g. `select ... group by x limit 10`, if it was two-level aggregation and first few buckets contained already enough rows
            /// limit will stop merging. It turned out to be not trivial to both release aggregation states and ensure that
            /// ManyAggregatedData holds the last references to them to trigger parallel destruction in its dtor. Will work on that.
            many_data.reset();
            return Status::Finished;
        }

        /// Finish data processing and create another pipe.
        is_consume_finished = true;
        return Status::Ready;
    }

    if (!input.hasData())
    {
        input.setNeeded();
        return Status::NeedData;
    }

    if (is_consume_finished)
        input.setNeeded();

    current_chunk = input.pull(/*set_not_needed = */ !is_consume_finished);
    read_current_chunk = true;

    if (is_consume_finished)
    {
        output.push(std::move(current_chunk));
        read_current_chunk = false;
        return Status::PortFull;
    }

    return Status::Ready;
}

void AggregatingTransform::work()
{
    if (is_consume_finished)
    {
        initGenerate();
    }
    else
    {
        try
        {
            consume(std::move(current_chunk));
        }
        catch (...)
        {
            /// An exception can abandon queued fragments. Wake peers before propagating it.
            dictionary_backpressure->cancel();
            throw;
        }
        if (is_consume_finished)
            dictionary_backpressure->cancel();
        else if (dictionary_sharding_enabled && !dictionary_backpressure->wait())
            is_consume_finished = true;
        read_current_chunk = false;
    }
}

void AggregatingTransform::updatePipeline(PipelineUpdate & update)
{
    if (processors.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can not updatePipeline in AggregatingTransform. This is a bug.");
    update.to_add = std::move(processors);

    auto & out = update.to_add.back()->getOutputs().front();
    inputs.emplace_back(out.getHeader(), this);
    connect(out, inputs.back());
    is_pipeline_created = true;
    for (auto & proc : update.to_add)
        proc->inheritQueryPlanStepFromParent(*this, getGeneratingStepGroup());
}

void AggregatingTransform::consume(Chunk chunk)
{
    const UInt64 num_rows = chunk.getNumRows();

    if (num_rows == 0 && params->params.empty_result_for_aggregation_by_empty_set)
        return;

    if (!is_consume_started)
    {
        LOG_TRACE(log, "Aggregating");
        is_consume_started = true;
    }
    if (rows_before_aggregation)
        rows_before_aggregation->add(num_rows);
    src_rows += num_rows;
    src_bytes += chunk.bytes();

    /// The kept-keys cutoff froze in another stream: restrict this stream's hash table to the
    /// kept keys before consuming more rows (see ManyAggregatedData::SharedKeptKeys). Once the
    /// cutoff is applied, `no_more_keys` stays set, so this fires at most once per stream.
    const auto & shared_kept_keys = many_data->shared_kept_keys;
    if (shared_kept_keys && !no_more_keys && shared_kept_keys->frozen.load(std::memory_order_acquire))
        applySharedKeptKeysCutoff(/*may_freeze=*/false);

    const bool had_no_more_keys = no_more_keys;

    if (params->params.only_merge)
    {
        materializeChunk(chunk);
        if (!params->aggregator.mergeOnBlock(chunk.detachColumns(), num_rows, false, variants, no_more_keys, is_cancelled))
            is_consume_finished = true;
    }
    else
    {
        Columns columns = chunk.detachColumns();
        /// `skip_merging` requires complete groups in each producer's result. Shards from
        /// different dictionaries can contain partial results for the same key.
        const bool can_use_dictionary_shards
            = !skip_merging && (!adaptive_context || adaptive_context->isBaseline() || variants.empty());
        /// Keep one shard-count snapshot for this chunk, even if another producer grows it
        /// while the chunk is being partitioned or its leases are being drained.
        size_t num_dictionary_shards = current_dictionary_shards
            ? current_dictionary_shards->num_shards.load(std::memory_order_acquire) : 1;
        IColumn::Selector dictionary_shard_selector;
        auto dictionary = can_use_dictionary_shards
            ? params->aggregator.getSingleLowCardinalityDictionaryForBlock(columns, num_dictionary_shards, dictionary_shard_selector)
            : nullptr;
        if (dictionary)
        {
            /// Dictionary indexes are local to one verified `MergeTree` part: keep this producer on
            /// the baseline path while it uses the bounded shared tables for that dictionary.
            if (adaptive_context && !adaptive_context->isBaseline())
                adaptive_context->standDown();

            const bool dictionary_changed
                = previous_single_dictionary && previous_single_dictionary != dictionary.get();
            if (dictionary_changed)
            {
                ProfileEvents::increment(ProfileEvents::AggregationSingleLowCardinalityDictionarySwitches);
                dictionary_sharding_enabled = !spilling_under_memory_pressure;
            }
            previous_single_dictionary = dictionary.get();

            if (!dictionary_sharding_enabled)
            {
                if (!params->aggregator.executeOnBlock(
                        std::move(columns),
                        0,
                        num_rows,
                        variants,
                        key_columns,
                        aggregate_columns,
                        no_more_keys,
                        adaptive_context.get(),
                        &is_cancelled))
                    is_consume_finished = true;
                return;
            }

            if (!current_dictionary_shards || current_dictionary_shards->dictionary.get() != dictionary.get())
            {
                if (!retireCurrentDictionary())
                {
                    is_consume_finished = true;
                    return;
                }
                current_dictionary_shards = &many_data->acquireDictionaryAggregationShards(dictionary);
                const size_t new_num_shards = current_dictionary_shards->num_shards.load(std::memory_order_acquire);
                if (new_num_shards != num_dictionary_shards && new_num_shards > 1)
                {
                    auto shard_dictionary = params->aggregator.getSingleLowCardinalityDictionaryForBlock(
                        columns, new_num_shards, dictionary_shard_selector);
                    if (shard_dictionary.get() != dictionary.get())
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "LowCardinality dictionary changed while selecting aggregation shards");
                }
                num_dictionary_shards = new_num_shards;
            }
            auto & dictionary_shards = *current_dictionary_shards;

            if (num_dictionary_shards == 1)
            {
                auto retained_dictionaries = dictionary_backpressure->retainDictionaries({&columns, 1}, dictionary.get());
                const size_t bytes = ManyAggregatedData::DictionaryAggregationBackpressure::getBlockBytes(columns);
                dictionary_backpressure->add(bytes);
                auto lease = many_data->enqueueDictionaryAggregationBlock(
                    dictionary_shards,
                    0,
                    std::move(columns),
                    num_rows,
                    bytes,
                    std::move(retained_dictionaries));
                if (lease && !executeDictionaryAggregationLease(std::move(lease)))
                    is_consume_finished = true;
                return;
            }

            VectorWithMemoryTracking<size_t> shard_sizes(num_dictionary_shards);
            for (const size_t shard : dictionary_shard_selector)
                ++shard_sizes[shard];

            VectorWithMemoryTracking<ColumnUInt64::MutablePtr> shard_row_indexes;
            shard_row_indexes.resize(num_dictionary_shards);
            for (size_t shard = 0; shard < num_dictionary_shards; ++shard)
                if (shard_sizes[shard] != 0)
                    shard_row_indexes[shard] = ColumnUInt64::create(shard_sizes[shard]);

            VectorWithMemoryTracking<size_t> shard_offsets(num_dictionary_shards);
            for (size_t row = 0; row < num_rows; ++row)
            {
                const size_t shard = dictionary_shard_selector[row];
                shard_row_indexes[shard]->getData()[shard_offsets[shard]++] = row;
            }

            VectorWithMemoryTracking<Columns> shard_columns(num_dictionary_shards);
            for (auto & shard : shard_columns)
                shard.reserve(columns.size());
            for (auto & column : columns)
            {
                for (size_t shard = 0; shard < num_dictionary_shards; ++shard)
                    if (shard_sizes[shard] != 0)
                        shard_columns[shard].push_back(column->index(*shard_row_indexes[shard], 0));
                column.reset();
            }
            columns.clear();
            shard_row_indexes.clear();
            dictionary_shard_selector.clear();

            /// Collect the resulting dictionaries: indexing nested columns can rebuild private ones.
            auto retained_dictionaries = dictionary_backpressure->retainDictionaries(shard_columns, dictionary.get());

            const size_t shard_mask = num_dictionary_shards - 1;
            const size_t first_shard = dictionary_shard_offset & shard_mask;
            dictionary_shard_offset = (first_shard + 1) & shard_mask;
            VectorWithMemoryTracking<ManyAggregatedData::DictionaryAggregationLease> leases;
            leases.reserve(num_dictionary_shards);
            VectorWithMemoryTracking<size_t> shard_bytes(num_dictionary_shards);
            size_t total_bytes = 0;
            for (size_t shard = 0; shard < num_dictionary_shards; ++shard)
            {
                if (shard_sizes[shard] == 0)
                    continue;
                shard_bytes[shard] = ManyAggregatedData::DictionaryAggregationBackpressure::getBlockBytes(shard_columns[shard]);
                total_bytes += shard_bytes[shard];
            }
            /// Charge once per input chunk, before publishing any fragments to their owners.
            dictionary_backpressure->add(total_bytes);
            for (size_t shard_index = 0; shard_index < num_dictionary_shards; ++shard_index)
            {
                const size_t shard = (first_shard + shard_index) & shard_mask;
                const size_t shard_rows = shard_sizes[shard];
                if (shard_rows == 0)
                    continue;

                auto lease = many_data->enqueueDictionaryAggregationBlock(
                    dictionary_shards,
                    shard,
                    std::move(shard_columns[shard]),
                    shard_rows,
                    shard_bytes[shard],
                    retained_dictionaries);
                if (lease)
                    leases.push_back(std::move(lease));
            }
            retained_dictionaries.reset();

            for (size_t lease_index = 0; lease_index < leases.size(); ++lease_index)
            {
                if (!executeDictionaryAggregationLease(std::move(leases[lease_index])))
                {
                    is_consume_finished = true;
                    for (++lease_index; lease_index < leases.size(); ++lease_index)
                        many_data->releaseDictionaryAggregationShard(leases[lease_index]);
                    break;
                }
            }
        }
        else
        {
            /// Same restriction as on a dictionary switch: the shards are invisible to `spill`.
            if (!spilling_under_memory_pressure)
                dictionary_sharding_enabled |= previous_single_dictionary != nullptr;
            previous_single_dictionary = nullptr;
            if (!retireCurrentDictionary())
            {
                is_consume_finished = true;
                return;
            }
            if (!params->aggregator.executeOnBlock(
                    std::move(columns),
                    0,
                    num_rows,
                    variants,
                    key_columns,
                    aggregate_columns,
                    no_more_keys,
                    adaptive_context.get(),
                    &is_cancelled))
                is_consume_finished = true;
        }
    }

    /// This stream is the first to exceed `max_rows_to_group_by` (`checkLimits` has just set
    /// `no_more_keys`): publish the kept key set and restrict this stream to it. All the rows
    /// consumed so far, including the chunk above, were aggregated normally.
    if (no_more_keys && !had_no_more_keys)
    {
        if (shared_kept_keys)
            applySharedKeptKeysCutoff(/*may_freeze=*/true);
        else
            capturePerStreamKeptKeysSeed();
    }
}

bool AggregatingTransform::retireCurrentDictionary()
{
    if (!current_dictionary_shards)
        return true;

    auto retired = many_data->releaseDictionaryAggregationShards(*std::exchange(current_dictionary_shards, nullptr));
    if (!retired)
        return true;

    /// A producer never changes registrations while it owns a lease. Thus the last user
    /// sees fully drained shards, without acquiring their queue mutexes. A later reader of
    /// the same dictionary can already create a new entry while this one is being retired.
    for (auto & shard : retired->shards)
    {
        if (!shard)
            continue;
        chassert(!shard->is_processing && shard->pending_blocks.empty() && shard->pending_bytes == 0);
        auto source = std::move(shard->variants);
        if (!source || !source->hasData())
            continue;
        if (is_cancelled)
            return false;

        if (!dictionary_aggregation_result)
            dictionary_aggregation_result = std::make_shared<AggregatedDataVariants>();
        dictionary_aggregation_result->top_k_heap_ever_rejected |= source->topKHeapEverRejected();

        /// Convert before destroying the source: the chunks take ownership of its aggregate
        /// states and arenas. The merge copies those states into the producer's value-keyed
        /// table rather than retaining one arena per retired dictionary. It also applies the
        /// normal external-aggregation threshold to that table.
        auto chunks = params->aggregator.convertToChunks(*source, /*final=*/false);
        source.reset();
        for (auto & chunk : chunks)
        {
            const size_t rows = chunk.chunk.getNumRows();
            if (rows == 0)
                continue;
            if (is_cancelled)
                return false;

            auto columns = chunk.chunk.detachColumns();
            /// The sole grouping key is first in the merge layout. Keep `mergeOnBlock` caches
            /// bounded by this chunk, preserving key encodings with `insertData`: `cutAndCompact`
            /// canonicalizes distinct `NaN` payloads in legacy dictionaries and would merge their states.
            const auto & key_column = assert_cast<const ColumnLowCardinality &>(*columns[0]);
            if (key_column.isSharedDictionary())
            {
                auto compact_key = key_column.cloneEmpty();
                compact_key->reserve(rows);
                for (size_t row = 0; row < rows; ++row)
                {
                    if (key_column.isNullAt(row))
                        compact_key->insertDefault();
                    else
                    {
                        auto key = key_column.getDataAt(row);
                        compact_key->insertData(key.data(), key.size());
                    }
                }
                columns[0] = std::move(compact_key);
            }

            if (!params->aggregator.mergeOnBlock(
                    std::move(columns), rows, chunk.is_overflows, *dictionary_aggregation_result, no_more_keys, is_cancelled))
                return false;
        }
    }

    return true;
}

bool AggregatingTransform::executeDictionaryAggregationLease(ManyAggregatedData::DictionaryAggregationLease lease)
{
    SCOPE_EXIT({ many_data->releaseDictionaryAggregationShard(lease); });

    if (FailPointInjection::hasAnyFailPointBeenRegistered())
    {
        FailPointInjection::pauseFailPoint(FailPoints::dictionary_aggregation_before_drain);
        fiu_do_on(FailPoints::dictionary_aggregation_throw_before_drain,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure before draining a dictionary aggregation shard");
        });
    }

    while (true)
    {
        for (const auto & block : lease.blocks)
        {
            if (is_cancelled.load(std::memory_order_relaxed))
                return false;

            const bool should_continue = params->aggregator.executeOnBlock(
                block.columns,
                0,
                block.rows,
                *lease.variants,
                key_columns,
                aggregate_columns,
                no_more_keys,
                adaptive_context.get(),
                /*is_dictionary_shard=*/true,
                &is_cancelled);

            if (!should_continue)
                return false;
        }

        if (is_cancelled.load(std::memory_order_relaxed))
            return false;

        if (!many_data->continueDictionaryAggregationShard(lease))
            return true;
    }
}

void AggregatingTransform::capturePerStreamKeptKeysSeed()
{
    const auto & aggregator_params = params->params;

    /// Only for the cutoff of the trivial `GROUP BY ... LIMIT` optimization, which caps the
    /// stream at exactly `max_rows_to_group_by` keys and only lets a table already restricted to
    /// them spill, and only when the table can actually be flushed to disk: the seed is needed to
    /// re-fill it after the flush. Scheduler spills are possible even with
    /// `max_bytes_before_external_group_by` disabled.
    /// A plain `max_rows_to_group_by` cap keeps whatever the crossing block brought in and needs
    /// no rebuild, so there the `Aggregator` snapshots the keys during the flush itself.
    if (!aggregator_params.shared_kept_keys_for_overflow_any || !aggregator_params.tmp_data_scope)
        return;

    /// Already captured — the flag stays set for the rest of the aggregation.
    if (variants.restricted_to_kept_keys || variants.empty())
        return;

    const auto & aggregator = params->aggregator;

    /// The table holds exactly the keys this stream kept, so rebuilding it around them changes
    /// nothing but hands the seed to the `Aggregator`. It happens once, on a table of about
    /// `max_rows_to_group_by` keys, which is the LIMIT of the query.
    auto own_chunks = aggregator.convertToChunks(variants, /*final=*/false);
    auto seed = std::make_shared<const Block>(buildKeptKeysSeedBlock(
        own_chunks, params->getCustomHeader(/*final_=*/false), aggregator_params.keys_size, aggregator_params.max_rows_to_group_by));
    rebuildVariantsToKeptKeys(aggregator, variants, std::move(seed), std::move(own_chunks), is_cancelled);
}

void AggregatingTransform::applySharedKeptKeysCutoff(bool may_freeze)
{
    auto & shared = *many_data->shared_kept_keys;
    const auto & aggregator = params->aggregator;

    if (may_freeze)
    {
        /// Claim the freeze before dismantling the hash table (see
        /// `Aggregator::Params::SharedKeptKeysControl`). When a stream has spilled to disk
        /// first, the cutoff is abandoned for the whole aggregation and `checkLimits` no
        /// longer caps the tables: no rows have been dropped yet, so reset the flag and
        /// continue aggregating without the restriction. When another stream claimed the
        /// freeze first, fall through and apply its kept keys (the mutex below waits for
        /// the seed publication).
        const auto & control = aggregator.getParams().shared_kept_keys_control;
        if (control && !control->tryFreeze() && control->isAbandoned())
        {
            no_more_keys = false;
            return;
        }
    }

    /// Move this stream's accumulated states out of the hash table. The chunks keep the states
    /// alive (and destroy the dropped ones) while the table is rebuilt around the kept keys.
    Aggregator::AggregatedChunks own_chunks;
    if (!variants.empty())
        own_chunks = aggregator.convertToChunks(variants, /*final=*/false);

    if (may_freeze)
    {
        std::lock_guard lock(shared.mutex);
        if (!shared.frozen.load(std::memory_order_relaxed))
        {
            /// The `Aggregator` re-seeds a table emptied by an external-aggregation spill from
            /// this block (see `Aggregator::Params::SharedKeptKeysControl`), so every stream
            /// shares it through `AggregatedDataVariants::kept_keys_seed`.
            shared.seed = std::make_shared<const Block>(buildKeptKeysSeedBlock(
                own_chunks, params->getCustomHeader(/*final_=*/false), aggregator.getParams().keys_size, aggregator.getParams().max_rows_to_group_by));
            shared.frozen.store(true, std::memory_order_release);
            LOG_TRACE(log, "Froze a shared set of {} kept keys for the GROUP BY LIMIT cutoff", shared.seed->rows());
        }
    }

    rebuildVariantsToKeptKeys(aggregator, variants, shared.seed, std::move(own_chunks), is_cancelled);
    shared.applied[variant_index] = 1;
    no_more_keys = true;
}

ProcessorMemoryStats AggregatingTransform::getMemoryStats() const
{
    /// Reclaimable only while the table is still being filled and can be written out as two-level. The staged records
    /// of an adaptive producer are reclaimable as well, and need no reservation for their write.
    if (is_consume_finished || !params->params.tmp_data_scope)
        return {};
    ProcessorMemoryStats res;
    if (variants.hasData() && params->aggregator.canSpill(variants))
    {
        res.spillable_memory_bytes = variants.memoryUsage();
        res.need_reserved_memory_bytes = variants.isTwoLevel() ? /* negligible */ 0 : res.spillable_memory_bytes;
    }
    if (adaptive_context)
        res.spillable_memory_bytes += static_cast<Int64>(adaptive_context->stagedBytes());
    return res;
}

size_t AggregatingTransform::spill(size_t at_least_bytes)
{
    if (!getMemoryStats().spillable_memory_bytes)
        return 0;

    /// Another producer may have frozen the kept keys while this one was idle.
    if (const auto & shared = many_data->shared_kept_keys;
        shared && !no_more_keys && shared->frozen.load(std::memory_order_acquire))
        applySharedKeptKeysCutoff(/*may_freeze=*/false);

    if (adaptive_context)
        return params->aggregator.spillAdaptiveProducer(variants, *adaptive_context, no_more_keys, at_least_bytes);
    return params->aggregator.spill(variants, no_more_keys);
}

void AggregatingTransform::initGenerate()
{
    if (is_generate_initialized.test_and_set())
        return;

    /// If there was no data, and we aggregate without keys, and we must return single row with the result of empty aggregation.
    /// To do this, we pass a block with zero rows to aggregate.
    if (variants.empty() && params->params.keys_size == 0 && !params->params.empty_result_for_aggregation_by_empty_set)
    {
        if (params->params.only_merge)
            params->aggregator.mergeOnBlock(getInputs().front().getHeader().getColumns(), 0, false, variants, no_more_keys, is_cancelled);
        else
            params->aggregator.executeOnBlock(
                getInputs().front().getHeader().getColumns(), 0, 0, variants, key_columns, aggregate_columns, no_more_keys,
                /* adaptive= */ nullptr);
    }

    double elapsed_seconds = watch.elapsedSeconds();
    size_t rows = variants.sizeWithoutOverflowRow();

    LOG_TRACE(log, "Aggregated. {} to {} rows (from {}) in {:.3f} sec. ({:.3f} rows/sec., {}/sec.)",
        src_rows, rows, ReadableSize(src_bytes),
        elapsed_seconds, static_cast<double>(src_rows) / elapsed_seconds,
        ReadableSize(static_cast<double>(src_bytes) / elapsed_seconds));

    /// Only a table restricted to the kept keys may be flushed to a temporary file while the
    /// cutoff holds, so apply it before the flush below (see ManyAggregatedData::SharedKeptKeys).
    /// A spill under the cutoff can only happen after the freeze, so whenever there is temporary
    /// data to join, the freeze is already visible here.
    if (const auto & shared = many_data->shared_kept_keys;
        shared && !no_more_keys && !variants.empty() && shared->frozen.load(std::memory_order_acquire))
        applySharedKeptKeysCutoff(/*may_freeze=*/false);

    if (params->aggregator.hasTemporaryData())
    {
        if (variants.isConvertibleToTwoLevel())
            variants.convertToTwoLevel();

        /// Flush data in the RAM to disk also. It's easier than merging on-disk and RAM data.
        /// A table that already spilled keeps its type with zero rows; writing it again would
        /// produce an empty part per producer.
        if (variants.hasData())
            params->aggregator.writeToTemporaryFile(variants);
    }

    /// Hand this thread's staged records and count bins over before the finish barrier below: the
    /// last finisher assembles the merge assuming the session holds every producer's contribution.
    if (adaptive_context)
        params->aggregator.finishAdaptiveProducer(variants, *adaptive_context);

    if (many_data->num_finished.fetch_add(1) + 1 < many_data->num_producers)
    {
        /// Note: we reset aggregation state here to release memory earlier.
        /// It might cause extra memory usage for complex queries othervise.
        many_data.reset();
        return;
    }

    /// Keep each producer's final dictionary registered through the barrier. There are at
    /// most `num_producers` such dictionaries, and their tables can use the parallel final
    /// merge instead of making the last reader merge all the final dictionary's shards.
    many_data->collectDictionaryAggregationVariants();

    /// The merge reads the handed-over records from here on.
    if (many_data->adaptive_session)
        many_data->adaptive_session->endHandedOverSpills();

    /// If the kept-keys cutoff froze, restrict the variants of the streams that finished
    /// consuming before discovering the freeze: they still hold arbitrary keys whose merged
    /// values would be undercounted (see ManyAggregatedData::SharedKeptKeys). All the streams
    /// have finished consuming at this point (`num_finished`), so the variants are ours.
    if (const auto & shared = many_data->shared_kept_keys; shared && shared->frozen.load(std::memory_order_acquire))
    {
        for (size_t i = 0; i < many_data->variants.size(); ++i)
        {
            auto & variant = *many_data->variants[i];
            if (shared->applied[i] || variant.empty())
                continue;
            /// Use the aggregator that built the variant: mixed pipelines of aggregate
            /// projections aggregate raw and pre-aggregated parts with two different ones.
            const Aggregator & builder = variant.aggregator ? *variant.aggregator : params->aggregator;
            auto own_chunks = builder.convertToChunks(variant, /*final=*/false);
            rebuildVariantsToKeptKeys(builder, variant, shared->seed, std::move(own_chunks), is_cancelled);
            shared->applied[i] = 1;
        }
    }

    const bool adaptive_engaged = adaptive_context && adaptive_context->session->engaged();

    /// In the case of two different aggregators existing simultaneously due to a mixed pipeline of aggregate projections,
    /// it is necessary to check whether any of the aggregators contains temporary data.
    auto aggregator_has_temporary_data = [&]()
    {
        return params->aggregator.hasTemporaryData()
            || std::any_of(
                params->aggregator_list_ptr->begin(),
                params->aggregator_list_ptr->end(),
                [](const Aggregator & aggregator) { return aggregator.hasTemporaryData(); });
    };

    /// The external merge bypasses `prepareVariantsToMerge`, which is where the adaptive verdict of the run is
    /// normally recorded.
    if (adaptive_engaged && aggregator_has_temporary_data())
        params->aggregator.recordAdaptiveStagingVerdict(*adaptive_context->session);

    /// The pruning also serves an aggregation in which no producer froze: it takes the adaptive merge to prune.
    if (adaptive_context)
        params->aggregator.prepareAdaptiveTopK(
            *adaptive_context->session,
            many_data->variants.size(),
            /*external_merge=*/aggregator_has_temporary_data(),
            /*collects_statistics=*/updater != nullptr);
    const bool bucket_merge = adaptive_context && adaptive_context->session->mergesByBuckets();

    if (!aggregator_has_temporary_data())
    {
        if (!skip_merging)
        {
            AdaptiveAggregationSession * session = adaptive_context ? adaptive_context->session.get() : nullptr;
            const bool hash_table_sizes_are_representative
                = !many_data->has_created_dictionary_shards.load(std::memory_order_relaxed);
            auto prepared_data = params->aggregator.prepareVariantsToMerge(
                std::move(many_data->variants),
                is_cancelled,
                session,
                /*require_stable_bucket_hash=*/!params->final,
                hash_table_sizes_are_representative);
            if (is_cancelled.load(std::memory_order_relaxed))
                return;

            auto prepared_data_ptr = std::make_shared<ManyAggregatedDataVariants>(std::move(prepared_data));
            /// A merge of the tables takes at most one thread per table, and each producer filled one. The
            /// adaptive bucket merge is not bound by the tables: its sources claim runs of buckets in turn,
            /// and each takes its table and its arena per claim. Its work is the staged records, and a
            /// single aggregating stream can stage nearly every row it reads, so it takes the merge threads
            /// of the step, up to one per claim. The merge by cell index is not bound by the tables either: its
            /// workers claim the partitions of the indexes one by one (see
            /// `ConvertingAggregatedToChunksTransform::planPartitionMerge`), so it takes the merge threads of the
            /// step, up to one per partition.
            size_t merge_threads = many_data->num_producers;
            size_t buckets_per_claim = 1;
            if (bucket_merge)
            {
                buckets_per_claim = params->aggregator.adaptiveMergeBucketsPerClaim(
                    *adaptive_context->session,
                    params->final,
                    std::min(max_threads, ADAPTIVE_AGGREGATION_NUM_BUCKETS),
                    /*collects_statistics=*/updater != nullptr);
                merge_threads = ADAPTIVE_AGGREGATION_NUM_BUCKETS / buckets_per_claim;
            }
            else if (!prepared_data_ptr->empty() && params->aggregator.mergesByCellIndex(*prepared_data_ptr))
                merge_threads = prepared_data_ptr->front()->cellIndex().numPartitions();
            merge_threads = std::min(max_threads, merge_threads);
            /// The producers of the session estimated the merge work, also when none of them froze and the tables merge
            /// partition by partition.
            processors.emplace_back(std::make_shared<ConvertingAggregatedToChunksTransform>(
                params,
                std::move(prepared_data_ptr),
                merge_threads,
                output_streams,
                updater,
                bucket_merge ? adaptive_context->session : nullptr,
                buckets_per_claim,
                params->aggregator.parallelMergeThreshold(session, merge_threads)));
        }
        else
        {
            const bool hash_table_sizes_are_representative
                = !many_data->has_created_dictionary_shards.load(std::memory_order_relaxed);
            auto prepared_data = params->aggregator.prepareVariantsToMerge(
                std::move(many_data->variants),
                is_cancelled,
                /*adaptive_session=*/nullptr,
                /*require_stable_bucket_hash=*/!params->final,
                hash_table_sizes_are_representative);
            if (is_cancelled.load(std::memory_order_relaxed))
                return;

            Pipes pipes;
            for (auto & variant : prepared_data)
            {
                /// Converts hash tables to blocks with data (finalized or not).
                pipes.emplace_back(std::make_shared<ConvertingAggregatedToChunksSource>(params, variant, updater));
            }

            Pipe pipe = Pipe::unitePipes(std::move(pipes));
            if (!pipe.empty())
            {
                if (should_produce_results_in_order_of_bucket_number)
                {
                    /// Groups chunks with the same bucket_id and outputs them (as a vector of chunks) in order of bucket_id.
                    pipe.addTransform(std::make_shared<GroupingAggregatedTransform>(pipe.getHeader(), pipe.numOutputPorts(), params));
                    /// Outputs one chunk from group at a time in order of bucket_id.
                    pipe.addTransform(std::make_shared<FlattenChunksToMergeTransform>(pipe.getHeader(), params->getHeader()));
                }
                else
                {
                    /// If this is a final stage, we no longer have to keep chunks from different buckets into different chunks.
                    /// So now we can insert transform that will keep chunks size under control. It makes few times difference in exec time in some cases.
                    if (params->final)
                    {
                        pipe.addSimpleTransform(
                            [this](const SharedHeader & header)
                            {
                                /// Just a reasonable constant, matches default value for the setting `preferred_block_size_bytes`
                                static constexpr size_t oneMB = 1024 * 1024;
                                return std::make_shared<SimpleSquashingChunksTransform>(header, params->params.max_block_size, oneMB);
                            });
                    }
                    /// AggregatingTransform::updatePipeline expects single output port.
                    /// It's not a big problem because we do resize() to max_threads after AggregatingTransform.
                    pipe.resize(1);
                }
            }
            processors = Pipe::detachProcessors(std::move(pipe));
        }
    }
    else
    {
        if (updater)
            updater->markUnsupportedCase();

        /// If there are temporary files with partially-aggregated data on the disk,
        /// then read and merge them, spending the minimum amount of memory.

        ProfileEvents::increment(ProfileEvents::ExternalAggregationMerge);

        if (many_data->variants.size() > 1)
        {
            /// It may happen that some data has not yet been flushed,
            ///  because at the time thread has finished, no data has been flushed to disk, and then some were.
            for (auto & cur_variants : many_data->variants)
            {
                if (cur_variants->isConvertibleToTwoLevel())
                    cur_variants->convertToTwoLevel();

                if (cur_variants->hasData())
                    params->aggregator.writeToTemporaryFile(*cur_variants);
            }
        }

        size_t num_streams = 0;
        size_t compressed_size = 0;
        size_t uncompressed_size = 0;

        Pipes pipes;
        /// Merge external data from all aggregators used in query.
        for (auto & aggregator : *params->aggregator_list_ptr)
        {
            auto new_tmp_files = aggregator.detachTemporaryData();
            num_streams += new_tmp_files.size();

            for (auto & tmp_stream : new_tmp_files)
            {
                auto stat = tmp_stream.finishWriting();
                compressed_size += stat.compressed_size;
                uncompressed_size += stat.uncompressed_size;
                pipes.emplace_back(Pipe(std::make_unique<SourceFromNativeStream>(std::make_shared<const Block>(tmp_stream.getHeader()), tmp_stream.getReadStream())));
            }

            tmp_files.splice(tmp_files.end(), new_tmp_files);
        }

        /// The staged records of an engaged adaptive aggregation are not written out as parts: they join the merge as
        /// one source per merging thread, but no more than one per bucket, each merging its share of the buckets on
        /// demand.
        if (adaptive_engaged)
        {
            const auto destination
                = std::make_shared<ManyAggregatedDataVariants>(1, params->aggregator.createAdaptiveMergeDestination());
            const auto header = std::make_shared<const Block>(params->aggregator.getSpilledStatesHeader());
            const auto merged_groups = std::make_shared<std::atomic<size_t>>(0);
            const size_t num_sources = std::min(temporary_data_merge_threads, ADAPTIVE_AGGREGATION_NUM_BUCKETS);
            for (size_t first_bucket = 0; first_bucket < num_sources; ++first_bucket)
                pipes.emplace_back(Pipe(std::make_unique<AdaptiveStagedRecordsSource>(
                    header, params, adaptive_context->session, destination, merged_groups, first_bucket, num_sources)));
        }

        LOG_DEBUG(
            log,
            "Will merge {} temporary files of size {} compressed, {} uncompressed.",
            num_streams,
            ReadableSize(compressed_size),
            ReadableSize(uncompressed_size));

        auto pipe = Pipe::unitePipes(std::move(pipes));
        addMergingAggregatedMemoryEfficientTransform(
            pipe, params, temporary_data_merge_threads, /*should_produce_results_in_order_of_bucket_number=*/true);

        processors = Pipe::detachProcessors(std::move(pipe));
    }
}

}
