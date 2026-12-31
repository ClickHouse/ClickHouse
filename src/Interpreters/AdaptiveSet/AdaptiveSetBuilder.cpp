#include <Interpreters/AdaptiveSet/AdaptiveSetBuilder.h>

#include <Columns/ColumnVector.h>
#include <Core/Defines.h>
#include <Interpreters/AdaptiveSet/AdaptiveSet.h>
#include <Interpreters/AdaptiveSet/Builders/AdaptiveSetBuilderBase.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/BitmapSetBuild.h>
#include <Interpreters/AdaptiveSet/BufferedKeys.h>
#include <Interpreters/AdaptiveSet/Prefilter/RepeatFilter.h>
#include <Interpreters/AdaptiveSet/Prefilter/SharedKeyCache.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/DiskSetBuild.h>
#include <Interpreters/AdaptiveSet/Utils/DistinctKeyEstimator.h>
#include <Interpreters/AdaptiveSet/Encoding/FingerprintEncoding.h>
#include <Interpreters/AdaptiveSet/Encoding/FingerprintHashes.h>
#include <Interpreters/AdaptiveSet/Builders/FormPlan.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/PartitionedHashSetBuild.h>
#include <Interpreters/AdaptiveSet/Utils/RouteBuckets.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/SmallSetBuild.h>
#include <Interpreters/AdaptiveSet/Builders/ShortKeySetBuilder.h>
#include <Interpreters/DiskSet/Builder.h>
#include <Interpreters/DiskSet/RunBuilder.h>
#include <Processors/Chunk.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/ProfileEvents.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>

#include <atomic>
#include <limits>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
#include <string_view>
#include <variant>


namespace ProfileEvents
{
    extern const Event SetsSpilledToDisk;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// A set is small while the key columns of all the streams take at most this many bytes: the streams then
/// hold their chunks, and one thread fills the set from them (see `AdaptiveSetBuilder`, phase `Held`). The
/// bound counts bytes, not rows, because rows of different keys are very different work: 1 MiB holds
/// 262,144 `UInt32` keys or about 35,000 strings of 22 bytes. It is a constant rather than the cache size, so
/// that the same data takes the same path on every machine. A chunk counts the memory that its columns
/// allocate, which is what holding it keeps: a column can have room for far more rows than it has, as the
/// first column that `FilterTransform` filters, which keeps the room of the whole block. Such chunks end the
/// phase soon, and the fingerprints of their keys can still fill a small set.
constexpr size_t small_set_max_key_bytes = 1 << 20;

/// A held chunk counts this many bytes besides its key columns, for the objects of the chunk and of its
/// columns. So chunks whose columns take few bytes, such as constants or empty tuples, cannot pile up while
/// the set could still be small.
constexpr size_t held_chunk_overhead_bytes = 256;

/// Changes `total` by `after - before`, which can be negative.
void addChange(std::atomic<size_t> & total, size_t before, size_t after)
{
    if (after >= before)
        total.fetch_add(after - before, std::memory_order_relaxed);
    else
        total.fetch_sub(before - after, std::memory_order_relaxed);
}

/// Builds the keys of a `Set` from the chunks of several streams, and chooses how the set holds them once it
/// has seen all of them (see `IAdaptiveSetBuilder` for the order of the calls). Each stream keeps the keys of
/// its chunks in one phase after the other:
/// - `Held`: the chunks as they are, while the key columns of all the streams take at most
///   `small_set_max_key_bytes`. If they never take more, one thread fills a small set from them (see
///   `SmallSetBuild`), because for so few keys, routing them to buckets and then building the buckets on
///   several threads costs more than one thread inserting them into a table that fits its cache.
/// - `Routed`: the fingerprints of the keys (see `FingerprintEncoding`), with repeats dropped (see
///   `RepeatFilter`), in route buckets (see `BufferedKeys`). After all the streams finish, the fingerprints
///   that they kept fill a small set when they take at most `small_set_max_key_bytes`. Otherwise their bounds
///   and counts choose the form (see `planForm`), which threads build bucket by bucket.
/// - `Spilled`: under memory pressure, while the streams deliver or in `finishInput`, sorted runs on disk,
///   and the keys become a `DiskSet`. Once `finishInput` has chosen a form in memory, the build no longer
///   spills.
/// `finishInput` chooses the outcome, an `IFormBuild` whose stages build the form. Keys of 1 or 2 bytes take
/// `createShortKeySetBuilder` instead. `Hashes` is the hash policy of the kind of the fingerprints (see
/// `FingerprintHashes.h`).
template <typename Key, typename Hashes>
class AdaptiveSetBuilder final : public AdaptiveSetBuilderBase
{
    using Cache = SharedKeyCache<Key, Hashes>;

public:
    AdaptiveSetBuilder(SetPtr set_, FingerprintEncoding encoding_, size_t num_streams, size_t max_build_workers_)
        : AdaptiveSetBuilderBase(std::move(set_), std::move(encoding_), max_build_workers_)
        , shared_cache(num_streams, log)
        , streams(num_streams)
    {
    }

    void consumeImpl(size_t stream_index, Chunk chunk) override
    {
        const size_t chunk_bytes = chunk.allocatedBytes() + (chunk.getNumRows() ? held_chunk_overhead_bytes : 0);
        const size_t key_bytes = received_key_bytes.fetch_add(chunk_bytes, std::memory_order_relaxed) + chunk_bytes;

        Stream & stream = streams[stream_index];
        std::lock_guard lock(stream.mutex);
        if (auto * held = std::get_if<Held>(&stream.phase))
        {
            if (key_bytes <= small_set_max_key_bytes)
            {
                held->chunks.push_back(std::move(chunk));
                return;
            }
            routeHeldChunks(stream);
        }
        routeColumns(stream, chunk.getColumns());
    }

    void finishStream(size_t stream_index) override
    {
        Stream & stream = streams[stream_index];
        std::lock_guard lock(stream.mutex);
        if (spilling.load(std::memory_order_acquire))
        {
            spillStream(stream, spill_run_bytes);
            finishRuns(stream);
        }
        else
            finishAppending(stream);
    }

    std::unique_ptr<IFormBuild> chooseFormBuild() override
    {
        /// The bytes only grow, so when they are within the bound every stream still holds its chunks.
        if (received_key_bytes.load(std::memory_order_relaxed) <= small_set_max_key_bytes)
            return createSmallSetBuildFromChunks();

        routeHeldStreams();
        if (spilling.load(std::memory_order_relaxed))
            return finishSpilledInput();
        shared_cache.finish();

        /// Without fingerprints, every row had a `NULL` key, and `publish` leaves the set its empty table.
        BufferedFingerprintsWithStats<Key, Hashes> buffered = collectBufferedFingerprints();
        if (!buffered.count)
            return nullptr;

        /// The streams dropped the repeats of few keys, however much input came: these fill a small set,
        /// which fits them, rather than a partitioned set, which takes its smallest size for every bucket.
        if (buffered.count * sizeof(Key) <= small_set_max_key_bytes)
            return createSmallSetBuildFromBuffers(std::move(buffered));
        const FormPlan plan = planForm<Key, Hashes>(buffered.stats);
        LOG_TRACE(
            log,
            "The streams computed {} fingerprints and buffer {}, of which about {} are distinct",
            buffered.input_count,
            buffered.count,
            buffered.stats.estimated_distinct);

        /// The form is the largest allocation of the build, and nothing of the build can spill once it
        /// exists. So the fingerprints go to disk when the form would take query memory past the spill
        /// threshold.
        if (set->isSpillNeededFor(buffered.bytes, plan.build_bytes))
        {
            startSpilling("the keys in their form would exceed the memory left under the spill threshold", /*requested=*/false);
            return finishSpilledInput();
        }

        auto form_build = createFormBuild(std::move(buffered), plan);
        LOG_TRACE(log, "The keys are built as {}", form_build->name());
        return form_build;
    }

    void releaseStreams() override { decltype(streams){}.swap(streams); }

    [[nodiscard]] ProcessorMemoryStats getMemoryStats() const override
    {
        if (!set->getSpillScope())
            return {};

        /// `finishInput` hands the disk builder over only after this report (see `memory_report_mutex`).
        std::shared_lock lock(memory_report_mutex);
        if (input_finished)
            return {};

        /// An automatic spill drains only the stream that trips the threshold, so the buffers of the other
        /// streams stay spillable. Once the streams spill, so do the runs that they sort and the runs that
        /// wait for a write.
        size_t bytes = buffered_bytes.load(std::memory_order_relaxed)
            + run_bytes.load(std::memory_order_relaxed) + shared_cache.allocatedBytes();
        if (spilling.load(std::memory_order_acquire))
            bytes += disk_set_builder->getBytesInMemoryRuns();
        if (!bytes)
            return {};

        /// A spill that the scheduler requests writes its runs whatever the query memory, as `Set::spill`
        /// does.
        ProcessorMemoryStats stats;
        stats.spillable_memory_bytes = bytes;
        stats.need_reserved_memory_bytes = set->estimateMemoryToSpillKeys(encoding.getBytes(), /*requested=*/true);
        return stats;
    }

    size_t spill() override
    {
        std::unique_lock request_lock(spill_request_mutex, std::try_to_lock);
        if (!request_lock.owns_lock())
            return 0;
        const size_t bytes = getMemoryStats().spillable_memory_bytes;
        if (!bytes)
            return 0;

        startSpilling("memory scheduler request", /*requested=*/true);
        for (auto & stream : streams)
        {
            std::lock_guard lock(stream.mutex);

            /// A run builder takes the memory of a whole run with its first keys, so a request to free memory
            /// sizes the run to what the stream buffers, and drops the builder once its run is handed over.
            spillStream(stream, std::min(spill_run_bytes, bufferedBytes(stream)));
            finishRuns(stream);
            if (auto * spilled = std::get_if<Spilled>(&stream.phase))
            {
                const size_t bytes_before = runBytes(stream);
                spilled->run_builder.reset();
                accountRunBytes(stream, bytes_before);
            }
        }

        /// The reservation expects to reclaim memory when this job returns, so the runs below the normal
        /// write size go to disk too. The runs that another stream took to write at this moment are freed
        /// when its write ends.
        disk_set_builder->flushSortedRuns();
        return bytes;
    }

private:
    /// The phases of a stream (see the comment of the class).
    struct Held
    {
        Chunks chunks;
    };

    /// The first fingerprints create the stream's filter and buckets. Only the filter is released at
    /// the end of the stream. Other streams can still find this stream's keys in the shared cache,
    /// which points into the buckets for wide keys.
    struct Routed
    {
        std::unique_ptr<RepeatFilter<Key, Hashes>> filter;
        std::unique_ptr<BufferedKeys<Key, Hashes>> keys;

        void append(std::span<const Key> fingerprints, Cache & cache)
        {
            if (!keys)
            {
                filter = std::make_unique<RepeatFilter<Key, Hashes>>(cache);
                keys = std::make_unique<BufferedKeys<Key, Hashes>>();
            }
            filter->append(fingerprints, *keys);
        }

        /// Counts the bytes in the buckets and any keys still in the local set.
        [[nodiscard]] size_t getByteCount() const
        {
            return (keys ? keys->getByteCount() : 0) + (filter ? filter->getByteCount() : 0);
        }

        /// Whether the stream kept no fingerprint.
        [[nodiscard]] bool empty() const
        {
            return (!keys || !keys->getKeyCount()) && (!filter || !filter->getLocalDistinctCount());
        }

        /// Moves the remaining local keys to the buckets after the last append.
        void finishAppending()
        {
            if (!keys)
                return;
            filter->finish(*keys);
            filter.reset();
            keys->finishAppending();
        }

        /// Passes the stream's fingerprints to `consume` in spans of at most `max_rows`. A spill during
        /// input takes local keys directly, without copying them to the buckets. After `finishAppending`
        /// only the buckets remain. The caller guarantees that the stream kept some fingerprints.
        template <typename Consume>
        void drain(size_t max_rows, Consume && consume)
        {
            if (filter)
            {
                filter->drainLocalKeys(max_rows, consume);
                filter.reset();
            }
            keys->drain(max_rows, consume);
        }
    };

    struct Spilled
    {
        /// The run that the stream sorts, so that the streams sort and hand their runs over in parallel (see
        /// `DiskSetBuilder::addSortedRun`). Created by the first fingerprints after the stream handed its
        /// last run over.
        std::optional<DiskSetRunBuilder<Key>> run_builder;
    };

    /// What one stream keeps. Only the transform of the stream touches it while the streams deliver, under
    /// `mutex`, which a spill request of the memory scheduler takes too.
    struct Stream
    {
        std::mutex mutex;
        std::variant<Held, Routed, Spilled> phase;

        /// The fingerprints that the stream computed, before its `RepeatFilter` dropped repeats.
        size_t input_fingerprints = 0;

        /// Whether the stream skips the hashes of rows that repeat the row before them (see
        /// `FingerprintEncoding::RepeatSkipping`).
        FingerprintEncoding::RepeatSkipping repeat_skipping;
    };

    /// Returns the bytes of the fingerprints that `stream` buffers: in its buckets, and in the set of its
    /// filter.
    static size_t bufferedBytes(const Stream & stream)
    {
        const auto * routed = std::get_if<Routed>(&stream.phase);
        return routed ? routed->getByteCount() : 0;
    }

    /// Returns the bytes of the run that `stream` sorts after it spilled.
    static size_t runBytes(const Stream & stream)
    {
        const auto * spilled = std::get_if<Spilled>(&stream.phase);
        return spilled && spilled->run_builder ? spilled->run_builder->allocatedBytes() : 0;
    }

    /// Routes the chunks of the streams that finished while the set could still be small. They take at most
    /// `small_set_max_key_bytes` together, because `received_key_bytes` counted all of them.
    void routeHeldStreams()
    {
        for (auto & stream : streams)
        {
            if (!std::holds_alternative<Held>(stream.phase))
                continue;
            routeHeldChunks(stream);
            if (!spilling.load(std::memory_order_relaxed))
                finishAppending(stream);
        }
    }

    /// The caller guarantees that every stream has routed its chunks and that the keys stay in memory.
    BufferedFingerprintsWithStats<Key, Hashes> collectBufferedFingerprints()
    {
        BufferedFingerprintsWithStats<Key, Hashes> buffered;
        DistinctKeyEstimator estimator;

        /// With bounds, the range starts empty and the streams widen it. Without, every fingerprint lies
        /// between 0 and the largest `Key`.
        buffered.stats.min = tracks_bounds<Key, Hashes> ? std::numeric_limits<Key>::max() : Key{};
        buffered.stats.max = tracks_bounds<Key, Hashes> ? Key{} : std::numeric_limits<Key>::max();
        for (auto & stream : streams)
        {
            buffered.input_count += stream.input_fingerprints;
            const auto & keys = std::get<Routed>(stream.phase).keys;
            if (!keys)
                continue;
            estimator.merge(keys->getEstimator());
            buffered.count += keys->getKeyCount();
            if constexpr (tracks_bounds<Key, Hashes>)
            {
                buffered.stats.min = std::min(buffered.stats.min, keys->getMinKey());
                buffered.stats.max = std::max(buffered.stats.max, keys->getMaxKey());
            }
            buffered.streams.push_back(keys.get());
        }

        /// The buffered fingerprints are an upper bound of the distinct ones. The estimate gets no reserve,
        /// because the hash table expects to fill well below the share at which it moves to a larger array:
        /// an estimate a few percent low only makes it a little fuller.
        buffered.stats.estimated_distinct = std::min(estimator.getEstimate(), buffered.count);
        buffered.bytes = buffered_bytes.load(std::memory_order_relaxed);
        return buffered;
    }

    /// Returns the build of a small set from the chunks that every stream still holds (phase `Held`).
    std::unique_ptr<IFormBuild> createSmallSetBuildFromChunks()
    {
        return createSmallSetBuild([this](auto && consume_column)
        {
            for (auto & stream : streams)
            {
                Chunks & chunks = std::get<Held>(stream.phase).chunks;
                for (const auto & chunk : chunks)
                {
                    const ColumnPtr fingerprints = computeFingerprints(chunk.getColumns(), &stream.repeat_skipping);
                    const auto & data = assert_cast<const ColumnVector<Key> &>(*fingerprints).getData();
                    consume_column(std::span<const Key>(data.data(), data.size()));
                }
                chunks.clear();
            }
        });
    }

    /// Returns the build of a small set from the fingerprints that the streams buffer (phase `Routed`), which
    /// it frees bucket by bucket. The streams tracked their bounds and their distinct ones, so the build
    /// knows before its fill whether they are dense.
    std::unique_ptr<IFormBuild> createSmallSetBuildFromBuffers(BufferedFingerprintsWithStats<Key, Hashes> buffered)
    {
        return createSmallSetBuild(
            [stream_buffers = std::move(buffered.streams)](auto && consume_column)
            {
                for (auto * keys : stream_buffers)
                    keys->drain(DEFAULT_BLOCK_SIZE, consume_column);
            },
            buffered.stats);
    }

    /// Returns the build of a small set from the fingerprints that `for_each_column` passes (see
    /// `SmallSetBuild`), with `stats` when the streams have routed them.
    template <typename ForEachColumn>
    std::unique_ptr<IFormBuild> createSmallSetBuild(ForEachColumn for_each_column, std::optional<FingerprintStats<Key>> stats = {}) const
    {
        return std::make_unique<SmallSetBuild<Key, Hashes, ForEachColumn>>(
            std::move(for_each_column),
            set->limits.max_bytes ? set->limits.max_bytes : std::numeric_limits<size_t>::max(),
            std::move(stats));
    }

    /// Returns the build of the form that `plan` chose for the fingerprints of `buffered`.
    [[nodiscard]] std::unique_ptr<IFormBuild>
    createFormBuild(BufferedFingerprintsWithStats<Key, Hashes> buffered, const FormPlan & plan) const
    {
        if constexpr (tracks_bounds<Key, Hashes>)
        {
            if (plan.kind == FormPlan::Kind::Bitmap)
                return std::make_unique<BitmapSetBuild<Key, Hashes>>(
                    std::move(buffered.streams), buffered.stats.min, buffered.stats.max, buffered.bytes);
        }
        std::unique_ptr<IFormBuild> build;
        withCell<Key, Hashes>(plan.narrow, [&]<typename Cell>()
        {
            LOG_TRACE(log, "The hash table has {} regions of {} cells", plan.layout.num_regions, plan.layout.region_cells);
            build = std::make_unique<PartitionedHashSetBuild<Key, Cell, Hashes>>(
                std::move(buffered.streams), plan.layout, plan.hash_filter, buffered.stats.min, buffered.stats.max, buffered.bytes);
        });
        return build;
    }

    /// Routes the chunks that `stream` holds, and from then on the stream routes every chunk. The caller
    /// holds the mutex of the stream, or no stream is active.
    void routeHeldChunks(Stream & stream)
    {
        const Chunks chunks = std::move(std::get<Held>(stream.phase).chunks);
        stream.phase.template emplace<Routed>();
        for (const auto & chunk : chunks)
            routeColumns(stream, chunk.getColumns());
    }

    /// Updates the shared totals after a stream changes its buffers or its run.
    void accountBufferedBytes(const Stream & stream, size_t before) { addChange(buffered_bytes, before, bufferedBytes(stream)); }
    void accountRunBytes(const Stream & stream, size_t before) { addChange(run_bytes, before, runBytes(stream)); }

    /// Routes fingerprints to the buffers of the stream or to its runs. The caller holds the mutex of the
    /// stream, or no stream is active.
    void routeColumns(Stream & stream, const Columns & columns)
    {
        ColumnPtr fingerprints = computeFingerprints(columns, &stream.repeat_skipping);
        if (fingerprints->empty())
            return;

        const auto & fingerprint_data = assert_cast<const ColumnVector<Key> &>(*fingerprints).getData();
        if (spilling.load(std::memory_order_acquire))
        {
            spillStream(stream, spill_run_bytes);
            addToRuns(stream, fingerprint_data);
            return;
        }

        stream.input_fingerprints += fingerprint_data.size();
        const size_t bytes_before = bufferedBytes(stream);
        auto & routed = std::get<Routed>(stream.phase);
        routed.append(fingerprint_data, shared_cache);
        accountBufferedBytes(stream, bytes_before);

        /// The distinct keys of the stream bound those of the set from below. The bytes are checked on the
        /// final form, because a bitmap can hold a key in one bit.
        set->checkSizeLimits(routed.filter->getDistinctKeysLowerBound(), 0);

        /// Account for the current block and honor a spill before allocating the shared cache.
        if (set->isSpillNeededFor(buffered_bytes.load(std::memory_order_relaxed)))
        {
            startSpilling("query memory exceeds the spill threshold", /*requested=*/false);
            spillStream(stream, spill_run_bytes);
        }
        else
            routed.filter->mergeCacheSample();
    }

    /// Ends the appends of `stream`: the keys in the set of its filter move to its buckets. Different streams
    /// run it at the same time.
    void finishAppending(Stream & stream)
    {
        const size_t bytes_before = bufferedBytes(stream);
        if (auto * routed = std::get_if<Routed>(&stream.phase))
            routed->finishAppending();
        accountBufferedBytes(stream, bytes_before);
    }

    /// Creates the disk builder once, and sends all later fingerprints to it. `requested` tells whether the
    /// memory scheduler asked for the spill (see `Set::estimateMemoryToSpillKeys`).
    void startSpilling(std::string_view reason, bool requested)
    {
        std::lock_guard lock(start_spill_mutex);
        if (spilling.load(std::memory_order_relaxed))
            return;

        LOG_TRACE(
            log,
            "Switching the set of IN to external mode while it is built: {} (buffered fingerprints: {}, query memory: {}, "
            "spill threshold: {})",
            reason,
            formatReadableSizeWithBinarySuffix(buffered_bytes.load(std::memory_order_relaxed)),
            formatReadableSizeWithBinarySuffix(std::max<Int64>(0, getCurrentQueryMemoryUsage())),
            formatReadableSizeWithBinarySuffix(set->getSpillSettings().max_bytes_before_external_set));
        shared_cache.finish();
        disk_set_builder = set->createEmptyDiskSetBuilder(encoding.getBytes(), encoding.hasFixedSizeKeys(), requested);
        spill_run_bytes = disk_set_builder->getBytesInSortedRun(streams.size());
        spilling.store(true, std::memory_order_release);
        ProfileEvents::increment(ProfileEvents::SetsSpilledToDisk);
    }

    /// Moves `stream` to the `Spilled` phase. Its buffered fingerprints go to runs of `bytes_in_run`, which
    /// go to the disk builder as they complete. A stream that holds its chunks keeps them. The caller holds
    /// the mutex of the stream, or no stream is active.
    void spillStream(Stream & stream, size_t bytes_in_run)
    {
        auto * routed_phase = std::get_if<Routed>(&stream.phase);
        if (!routed_phase)
            return;

        Routed routed = std::move(*routed_phase);
        auto & spilled = stream.phase.template emplace<Spilled>();
        const size_t bytes = routed.getByteCount();
        if (!routed.empty())
        {
            spilled.run_builder.emplace(bytes_in_run);
            routed.drain(
                set->getSpillSettings().max_block_size, [&](std::span<const Key> fingerprints) { addToRuns(stream, fingerprints); });
        }
        buffered_bytes.fetch_sub(bytes, std::memory_order_relaxed);
    }

    /// Adds fingerprints to the run of `stream`, and gives the run that they complete to the disk builder.
    /// The caller guarantees the `Spilled` phase, and holds the mutex of the stream, or no stream is active.
    void addToRuns(Stream & stream, std::span<const Key> fingerprints)
    {
        auto & run_builder = std::get<Spilled>(stream.phase).run_builder;
        const size_t bytes_before = runBytes(stream);
        if (!run_builder)
            run_builder.emplace(spill_run_bytes);
        auto run = run_builder->add(fingerprints);
        accountRunBytes(stream, bytes_before);
        if (run)
            addRunToDisk(std::move(*run));
    }

    /// Gives the last run of `stream` to the disk builder. The caller holds the mutex of the stream, or no
    /// stream is active.
    void finishRuns(Stream & stream)
    {
        auto * spilled = std::get_if<Spilled>(&stream.phase);
        if (!spilled || !spilled->run_builder)
            return;
        const size_t bytes_before = runBytes(stream);
        auto run = spilled->run_builder->finish();
        accountRunBytes(stream, bytes_before);
        if (run)
            addRunToDisk(std::move(*run));
    }

    /// Writes what the streams still buffer to disk after all of them have ended, and returns the build of
    /// the set on disk.
    std::unique_ptr<IFormBuild> finishSpilledInput()
    {
        for (auto & stream : streams)
        {
            spillStream(stream, spill_run_bytes);
            finishRuns(stream);
        }
        return std::make_unique<DiskSetBuild>(std::move(disk_set_builder));
    }

    /// Gives a sorted run to the disk builder, which takes the runs of the streams at the same time and
    /// writes them to temporary files on the thread of the stream whose run crosses its bound.
    void addRunToDisk(PaddedPODArray<Key> run)
    {
        auto column = ColumnVector<Key>::create();
        column->getData().swap(run);
        disk_set_builder->addSortedRun(std::move(column));
    }

    Cache shared_cache;
    VectorWithMemoryTracking<Stream> streams;

    /// The bytes of the chunks that the streams received, as the phase `Held` counts them (see
    /// `small_set_max_key_bytes`).
    std::atomic<size_t> received_key_bytes{0};

    /// The bytes of the fingerprints that the streams buffer, for the spill decisions.
    std::atomic<size_t> buffered_bytes{0};

    /// The bytes of the runs that the streams sort after they spilled, for the spill requests of the memory
    /// scheduler.
    std::atomic<size_t> run_bytes{0};

    /// Set once the fingerprints go to disk. `disk_set_builder` and `spill_run_bytes`, the bytes of the runs
    /// that each stream sorts, are set with it under `start_spill_mutex`, which is taken after the mutex of a
    /// stream.
    std::atomic<bool> spilling{false};

    /// Serializes scheduler drains. Automatic spills take only their stream mutex, and `start_spill_mutex` to
    /// start.
    std::mutex spill_request_mutex;
    std::mutex start_spill_mutex;
    std::unique_ptr<DiskSetBuilder> disk_set_builder;
    size_t spill_run_bytes = 0;
};

}

bool canCreateAdaptiveSetBuilder(const Set & set)
{
    /// The size limits apply to all the keys at once, so in the `break` overflow mode they could not keep the
    /// keys that arrive first. The explicit elements are decoded from the fingerprints, which only fixed-size
    /// keys allow.
    return set.limits.overflow_mode == OverflowMode::THROW
        && (!set.hasExplicitSetElements() || FingerprintEncoding::canDecodeKeysOf(set));
}

AdaptiveSetBuilderPtr createAdaptiveSetBuilder(SetPtr set, size_t num_streams, size_t max_build_workers)
{
    FingerprintEncoding encoding = FingerprintEncoding::forSet(*set);
    const auto make = [&]<typename Key, typename Hashes>() -> AdaptiveSetBuilderPtr
    {
        return std::make_unique<AdaptiveSetBuilder<Key, Hashes>>(std::move(set), std::move(encoding), num_streams, max_build_workers);
    };

    switch (encoding.getKind())
    {
        case FingerprintEncoding::Kind::FixedSize:
            switch (encoding.getBytes())
            {
                case sizeof(UInt8): return createShortKeySetBuilder<UInt8>(std::move(set), std::move(encoding), num_streams, max_build_workers);
                case sizeof(UInt16): return createShortKeySetBuilder<UInt16>(std::move(set), std::move(encoding), num_streams, max_build_workers);
                case sizeof(UInt32): return make.template operator()<UInt32, FixedSizeFingerprintHashes<UInt32>>();
                case sizeof(UInt64): return make.template operator()<UInt64, FixedSizeFingerprintHashes<UInt64>>();
                case sizeof(UInt128): return make.template operator()<UInt128, FixedSizeFingerprintHashes<UInt128>>();
                case sizeof(UInt256): return make.template operator()<UInt256, FixedSizeFingerprintHashes<UInt256>>();
                default:
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected width {} of the fingerprints of a set", encoding.getBytes());
            }
        case FingerprintEncoding::Kind::Strings:
            return make.template operator()<UInt128, PrehashedStringFingerprintHashes>();
        case FingerprintEncoding::Kind::RowHashes:
            return make.template operator()<UInt128, PrehashedFingerprintHashes>();
        case FingerprintEncoding::Kind::TaggedRowHashes:
            return make.template operator()<UInt128, PrehashedTaggedRowFingerprintHashes>();
    }
    UNREACHABLE();
}

}
