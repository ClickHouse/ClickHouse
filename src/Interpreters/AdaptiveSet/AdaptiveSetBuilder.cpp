#include <Interpreters/AdaptiveSet/AdaptiveSetBuilder.h>

#include <Columns/ColumnVector.h>
#include <Core/Defines.h>
#include <Interpreters/AdaptiveSet/AdaptiveSet.h>
#include <Interpreters/AdaptiveSet/Builders/AdaptiveSetBuilderBase.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/BitmapSetBuild.h>
#include <Interpreters/AdaptiveSet/BufferedKeys.h>
#include <Interpreters/AdaptiveSet/Prefilter/RepeatFilter.h>
#include <Interpreters/AdaptiveSet/Prefilter/SharedKeyCache.h>
#include <Interpreters/AdaptiveSet/Utils/DistinctKeyEstimator.h>
#include <Interpreters/AdaptiveSet/Encoding/FingerprintEncoding.h>
#include <Interpreters/AdaptiveSet/Encoding/FingerprintHashes.h>
#include <Interpreters/AdaptiveSet/Builders/FormPlan.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/PartitionedHashSetBuild.h>
#include <Interpreters/AdaptiveSet/Utils/RouteBuckets.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/SmallSetBuild.h>
#include <Interpreters/AdaptiveSet/Builders/ShortKeySetBuilder.h>
#include <Processors/Chunk.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>

#include <atomic>
#include <limits>
#include <optional>
#include <span>
#include <string_view>
#include <variant>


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
/// 262,144 `UInt32` keys or 65,536 `UInt128` keys. The bound is independent of the cache size, so
/// that the same data takes the same path on every machine. A chunk counts the memory that its columns
/// allocate, which is what holding it keeps: a column can have room for far more rows than it has, as the
/// first column that `FilterTransform` filters, which keeps the room of the whole block. Such chunks end the
/// phase soon, and the fingerprints of their keys can still fill a small set.
constexpr size_t small_set_max_key_bytes = 1 << 20;

/// A held chunk counts this many bytes besides its key columns, for the objects of the chunk and of its
/// columns. So chunks whose columns take few bytes, such as constants or empty tuples, cannot pile up while
/// the set could still be small.
constexpr size_t held_chunk_overhead_bytes = 256;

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
        finishAppending(streams[stream_index]);
    }

    std::unique_ptr<IFormBuild> chooseFormBuild() override
    {
        /// The bytes only grow, so when they are within the bound every stream still holds its chunks.
        if (received_key_bytes.load(std::memory_order_relaxed) <= small_set_max_key_bytes)
            return createSmallSetBuildFromChunks();

        routeHeldStreams();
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

        auto form_build = createFormBuild(std::move(buffered), plan);
        LOG_TRACE(log, "The keys are built as {}", form_build->name());
        return form_build;
    }

    void releaseStreams() override { decltype(streams){}.swap(streams); }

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

        /// Moves the remaining local keys to the buckets after the last append.
        void finishAppending()
        {
            if (!keys)
                return;
            filter->finish(*keys);
            filter.reset();
            keys->finishAppending();
        }
    };

    struct Stream
    {
        std::variant<Held, Routed> phase;

        /// The fingerprints that the stream computed, before its `RepeatFilter` dropped repeats.
        size_t input_fingerprints = 0;
    };

    /// Routes the chunks of the streams that finished while the set could still be small. They take at most
    /// `small_set_max_key_bytes` together, because `received_key_bytes` counted all of them.
    void routeHeldStreams()
    {
        for (auto & stream : streams)
        {
            if (!std::holds_alternative<Held>(stream.phase))
                continue;
            routeHeldChunks(stream);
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
        buffered.bytes = buffered.count * sizeof(Key);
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
                    const ColumnPtr fingerprints = computeFingerprints(chunk.getColumns());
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

    /// Routes all chunks held by the stream. All subsequent chunks go directly to its buckets.
    void routeHeldChunks(Stream & stream)
    {
        const Chunks chunks = std::move(std::get<Held>(stream.phase).chunks);
        stream.phase.template emplace<Routed>();
        for (const auto & chunk : chunks)
            routeColumns(stream, chunk.getColumns());
    }

    void routeColumns(Stream & stream, const Columns & columns)
    {
        ColumnPtr fingerprints = computeFingerprints(columns);
        if (fingerprints->empty())
            return;

        const auto & fingerprint_data = assert_cast<const ColumnVector<Key> &>(*fingerprints).getData();
        stream.input_fingerprints += fingerprint_data.size();
        auto & routed = std::get<Routed>(stream.phase);
        routed.append(fingerprint_data, shared_cache);

        /// The distinct keys of the stream bound those of the set from below. The bytes are checked on the
        /// final form, because a bitmap can hold a key in one bit.
        set->checkSizeLimits(routed.filter->getDistinctKeysLowerBound(), 0);
        routed.filter->mergeCacheSample();
    }

    /// Ends the appends of `stream`: the keys in the set of its filter move to its buckets. Different streams
    /// run it at the same time.
    void finishAppending(Stream & stream)
    {
        if (auto * routed = std::get_if<Routed>(&stream.phase))
            routed->finishAppending();
    }

    Cache shared_cache;
    VectorWithMemoryTracking<Stream> streams;

    /// The bytes of the chunks that the streams received, as the phase `Held` counts them (see
    /// `small_set_max_key_bytes`).
    std::atomic<size_t> received_key_bytes{0};
};

}

bool canCreateAdaptiveSetBuilder(const Set & set)
{
    /// Only the ordinary build can stop at the first rows that reach a size limit.
    return set.limits.overflow_mode == OverflowMode::THROW && FingerprintEncoding::supports(set);
}

AdaptiveSetBuilderPtr createAdaptiveSetBuilder(SetPtr set, size_t num_streams, size_t max_build_workers)
{
    FingerprintEncoding encoding = FingerprintEncoding::forSet(*set);
    const auto make = [&]<typename Key, typename Hashes>() -> AdaptiveSetBuilderPtr
    {
        return std::make_unique<AdaptiveSetBuilder<Key, Hashes>>(std::move(set), std::move(encoding), num_streams, max_build_workers);
    };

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
}

}
