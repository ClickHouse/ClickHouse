#include <Interpreters/AdaptiveSet/AdaptiveSetBuilder.h>

#include <Columns/ColumnVector.h>
#include <Interpreters/AdaptiveSet/AdaptiveSet.h>
#include <Interpreters/AdaptiveSet/Builders/AdaptiveSetBuilderBase.h>
#include <Interpreters/AdaptiveSet/BufferedKeys.h>
#include <Interpreters/AdaptiveSet/Prefilter/RepeatFilter.h>
#include <Interpreters/AdaptiveSet/Prefilter/SharedKeyCache.h>
#include <Interpreters/AdaptiveSet/Utils/DistinctKeyEstimator.h>
#include <Interpreters/AdaptiveSet/Encoding/FingerprintEncoding.h>
#include <Interpreters/AdaptiveSet/Encoding/FingerprintHashes.h>
#include <Interpreters/AdaptiveSet/Builders/FormPlan.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/PartitionedHashSetBuild.h>
#include <Interpreters/AdaptiveSet/Utils/RouteBuckets.h>
#include <Processors/Chunk.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>

#include <limits>
#include <span>
#include <string_view>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{
/// Each stream filters repeats and routes its remaining keys to buckets. Once every stream
/// has finished, workers fill the table, one bucket at a time, from the buffers of all streams.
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
        routeColumns(streams[stream_index], chunk.getColumns());
    }

    void finishStream(size_t stream_index) override
    {
        streams[stream_index].finishAppending();
    }

    std::unique_ptr<IFormBuild> chooseFormBuild() override
    {
        shared_cache.finish();

        /// Without fingerprints, every row had a `NULL` key, and `publish` leaves the set its empty table.
        BufferedFingerprintsWithStats<Key, Hashes> buffered = collectBufferedFingerprints();
        if (!buffered.count)
            return nullptr;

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
    /// The first fingerprints create the stream's filter and buckets. Only the filter is released at
    /// the end of the stream. Other streams can still find this stream's keys in the shared cache,
    /// which points into the buckets for wide keys.
    struct Stream
    {
        size_t input_fingerprints = 0;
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
            const auto & keys = stream.keys;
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

    /// Returns the build of the form that `plan` chose for the fingerprints of `buffered`.
    [[nodiscard]] std::unique_ptr<IFormBuild>
    createFormBuild(BufferedFingerprintsWithStats<Key, Hashes> buffered, const FormPlan & plan) const
    {
        std::unique_ptr<IFormBuild> build;
        withCell<Key, Hashes>(plan.narrow, [&]<typename Cell>()
        {
            LOG_TRACE(log, "The hash table has {} regions of {} cells", plan.layout.num_regions, plan.layout.region_cells);
            build = std::make_unique<PartitionedHashSetBuild<Key, Cell, Hashes>>(
                std::move(buffered.streams), plan.layout, plan.hash_filter, buffered.stats.min, buffered.stats.max, buffered.bytes);
        });
        return build;
    }

    void routeColumns(Stream & stream, const Columns & columns)
    {
        ColumnPtr fingerprints = computeFingerprints(columns);
        if (fingerprints->empty())
            return;

        const auto & fingerprint_data = assert_cast<const ColumnVector<Key> &>(*fingerprints).getData();
        stream.input_fingerprints += fingerprint_data.size();
        stream.append(fingerprint_data, shared_cache);

        /// A single stream gives a lower bound on the number of distinct keys of the set.
        set->checkSizeLimits(stream.filter->getDistinctKeysLowerBound(), 0);
        stream.filter->mergeCacheSample();
    }

    Cache shared_cache;
    VectorWithMemoryTracking<Stream> streams;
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
        case sizeof(UInt32): return make.template operator()<UInt32, FixedSizeFingerprintHashes<UInt32>>();
        case sizeof(UInt64): return make.template operator()<UInt64, FixedSizeFingerprintHashes<UInt64>>();
        case sizeof(UInt128): return make.template operator()<UInt128, FixedSizeFingerprintHashes<UInt128>>();
        case sizeof(UInt256): return make.template operator()<UInt256, FixedSizeFingerprintHashes<UInt256>>();
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected width {} of the fingerprints of a set", encoding.getBytes());
    }
}

}
