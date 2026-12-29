#include <Interpreters/AdaptiveSet/Builders/ShortKeySetBuilder.h>

#include <Interpreters/AdaptiveSet/Builders/AdaptiveSetBuilderBase.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/ShortKeySetBuild.h>
#include <Processors/Chunk.h>
#include <base/unaligned.h>
#include <Common/CacheLine.h>
#include <Common/VectorWithMemoryTracking.h>

#include <optional>


namespace DB
{

namespace
{

/// Builds the keys of a set whose key is one number of 1 or 2 bytes, a type of at most 65,536 values, so
/// there is nothing to route:
/// - each stream inserts the values of its keys into its own table of a byte for every value of the type;
/// - the only stage of the build merges the tables of the streams and fills the form from the fingerprints of
///   their values (see `ShortKeySetBuild`).
/// The tables take at most 64 KiB per stream, so nothing spills.
template <typename Key>
class ShortKeySetBuilder final : public AdaptiveSetBuilderBase
{
public:
    ShortKeySetBuilder(SetPtr set_, FingerprintEncoding encoding_, size_t num_streams, size_t max_build_workers_)
        : AdaptiveSetBuilderBase(std::move(set_), std::move(encoding_), max_build_workers_)
        , streams(num_streams)
    {
        chassert(set->getDataTypes().size() == 1);
    }

    void consumeImpl(size_t stream_index, Chunk chunk) override
    {
        if (!chunk.getNumRows())
            return;

        /// The table is allocated by the thread of the stream, which is the first to write its cells.
        std::optional<Values> & stream_values = streams[stream_index].values;
        if (!stream_values)
            stream_values.emplace();
        Values & values = *stream_values;

        SetKeyColumns holder;
        const std::optional<NullMapView> null_map = prepareChunkKeys(chunk.getColumns(), holder);
        const IColumn & keys = *holder.key_columns.front();
        const char * data = keys.getRawData().data();
        const size_t rows = keys.size();
        typename Values::LookupResult it;
        bool inserted = false;
        if (null_map)
        {
            const UInt8 * nulls = null_map->data();
            for (size_t row = 0; row < rows; ++row)
                if (!nulls[row])
                    values.emplace(unalignedLoad<Key>(data + row * sizeof(Key)), it, inserted);
        }
        else
        {
            for (size_t row = 0; row < rows; ++row)
                values.emplace(unalignedLoad<Key>(data + row * sizeof(Key)), it, inserted);
        }

        /// The merged table takes the same number of bytes and contains at least the distinct keys of this stream.
        set->checkSizeLimits(values.size(), values.getBufferSizeInBytes());
    }

    void finishStream(size_t /*stream*/) override {}

    std::unique_ptr<IFormBuild> chooseFormBuild() override
    {
        VectorWithMemoryTracking<const Values *> stream_values;
        stream_values.reserve(streams.size());
        for (const auto & stream : streams)
            if (stream.values)
                stream_values.push_back(&*stream.values);

        /// The cells stand for the values of the keys, and the set holds their fingerprints, which keep the
        /// order of the keys: a signed key flips its sign bit.
        auto to_fingerprints = [this](const Values & values)
        {
            auto keys = set->getDataTypes().front()->createColumn();
            values.forEachValue([&](Key value) { keys->insertData(reinterpret_cast<const char *>(&value), sizeof(Key)); });
            return computeFingerprints({std::move(keys)});
        };
        return std::make_unique<ShortKeySetBuild<Key, decltype(to_fingerprints)>>(std::move(stream_values), std::move(to_fingerprints));
    }

    void releaseStreams() override { decltype(streams){}.swap(streams); }

    [[nodiscard]] ProcessorMemoryStats getMemoryStats() const override { return {}; }
    size_t spill() override { return 0; }

private:
    using Values = FixedHashSet<Key>;

    /// The table of the values of the keys of a stream, created at its first chunk. Only the thread of the
    /// stream touches it while the streams deliver. It starts at a cache line of its own, so the streams do
    /// not share one.
    struct alignas(CH_CACHE_LINE_SIZE) Stream
    {
        std::optional<Values> values;
    };

    VectorWithMemoryTracking<Stream> streams;
};

}

template <typename Key>
AdaptiveSetBuilderPtr createShortKeySetBuilder(SetPtr set, FingerprintEncoding encoding, size_t num_streams, size_t max_build_workers)
{
    return std::make_unique<ShortKeySetBuilder<Key>>(std::move(set), std::move(encoding), num_streams, max_build_workers);
}

template AdaptiveSetBuilderPtr createShortKeySetBuilder<UInt8>(SetPtr, FingerprintEncoding, size_t, size_t);
template AdaptiveSetBuilderPtr createShortKeySetBuilder<UInt16>(SetPtr, FingerprintEncoding, size_t, size_t);

}
