#include <Interpreters/AdaptiveSet/Builders/ShortKeySetBuilder.h>

#include <Columns/ColumnNullable.h>
#include <Interpreters/AdaptiveSet/Builders/AdaptiveSetBuilderBase.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/ShortKeySetBuild.h>
#include <Processors/Chunk.h>
#include <base/unaligned.h>
#include <Common/CacheLine.h>
#include <Common/Exception.h>
#include <Common/HashTable/BitmapSet.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/typeid_cast.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Builds the keys of a set whose key is one number of 1 or 2 bytes, a type whose every value a bitmap
/// covers, so there is nothing to route:
/// - each stream sets the bits of the values of its keys in its own bitmap of every value of the type;
/// - the only stage of the build merges the bitmaps of the streams and fills the form from the fingerprints
///   of their values (see `ShortKeySetBuild`).
/// The bitmaps take at most 8 KiB per stream, so nothing spills.
template <typename Key>
class ShortKeySetBuilder final : public AdaptiveSetBuilderBase
{
public:
    ShortKeySetBuilder(SetPtr set_, FingerprintEncoding encoding_, size_t num_streams)
        : AdaptiveSetBuilderBase(std::move(set_), std::move(encoding_), /*max_build_workers_=*/1)
        , streams(num_streams)
    {
    }

    void consume(size_t stream_index, Chunk chunk) override
    {
        addKeyBytes(chunk.bytes());
        BitmapSet<Key> & values = streams[stream_index].values;
        const ColumnPtr column = materializeSingleKeyColumn(*chunk.getColumns().front());
        const auto insert_values = [&](const IColumn & keys, auto skip_row)
        {
            const char * data = keys.getRawData().data();
            const size_t rows = keys.size();
            values.insert([&](auto && add)
            {
                for (size_t row = 0; row < rows; ++row)
                    if (!skip_row(row))
                        add(unalignedLoad<Key>(data + row * sizeof(Key)));
            });
        };

        if (const auto * nullable = typeid_cast<const ColumnNullable *>(column.get()))
        {
            chassert(!set->transformNullIn());
            const auto & null_map = nullable->getNullMapData();
            insert_values(nullable->getNestedColumn(), [&](size_t row) { return null_map[row] != 0; });
        }
        else
            insert_values(*column, [](size_t) { return false; });
    }

    void finishStream(size_t /*stream*/) override {}

    std::unique_ptr<IFormBuild> chooseFormBuild() override
    {
        VectorWithMemoryTracking<const BitmapSet<Key> *> stream_values;
        stream_values.reserve(streams.size());
        for (const auto & stream : streams)
            stream_values.push_back(&stream.values);

        /// The bits stand for the values of the keys, and the set holds their fingerprints, which keep the
        /// order of the keys: a signed key flips its sign bit.
        auto to_fingerprints = [this](const BitmapSet<Key> & values)
        {
            auto keys = set->getDataTypes().front()->createColumn();
            values.forEachValue([&](Key value) { keys->insertData(reinterpret_cast<const char *>(&value), sizeof(Key)); });
            return computeFingerprints({std::move(keys)});
        };
        return std::make_unique<ShortKeySetBuild<Key, decltype(to_fingerprints)>>(std::move(stream_values), std::move(to_fingerprints));
    }

    void publish() override
    {
        /// The form build reads the bitmaps of the streams until it finishes.
        AdaptiveSetBuilderBase::publish();
        decltype(streams){}.swap(streams);
    }

    [[nodiscard]] ProcessorMemoryStats getMemoryStats() const override { return {}; }
    size_t spill() override { return 0; }

private:
    /// The bitmap of the values of the keys of a stream. Only the thread of the stream touches it while the
    /// streams deliver; it starts at a cache line of its own, so the streams do not share one.
    struct alignas(CH_CACHE_LINE_SIZE) Stream
    {
        BitmapSet<Key> values;
    };

    VectorWithMemoryTracking<Stream> streams;
};

}

AdaptiveSetBuilderPtr createShortKeySetBuilder(SetPtr set, FingerprintEncoding encoding, size_t num_streams)
{
    switch (encoding.getBytes())
    {
        case sizeof(UInt8): return std::make_unique<ShortKeySetBuilder<UInt8>>(std::move(set), std::move(encoding), num_streams);
        case sizeof(UInt16): return std::make_unique<ShortKeySetBuilder<UInt16>>(std::move(set), std::move(encoding), num_streams);
        default:
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Unexpected width {} of the short key of a set", encoding.getBytes());
    }
}

}
