#include <Storages/TimeSeries/TimeSeriesIDCache.h>

#include <Common/ServerOwnedMemory.h>
#include <IO/VarInt.h>

#include <algorithm>
#include <array>
#include <ranges>
#include <xxhash.h>


namespace CurrentMetrics
{
    extern const Metric TimeSeriesIDCacheEntries;
    extern const Metric TimeSeriesIDCacheBytes;
}

namespace DB
{

namespace
{
    /// Bound the staging buffer and time spent under the cache lock independently of the size of an insert.
    constexpr size_t MAX_BATCH_ROWS = 1024;
    constexpr size_t MAX_BATCH_BYTES = 1 << 20;

    /// Length prefixes keep empty strings and embedded zeros distinct. The order is that of the input,
    /// so a permutation of the tags is a miss and goes through the usual validation and sorting.
    bool appendKey(const TimeSeriesIDCache::Input & input, size_t row, size_t max_bytes, StringWithMemoryTracking & bytes)
    {
        const size_t start = bytes.size();
        auto append = [&](std::string_view field)
        {
            char length[VAR_UINT_MAX_SIZE];
            const size_t length_size = writeVarUInt(field.size(), length) - length;
            if (field.size() + length_size > max_bytes - (bytes.size() - start))
                return false;
            bytes.append(length, length_size);
            bytes.append(field);
            return true;
        };

        if (!append(input.metric_names.getDataAt(row)))
            return false;
        const size_t begin = row == 0 ? 0 : input.tags_offsets[row - 1];
        const size_t end = input.tags_offsets[row];
        for (size_t i = begin; i < end; ++i)
            if (!append(input.tag_keys.getDataAt(i)) || !append(input.tag_values.getDataAt(i)))
                return false;
        return true;
    }

    struct Key
    {
        size_t index;
        size_t offset;
        size_t size;

        std::string_view view(std::string_view bytes) const { return bytes.substr(offset, size); }
    };

    /// Share one scratch buffer across all rows, including hits. A lookup only copies the raw key into
    /// this buffer, never into a per-row allocation. Do all encoding and comparison outside the lock.
    template <typename Rows, typename Process>
    void forEachBatch(const TimeSeriesIDCache::Input & input, const Rows & rows, size_t max_key_bytes, Process && process)
    {
        StringWithMemoryTracking bytes;
        VectorWithMemoryTracking<Key> keys;
        std::vector<UInt128> hashes;
        const size_t capacity = std::min<size_t>(rows.size(), MAX_BATCH_ROWS);
        keys.reserve(capacity);
        hashes.reserve(capacity);

        for (size_t index = 0; index < rows.size();)
        {
            bytes.clear();
            hashes.clear();
            keys.clear();

            while (index < rows.size() && keys.size() < MAX_BATCH_ROWS && bytes.size() < MAX_BATCH_BYTES)
            {
                const size_t offset = bytes.size();
                if (appendKey(input, rows[index], max_key_bytes, bytes))
                {
                    const size_t size = bytes.size() - offset;
                    keys.push_back({index, offset, size});
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wused-but-marked-unused"
                    const auto hash = XXH_INLINE_XXH3_128bits(bytes.data() + offset, size);
#pragma clang diagnostic pop
                    hashes.push_back({hash.low64, hash.high64});
                }
                else
                    bytes.resize(offset);
                ++index;
            }
            if (!keys.empty())
                process(bytes, keys, hashes);
        }
    }
}

TimeSeriesIDCache::TimeSeriesIDCache(size_t max_bytes)
    : cache(CurrentMetrics::TimeSeriesIDCacheBytes, CurrentMetrics::TimeSeriesIDCacheEntries, max_bytes)
    , max_key_bytes(std::min(max_bytes, MAX_BATCH_BYTES))
{
    cache.markServerOwned();
}

size_t TimeSeriesIDCache::Weight::operator()(const Entry & entry) const
{
    /// Approximate the hash map cell, recency list node and shared value as in `TimeSeriesDeduplicationCache`,
    /// plus the allocated capacity of the stored key.
    return 2 * sizeof(UInt128) + 11 * sizeof(void *) + sizeof(Entry) + entry.raw_key.capacity() + 1;
}

TimeSeriesIDCache::LookupMode TimeSeriesIDCache::getLookupMode(const Input & input, size_t num_rows) const
{
    /// Sampling a small block costs almost as much as looking it up. For larger blocks check a few
    /// rows across the block. Vary the offset within each interval to avoid sampling a periodic label pattern.
    constexpr size_t sample_size = 16;
    chassert(num_rows <= input.metric_names.size());
    if (num_rows < 8 * sample_size)
        return LookupMode::Eager;
    if (!cache.count())
        return LookupMode::Bypass;

    std::array<size_t, sample_size> sample;
    for (size_t i = 0; i < sample_size; ++i)
        sample[i] = i * num_rows / sample_size + intHash64(i) % (num_rows / sample_size);

    /// One recurring series (for example, the first row in every scrape) should not trigger full lookup
    /// for a block of otherwise new series. A positive hint still needs exact key verification.
    size_t candidates = 0;
    forEachBatch(input, sample, max_key_bytes, [&](std::string_view, const auto &, const auto & hashes)
    {
        candidates += std::ranges::count(cache.containsMany(hashes), true);
    });
    return candidates >= 2 ? LookupMode::OnReuse : LookupMode::Bypass;
}

VectorWithMemoryTracking<std::optional<TimeSeriesIDCache::Value>> TimeSeriesIDCache::getMany(const Input & input, size_t num_rows)
{
    chassert(num_rows <= input.metric_names.size());
    VectorWithMemoryTracking<std::optional<Value>> result(num_rows);
    const auto rows = std::views::iota(size_t{0}, result.size());
    forEachBatch(input, rows, max_key_bytes, [&](std::string_view bytes, const auto & keys, const auto & hashes)
    {
        const auto entries = cache.getMany(hashes);
        for (size_t i = 0; i < keys.size(); ++i)
        {
            /// A hash collision must never assign a sample to a different series.
            if (entries[i] && entries[i]->raw_key == keys[i].view(bytes))
                result[keys[i].index] = entries[i]->value;
        }
    });
    return result;
}

void TimeSeriesIDCache::setMany(const Input & input, std::span<const size_t> rows, std::span<const Value> values)
{
    chassert(rows.size() == values.size());
    std::vector<Cache::MappedPtr> entries;
    entries.reserve(std::min(rows.size(), MAX_BATCH_ROWS));
    forEachBatch(input, rows, max_key_bytes, [&](std::string_view bytes, const auto & keys, const auto & hashes)
    {
        entries.clear();
        for (const auto & key : keys)
            entries.push_back(makeServerOwned<Entry>(key.view(bytes), values[key.index]));
        cache.setMany(hashes, entries);
    });
}

}
