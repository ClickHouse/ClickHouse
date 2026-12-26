#include <Storages/TimeSeries/TimeSeriesIDCache.h>

#include <Columns/ColumnString.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/typeid_cast.h>
#include <IO/VarInt.h>

#include <algorithm>
#include <array>
#include <ranges>
#include <type_traits>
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

    /// Encode the field lengths first, then all field bytes. This lets us copy a row of `ColumnString`
    /// in one operation without including the absolute offsets of the fields in the key.
    template <typename Column>
    bool appendTagColumn(const Column & column, size_t begin, size_t end, size_t limit, StringWithMemoryTracking & bytes)
    {
        if (begin == end)
            return true;

        constexpr size_t fields_per_chunk = 64;
        char lengths[fields_per_chunk * VAR_UINT_MAX_SIZE];
        for (size_t i = begin; i < end;)
        {
            const size_t next = i + std::min(end - i, fields_per_chunk);
            char * pos = lengths;
            for (; i < next; ++i)
                pos = writeVarUInt(column.getDataAt(i).size(), pos);
            const size_t length_bytes = pos - lengths;
            if (length_bytes > limit - bytes.size())
                return false;
            bytes.append(lengths, length_bytes);
        }

        if constexpr (std::is_same_v<Column, ColumnString>)
        {
            const auto offsets = column.getOffsets();
            const size_t first = begin == 0 ? 0 : offsets[begin - 1];
            const size_t size = offsets[end - 1] - first;
            if (size > limit - bytes.size())
                return false;
            if (size)
                bytes.append(reinterpret_cast<const char *>(column.getChars().data() + first), size);
        }
        else
        {
            for (size_t i = begin; i < end; ++i)
            {
                const auto field = column.getDataAt(i);
                if (field.size() > limit - bytes.size())
                    return false;
                bytes.append(field);
            }
        }
        return true;
    }

    /// The metric name length and tag count delimit both tag columns. Preserve the input order so
    /// a permutation of the tags is a miss and goes through the usual validation and sorting.
    bool appendKey(
        const TimeSeriesIDCache::Input & input,
        const ColumnString * plain_keys,
        const ColumnString * plain_values,
        size_t row,
        size_t max_bytes,
        StringWithMemoryTracking & bytes)
    {
        const size_t limit = bytes.size() + max_bytes;
        const size_t begin = row == 0 ? 0 : input.tags_offsets[row - 1];
        const size_t end = input.tags_offsets[row];
        const auto name = input.metric_names.getDataAt(row);
        char header[2 * VAR_UINT_MAX_SIZE];
        char * pos = writeVarUInt(name.size(), header);
        pos = writeVarUInt(end - begin, pos);
        const size_t header_size = pos - header;
        /// Each tag needs at least two length bytes, even for empty strings.
        if (header_size > max_bytes || name.size() > max_bytes - header_size || end - begin > (max_bytes - header_size - name.size()) / 2)
            return false;
        bytes.append(header, header_size);
        bytes.append(name);

        auto append = [&](const IColumn & column, const ColumnString * plain)
        {
            return plain ? appendTagColumn(*plain, begin, end, limit, bytes) : appendTagColumn(column, begin, end, limit, bytes);
        };
        return append(input.tag_keys, plain_keys) && append(input.tag_values, plain_values);
    }

    struct Key
    {
        size_t index;
        size_t offset;
        size_t size;

        [[nodiscard]] std::string_view view(std::string_view bytes) const { return bytes.substr(offset, size); }
    };

    /// Share one scratch buffer across all rows, including hits. A lookup only copies the raw key into
    /// this buffer, never into a per-row allocation. Do all encoding and comparison outside the lock.
    template <typename Rows, typename Process>
    void forEachBatch(const TimeSeriesIDCache::Input & input, const Rows & rows, size_t max_key_bytes, Process && process)
    {
        const auto * plain_keys = typeid_cast<const ColumnString *>(&input.tag_keys);
        const auto * plain_values = typeid_cast<const ColumnString *>(&input.tag_values);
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
                if (appendKey(input, plain_keys, plain_values, rows[index], max_key_bytes, bytes))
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

    std::array<size_t, sample_size> sample{};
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

void TimeSeriesIDCache::visitHits(const Input & input, size_t num_rows, const std::function<void(size_t, const Value &)> & on_hit)
{
    chassert(num_rows <= input.metric_names.size());
    const auto rows = std::views::iota(size_t{0}, num_rows);
    forEachBatch(input, rows, max_key_bytes, [&](std::string_view bytes, const auto & keys, const auto & hashes)
    {
        const auto entries = cache.getMany(hashes);
        for (size_t i = 0; i < keys.size(); ++i)
        {
            /// A hash collision must never assign a sample to a different series.
            if (entries[i] && entries[i]->raw_key == keys[i].view(bytes))
                on_hit(keys[i].index, entries[i]->value);
        }
    });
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
