#pragma once

#include <base/crc32c.h>
#include <base/getL2CacheSize.h>
#include <Common/Exception.h>
#include <Common/HashTable/RangeHashTable.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregationImpl.h>
#include <Interpreters/Aggregator.h>

#include <algorithm>
#include <array>
#include <bit>
#include <optional>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

/// A range table omits the key bits fixed by the partition. A key from another partition can
/// alias a valid slot even when it lies inside the bounds recorded before the spill.
template <typename Filter>
struct AdaptiveRangeSpillFilter
{
    const Filter & filter;
    const AdaptiveKeyRange & keys;
    const AdaptivePartitionLayout & layout;
    size_t partition;

    [[nodiscard]] bool takes(const auto & format, const char * record, UInt64 hash) const
    {
        const UInt64 key = format.readKey(record, hash);
        if (key < keys.min || key > keys.max || layout.partitionOf(hash) != partition) [[unlikely]]
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected key {} in adaptive aggregation spill partition {}", key, partition);
        return filter.takes(hash);
    }
};

/// The top 11 CRC32C bits distinguish every key in an aligned run of 2,048 integers. A merge
/// unit fixes some of these bits through its partitions. Complete them with enough bits of the
/// key to distinguish the keys of the run that reach the unit. For example, a unit covering one
/// of 1,024 partitions gets two keys per run, distinguished by the lowest key bit.
///
/// For each possible unit width, try successive positions for those bits and check all 2,048
/// keys at compile time. A repeated slot rejects the position. The successful table gives the
/// original low bits of the key from its slot and the prefix of its unit.
struct AdaptiveRangeDecoder
{
    static constexpr size_t prefixes = AdaptivePartitionLayout::max_partitions;
    static constexpr size_t bits = std::countr_zero(prefixes);
    unsigned shift = 0;
    std::array<UInt16, prefixes> low{};

    template <size_t free_bits>
    static consteval AdaptiveRangeDecoder make()
    {
        constexpr size_t mask = (1 << free_bits) - 1;
        for (unsigned shift = 0; shift + free_bits <= bits; ++shift)
        {
            AdaptiveRangeDecoder decoder{.shift = shift};
            size_t key = 1;
            for (; key < prefixes; ++key)
            {
                const size_t prefix = crc32cStep(0, static_cast<UInt64>(key)) >> (32 - bits);
                const size_t slot = (prefix & ~mask) | ((key >> shift) & mask);
                if (slot == 0 || decoder.low[slot])
                    break;
                decoder.low[slot] = static_cast<UInt16>(key);
            }
            if (key == prefixes)
                return decoder;
        }
        UNREACHABLE();
    }
};

template <size_t free_bits>
inline constexpr auto adaptive_range_decoder = AdaptiveRangeDecoder::make<free_bits>();

template <typename Key>
class AdaptiveRangeIndex
{
    static constexpr size_t bits = AdaptiveRangeDecoder::bits;
    static constexpr size_t prefixes = AdaptiveRangeDecoder::prefixes;

public:
    /// Counts aligned runs before multiplying by their slots, so the full `UInt64` domain
    /// fits in the count even though it holds 2^64 keys.
    static size_t runs(const AdaptiveKeyRange & range)
    {
        return range.empty() ? 0 : (range.max >> bits) - (range.min >> bits) + 1;
    }

    static size_t slotsPerRun(const AdaptivePartitionLayout & layout, size_t partitions)
    {
        return partitions * (prefixes / layout.numPartitions());
    }

    AdaptiveRangeIndex(const AdaptivePartitionLayout & layout, size_t first_partition, size_t partitions, UInt64 first_key)
        : first_run(first_key >> bits)
        , first_prefix(static_cast<UInt32>(first_partition * (prefixes / layout.numPartitions())))
        , stride(static_cast<UInt32>(slotsPerRun(layout, partitions)))
        , free_bits(std::countr_zero(stride))
        , decoder(*decoders[free_bits])
        , shift(decoder.shift)
    {
        chassert(layout.numPartitions() <= prefixes && std::has_single_bit(stride) && !(first_prefix % stride));
    }

    [[nodiscard]] size_t ALWAYS_INLINE operator()(Key key) const
    {
        const size_t suffix = (key >> shift) & (stride - 1);
        return (((key >> bits) - first_run) << free_bits) | suffix;
    }

    [[nodiscard]] Key keyAt(size_t slot) const
    {
        const Key base = static_cast<Key>((first_run + (slot >> free_bits)) << bits);

        /// The CRC of the key is the XOR of the CRC of the run's base and the zero-seeded CRC
        /// of the low bits. Remove the base's contribution to use the same decoder for every run.
        const size_t prefix = (HashCRC32<Key>{}(base) >> (32 - bits)) ^ first_prefix;
        const size_t mask = stride - 1;
        return base | decoder.low[(prefix & ~mask) | (slot & mask)];
    }

private:
    static constexpr auto decoders = []<size_t... i>(std::index_sequence<i...>)
    {
        return std::array{&adaptive_range_decoder<i>...};
    }(std::make_index_sequence<bits + 1>{});

    UInt64 first_run;
    UInt32 first_prefix;
    UInt32 stride;
    int free_bits;
    const AdaptiveRangeDecoder & decoder;
    unsigned shift;
};

/// A unit borrows its bucket's ordinary table or owns a range table. The choice holds through
/// both passes of a count-first merge, state size estimation and conversion to chunks.
template <typename Method>
class Aggregator::AdaptiveMergeTable
{
    using Table = AdaptiveBucketTable<Method>;
    using Key = typename Table::key_type;
    using Index = AdaptiveRangeIndex<Key>;
    using Base = std::conditional_t<SetAggregationMethod<Method>,
        RangeHashSet<Key, HashCRC32<Key>, Index>, RangeHashMap<Key, typename Table::mapped_type, HashCRC32<Key>, Index>>;
    using Range = std::conditional_t<keeps_null_key_slot<Method>, AggregationDataWithNullKey<Base>, Base>;

public:
    AdaptiveMergeTable(const Aggregator & aggregator_, Table & table_) : aggregator(aggregator_), table(table_) {}

    /// Conversion releases the range buffer. If the merge or conversion throws, the destructor
    /// releases the remaining range states before the unit gives up its arena.
    ~AdaptiveMergeTable()
    {
        if constexpr (supports_adaptive_range<Method> && MapAggregationMethod<Method>)
            if (range && aggregator.adaptiveStatesHaveDestructors())
                aggregator.destroyImpl<Method>(*range);
    }

    [[nodiscard]] bool usesRange() const { return range.has_value(); }

    /// Compares the range with an ordinary table sized for the same groups. Until a complete unit
    /// measures their density, assume one group per input and keep the range in L2. Outside L2 the
    /// range must save at least half the table bytes to pay for touching and scanning empty slots.
    template <typename AddSourceKeys>
    bool tryUseRange(
        const AdaptiveAggregationSession & session,
        size_t first_partition,
        size_t partitions,
        size_t records,
        std::optional<size_t> groups_per_partition,
        Table * counting_table,
        AddSourceKeys && add_source_keys)
    requires supports_adaptive_range<Method>
    {
        const size_t inputs = records + session.table_cells / (session.layout.numPartitions() / partitions);
        const size_t groups = groups_per_partition ? std::min(inputs, *groups_per_partition * partitions) : inputs;
        typename Table::grower_type grower;
        grower.set(groups);
        const size_t hash_bytes = grower.bufSize() * sizeof(typename Table::cell_type);
        const size_t cache_bytes = getL2CacheSize();
        const size_t budget = std::min(hash_bytes, groups_per_partition ? std::max(cache_bytes, hash_bytes / 2) : cache_bytes);

        /// Reject a wide record range before visiting the producers' cells. A key held only in a
        /// producer's table can still widen the range, so include those keys before allocating.
        const size_t slots_per_run = Index::slotsPerRun(session.layout, partitions);
        const size_t max_runs = Range::maxSlots(budget) / slots_per_run;
        auto keys = session.record_key_range;
        if (Index::runs(keys) > max_runs)
            return false;
        add_source_keys(keys);
        const size_t runs = Index::runs(keys);
        if (!runs || runs > max_runs)
            return false;

        /// The first unit can need a large hash table before the worker learns the density.
        /// Release that buffer before allocating a range. Keep small buffers for later units.
        const auto release_large_buffer = [cache_bytes](Table & unused)
        {
            chassert(unused.empty());
            if (unused.getBufferSizeInBytes() > cache_bytes)
                unused = Table{};
        };
        release_large_buffer(table);
        if (counting_table)
            release_large_buffer(*counting_table);
        range.emplace(Index(session.layout, first_partition, partitions, keys.min), runs * slots_per_run);
        return true;
    }

    template <typename F>
    decltype(auto) visit(F && f)
    {
        if constexpr (supports_adaptive_range<Method>)
            if (range)
                return f(*range);
        return f(table);
    }

private:
    const Aggregator & aggregator;
    Table & table;
    std::optional<Range> range;
};

}
