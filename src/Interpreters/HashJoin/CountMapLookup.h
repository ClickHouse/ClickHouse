#pragma once

#include <Columns/IColumn.h>
#include <Interpreters/HashJoin/AddedColumns.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/HashJoinTable.h>
#include <Interpreters/HashJoin/KeyGetter.h>
#include <Interpreters/HashJoin/ScatteredBlock.h>
#include <Common/Arena.h>
#include <Common/HashTable/ClearableHashMap.h>
#include <Common/PODArray.h>
#include <Common/ProfileEvents.h>
#include <Common/assert_cast.h>

#include <array>
#include <bit>
#include <limits>
#include <thread>

namespace ProfileEvents
{
extern const Event JoinProbePreAggregationRowsChecked;
extern const Event JoinProbePreAggregationGroups;
}

namespace DB
{

namespace ErrorCodes
{
extern const int NOT_IMPLEMENTED;
}

namespace JoinProbe
{

/// The number of rows of each key of a block, for a probe stream of `INTERSECT ALL` and `EXCEPT ALL`.
template <typename Key>
struct SetOperationPreAggregationTable final : public SetOperationProbeState::PreAggregationTable
{
    /// When the table is full, it is emptied.
    static constexpr size_t max_keys = 4096;
    /// Pre-aggregation pays off only when the rows have at most this many distinct keys per row.
    static constexpr double max_keys_per_row = 2.0 / 3.0;
    /// When it does not pay off, it is skipped for this many rows per row it checked.
    static constexpr UInt64 rows_to_skip_per_checked_row = 32;

    using Map = ClearableHashMap<Key, UInt32, DefaultHash<Key>, ClearableHashMapCell<Key, UInt32, DefaultHash<Key>>,
        HashTableGrowerWithPrecalculation<std::bit_width(2 * max_keys - 1)>>;

    Map map;
    UInt64 clears = 0;

    void reset()
    {
        /// Emptying bumps a 32-bit version, so the table is made anew before the version wraps.
        if (++clears == std::numeric_limits<UInt32>::max() - 1)
        {
            map = Map();
            clears = 0;
        }
        else
            map.clear();
    }
};

/// The hash of a direct-addressed map is the key itself, so the pre-aggregation table places those keys by a mix of it.
template <typename Map>
size_t preAggregationHash(size_t map_hash)
{
    if constexpr (is_partitioned_fixed_table<Map>)
        return intHash64(map_hash);
    else
        return map_hash;
}

/// The probe of `INTERSECT ALL` and `EXCEPT ALL`. Each row of `selector` takes one of the right rows of its key that are not
/// used up yet, if one is left. The rows are looked up in groups of rows with one key. For each group, in the order of their
/// first rows, calls `on_group(row, rows, matches)` with the first row of the group, its number of rows, and how many of them
/// took a right row. `bucket_locks` serialize the updates of the probe streams that run it at the same time. `TYPE` is
/// `hash_table.type()`.
template <HashJoin::Type TYPE, typename Maps, typename OnGroup>
ALWAYS_INLINE void lookupWithCounting(
    const HashJoinTable & hash_table,
    const JoinOnKeyColumns & keys,
    const ScatteredBlock::Selector::Range & selector,
    SetOperationProbeState * probe_state,
    RowsSkipBudget & pre_aggregation_skip_budget,
    HashJoin::RightTableData::SetOperationBucketLock * bucket_locks,
    OnGroup && on_group)
{
    using Map = JoinMapOf<TYPE, Maps>;
    using KeyGetter = typename KeyGetterForType<TYPE, const Map>::Type;
    using Key = typename Map::key_type;
    using Table = SetOperationPreAggregationTable<Key>;

    const Map & map = hash_table.mapOf<TYPE, Maps>();
    KeyGetter key_getter
        = createJoinKeyGetter<KeyGetter, /*is_asof_join=*/ false>(keys.key_columns, hash_table.keySizes(), hash_table.keyRange());

    const size_t block_row_begin = selector.first;
    const size_t num_rows = ScatteredBlock::Selector::size(selector);

    if (num_rows >= std::numeric_limits<UInt32>::max()) [[unlikely]]
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Too many rows in left table block for HashJoin: {}", num_rows);

    if constexpr (PreparedKeyGetter<KeyGetter>)
        key_getter.prepareRange(selector, key_getter.skipOrAllSelected(nullptr));

    Arena pool;

    /// The rows of the block with one key, which take their copies from the map with a single lookup.
    struct KeyGroup
    {
        Key key;
        /// How many of the rows took a right row, set by the lookup. Next to `key`, it takes the padding of a key of up to 4 bytes.
        UInt32 matches;
        size_t hash;
        /// How many rows of the block have the key.
        UInt32 num_rows;
        /// One row of the group stands for all of them in the result.
        UInt32 representative_row;
    };

    PODArray<KeyGroup> groups(num_rows);
    size_t num_groups = 0;

    static constexpr size_t num_buckets = NUM_HASH_TABLE_BUCKETS;
    /// The groups of a bucket, as the range [begin, end) of `groups_by_bucket`.
    struct BucketGroups
    {
        UInt32 begin = 0;
        UInt32 end = 0;
    };
    /// Until the groups are sorted, `end` counts the groups of the bucket.
    std::array<BucketGroups, num_buckets> buckets{};

    auto bucket_of = [](const Key & key, size_t hash) ALWAYS_INLINE -> size_t
    {
        /// A one-level map has no buckets, so its keys are split by their hash.
        if constexpr (Map::NUM_BUCKETS > 1)
            return getBucketOfKey<Map>(key, hash);
        else
            return (hash >> 24) & (num_buckets - 1);
    };

    auto add_group = [&](const Key & key, size_t hash, UInt32 group_num_rows, UInt32 representative_row) ALWAYS_INLINE
    {
        groups[num_groups]
            = KeyGroup{.key = key, .matches = 0, .hash = hash, .num_rows = group_num_rows, .representative_row = representative_row};
        ++buckets[bucket_of(key, hash)].end;
        ++num_groups;
    };

    /// The rows [0, pre_aggregated_end) are grouped by key, the remaining rows are groups of size one.
    size_t pre_aggregated_end = 0;
    const bool sample = probe_state && !pre_aggregation_skip_budget.consume(num_rows);
    if (sample)
    {
        auto & table_ptr = probe_state->pre_aggregation_table;
        if (!table_ptr)
            table_ptr = std::make_unique<Table>();
        auto & table = assert_cast<Table &>(*table_ptr);
        table.reset();

        /// Gives the groups of the keys in the table their number of rows, and empties the table.
        size_t first_group_in_table = num_groups;
        auto evict_table_groups = [&]() ALWAYS_INLINE
        {
            for (size_t g = first_group_in_table; g < num_groups; ++g)
                groups[g].num_rows = table.map.find(groups[g].key, preAggregationHash<Map>(groups[g].hash))->getMapped();
            first_group_in_table = num_groups;
            table.reset();
        };

        auto pre_aggregate_rows = [&](size_t begin, size_t end) ALWAYS_INLINE
        {
            for (size_t i = begin; i < end;)
            {
                /// A run of rows that still fits in the table.
                const size_t run_end = i + std::min(end - i, Table::max_keys - (num_groups - first_group_in_table));
                for (; i < run_end; ++i)
                {
                    auto key_holder = getKeyHolderForFind(key_getter, block_row_begin + i, pool);
                    const auto & key = keyHolderGetKey(key_holder);
                    const size_t hash = map.hash(key);

                    typename Table::Map::LookupResult cell = nullptr;
                    bool inserted = false;
                    table.map.emplace(key, cell, inserted, preAggregationHash<Map>(hash));
                    if (inserted)
                    {
                        cell->getMapped() = 1;
                        add_group(key, hash, 0, static_cast<UInt32>(i));
                    }
                    else
                        ++cell->getMapped();
                }
                if (num_groups - first_group_in_table == Table::max_keys)
                    evict_table_groups();
            }
        };

        auto pays_off = [](size_t num_distinct_keys, size_t num_checked_rows)
        {
            return static_cast<double>(num_distinct_keys) <= Table::max_keys_per_row * static_cast<double>(num_checked_rows);
        };

        const size_t sample_end = std::min(num_rows, Table::max_keys);
        pre_aggregate_rows(0, sample_end);
        const bool pays_off_on_sample = pays_off(num_groups, sample_end);

        pre_aggregated_end = pays_off_on_sample ? num_rows : sample_end;
        if (pays_off_on_sample)
            pre_aggregate_rows(sample_end, num_rows);
        evict_table_groups();

        if (!pays_off(num_groups, pre_aggregated_end))
            pre_aggregation_skip_budget.replenish(pre_aggregated_end, Table::rows_to_skip_per_checked_row);

        ProfileEvents::increment(ProfileEvents::JoinProbePreAggregationRowsChecked, pre_aggregated_end);
        ProfileEvents::increment(ProfileEvents::JoinProbePreAggregationGroups, num_groups);
    }

    for (size_t i = pre_aggregated_end; i < num_rows; ++i)
    {
        auto key_holder = getKeyHolderForFind(key_getter, block_row_begin + i, pool);
        const auto & key = keyHolderGetKey(key_holder);
        add_group(key, map.hash(key), 1, static_cast<UInt32>(i));
    }

    size_t num_buckets_to_probe = 0;
    UInt32 position = 0;
    for (auto & bucket : buckets)
    {
        num_buckets_to_probe += bucket.end != 0;
        bucket.begin = position;
        position += bucket.end;
        bucket.end = bucket.begin;
    }

    /// Each group goes to the end of its bucket, which moves `end` from `begin` to the end of the range.
    PODArray<UInt32> groups_by_bucket(num_groups);
    for (size_t g = 0; g < num_groups; ++g)
        groups_by_bucket[buckets[bucket_of(groups[g].key, groups[g].hash)].end++] = static_cast<UInt32>(g);

    while (num_buckets_to_probe > 0)
    {
        bool probed_any = false;
        for (size_t bucket = 0; bucket < num_buckets; ++bucket)
        {
            if (buckets[bucket].begin == buckets[bucket].end)
                continue;

            std::unique_lock lock(bucket_locks[bucket].mutex, std::try_to_lock);
            if (!lock.owns_lock())
                continue;

            for (size_t k = buckets[bucket].begin; k < buckets[bucket].end; ++k)
            {
                const UInt32 g = groups_by_bucket[k];
                auto & group = groups[g];
                UInt32 matches = 0;
                if (const auto * cell = findKeyWithHash(key_getter, map, group.key, group.hash))
                {
                    auto & remaining = cell->getMapped().remaining;
                    matches = static_cast<UInt32>(std::min<Int64>(remaining, group.num_rows));
                    if (matches != 0)
                        remaining -= matches;
                }
                group.matches = matches;
            }

            /// Probed, so its range is emptied.
            buckets[bucket].begin = buckets[bucket].end;
            --num_buckets_to_probe;
            probed_any = true;
        }

        if (!probed_any)
            std::this_thread::yield();
    }

    for (size_t g = 0; g < num_groups; ++g)
        on_group(groups[g].representative_row, groups[g].num_rows, groups[g].matches);
}

}

}
