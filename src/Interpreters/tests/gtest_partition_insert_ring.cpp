#include <gtest/gtest.h>

#include <Interpreters/HashJoin/HashJoinTable.h>
#include <Interpreters/HashJoin/PartitionInsertRing.h>
#include <Interpreters/RowRefs.h>
#include <Common/Arena.h>
#include <Common/HashTable/Hash.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/iota.h>

#include <algorithm>
#include <optional>

using namespace DB;
using namespace DB::JoinPartitionedBuild;

namespace
{

struct KeyStores
{
    VectorWithMemoryTracking<size_t> rows;
    size_t inserts = 0;

    bool operator==(const KeyStores &) const = default;
};

struct RingCase
{
    size_t cells = 1024;
    bool may_grow = true;
    RobinHoodMode robin_hood_mode = RobinHoodMode::Never;
    size_t prefill = 0;
    bool reaches_growth_test = true;
    std::optional<size_t> refused_row = std::nullopt;
    bool hands_off_mid_slice = false;
    bool take_last = false;
};

template <HashJoin::Type TYPE, typename Maps>
void checkRingMatchesSequential(
    const VectorWithMemoryTracking<typename JoinMapOf<TYPE, Maps>::key_type> & keys, const RingCase & test)
{
    static_assert(std::is_same_v<Maps, HashJoin::MapsOne> || std::is_same_v<Maps, HashJoin::MapsAll>);
    using Map = typename JoinMapOf<TYPE, Maps>::Impl;
    using Key = typename Map::key_type;
    using Mapped = typename Map::mapped_type;
    using StoreLog = MapWithMemoryTracking<Key, KeyStores>;

    Arena ring_pool;
    Arena sequential_pool;
    JoinGrowthStop ring_stop{.growth_disabled = !test.may_grow};
    JoinGrowthStop sequential_stop{.growth_disabled = !test.may_grow};
    Map ring_map;
    Map sequential_map;
    const auto prepare = [&](Map & map, JoinGrowthStop & stop)
    {
        map.getGrower().setRobinHoodMode(test.robin_hood_mode, nullptr);
        map.resizeWithMaxFill(test.cells, HashJoin::JoinTwoLevelHashTableGrower::round_max_fill_percent, /*robin_hood=*/false);
        map.getGrower().growth_stop = &stop;
    };
    prepare(ring_map, ring_stop);
    prepare(sequential_map, sequential_stop);

    StoreLog ring_log;
    StoreLog sequential_log;
    const auto make_store = [&keys, &test](StoreLog & log, Arena & pool)
    {
        return [&](size_t i, typename Map::LookupResult it, bool inserted)
        {
            /// The zero-key slot has no stored key to compare.
            if (keys[i] != Key{})
                EXPECT_TRUE(it->getKey() == keys[i]) << "row " << i;
            if (inserted || (std::is_same_v<Maps, HashJoin::MapsOne> && test.take_last))
                new (&it->getMapped()) Mapped(0, i);
            else if constexpr (std::is_same_v<Maps, HashJoin::MapsAll>)
                it->getMapped().insert(RowRef(0, i).encode(), pool);
            KeyStores & stores = log[keys[i]];
            stores.rows.push_back(i);
            stores.inserts += inserted;
        };
    };
    const auto ring_store = make_store(ring_log, ring_pool);
    const auto sequential_store = make_store(sequential_log, sequential_pool);
    const auto key_at = [&keys](size_t i) { return keys[i]; };

    const auto emplace_row = [&keys](Map & map, const JoinGrowthStop & stop, const auto & store, size_t i)
    {
        typename Map::LookupResult it;
        bool inserted = false;
        map.emplace(keys[i], it, inserted, map.hash(keys[i]));
        store(i, it, inserted);
        return !(inserted && stop.growth_refused);
    };

    for (size_t i = 0; i < test.prefill; ++i)
    {
        ASSERT_TRUE(emplace_row(ring_map, ring_stop, ring_store, i));
        ASSERT_TRUE(emplace_row(sequential_map, sequential_stop, sequential_store, i));
    }

    size_t sequential_end = test.prefill;
    while (sequential_end < keys.size() && emplace_row(sequential_map, sequential_stop, sequential_store, sequential_end))
        ++sequential_end;

    const size_t cells_before = ring_map.getBufferSizeInCells();
    const auto ring_run_store = [&](size_t i, typename Map::LookupResult it, bool inserted)
    {
        EXPECT_LE(ring_map.size(), ring_map.getGrower().maxFill()) << "row " << i;
        ring_store(i, it, inserted);
    };
    size_t ring_one_by_one = 0;
    const auto ring_emplace_row = [&](size_t i)
    {
        EXPECT_LT(roomBeforeGrowth(ring_map), insert_ring_min_rows) << "row " << i;
        ++ring_one_by_one;
        return emplace_row(ring_map, ring_stop, ring_store, i);
    };
    size_t mid_slice_hand_offs = 0;
    size_t ring_end = test.prefill;
    while (ring_end < keys.size())
    {
        const size_t ring_begin = ring_end;
        const size_t end = std::min(keys.size(), (ring_begin / max_insert_rows + 1) * max_insert_rows);
        if (!insertWithRing(ring_map, ring_end, end, key_at, ring_run_store, ring_emplace_row))
            break;
        mid_slice_hand_offs += ring_begin < ring_end && ring_end < end;
        while (ring_end < end && emplace_row(ring_map, ring_stop, ring_store, ring_end))
            ++ring_end;
        if (ring_end < end)
            break;
    }

    EXPECT_EQ(ring_end, sequential_end);
    if (test.refused_row)
        EXPECT_EQ(sequential_end, *test.refused_row);
    /// Only the order of rows with the same key must match.
    EXPECT_TRUE(ring_log == sequential_log);

    const auto check_cell = [&](const Map & map, const Key & key, const KeyStores & stores)
    {
        const auto * cell = map.find(key);
        ASSERT_NE(cell, nullptr);
        if (key != Key{})
            EXPECT_TRUE(cell->getKey() == key);
        if constexpr (std::is_same_v<Maps, HashJoin::MapsOne>)
        {
            EXPECT_EQ(cell->getMapped().rowNo(), test.take_last ? stores.rows.back() : stores.rows.front());
        }
        else
        {
            VectorWithMemoryTracking<size_t> rows;
            for (auto it = cell->getMapped().begin(); it.ok(); ++it)
                rows.push_back(refWordRowNo(*it));
            std::ranges::sort(rows);
            EXPECT_EQ(rows, stores.rows);
        }
    };
    for (const auto & [map, log] : {std::pair{&ring_map, &ring_log}, std::pair{&sequential_map, &sequential_log}})
        for (const auto & [key, stores] : *log)
        {
            EXPECT_EQ(stores.inserts, 1uz);
            check_cell(*map, key, stores);
        }
    EXPECT_EQ(ring_map.size(), sequential_map.size());
    EXPECT_EQ(ring_map.size(), ring_log.size());
    EXPECT_EQ(ring_map.hasZero(), sequential_map.hasZero());
    EXPECT_EQ(ring_map.getBufferSizeInCells(), sequential_map.getBufferSizeInCells());
    EXPECT_EQ(ring_map.isRobinHood(), sequential_map.isRobinHood());
    EXPECT_EQ(ring_stop.growth_refused, sequential_stop.growth_refused);

    EXPECT_LT(ring_one_by_one, (ring_end - test.prefill) / 2);
    if (test.reaches_growth_test)
    {
        EXPECT_GT(ring_one_by_one, 0uz);
        if (test.may_grow)
            EXPECT_GT(ring_map.getBufferSizeInCells(), cells_before);
    }
    else
        EXPECT_EQ(ring_one_by_one, 0uz);

    EXPECT_EQ(mid_slice_hand_offs, test.hands_off_mid_slice ? 1uz : 0uz);
    if (test.hands_off_mid_slice)
        EXPECT_TRUE(ring_map.isRobinHood());
}

}

TEST(PartitionInsertRing, MatchesSequentialInsert)
{
    VectorWithMemoryTracking<UInt64> keys(150000);
    for (size_t i = 0; i < keys.size(); ++i)
        keys[i] = i % 997 == 0 ? 0 : 1 + intHash64(i) % 20000;
    for (const size_t prefill : {0uz, 1000uz, 30000uz})
    {
        SCOPED_TRACE(prefill);
        /// After 30000 rows the map has its last size.
        checkRingMatchesSequential<HashJoin::Type::two_level_key64, HashJoin::MapsOne>(
            keys, {.prefill = prefill, .reaches_growth_test = prefill < 30000});
    }
    checkRingMatchesSequential<HashJoin::Type::two_level_key64, HashJoin::MapsOne>(keys, {.take_last = true});
    {
        SCOPED_TRACE("refused growth");
        checkRingMatchesSequential<HashJoin::Type::two_level_key64, HashJoin::MapsOne>(keys, {.cells = 16384, .may_grow = false});
    }
    {
        /// At 75% of 16384 cells, the next distinct key stays in the map but stops the round.
        SCOPED_TRACE("distinct keys, refused growth");
        VectorWithMemoryTracking<UInt64> distinct_keys(max_insert_rows);
        iota(distinct_keys.data(), distinct_keys.size(), UInt64{1});
        checkRingMatchesSequential<HashJoin::Type::two_level_key64, HashJoin::MapsOne>(
            distinct_keys, {.cells = 16384, .may_grow = false, .refused_row = 12288});
    }
    {
        /// The first slice fills a 65536-cell bucket enough to switch to Robin Hood probing.
        SCOPED_TRACE("Robin Hood");
        VectorWithMemoryTracking<UInt64> many_keys(200000);
        for (size_t i = 0; i < many_keys.size(); ++i)
            many_keys[i] = 1 + intHash64(i) % 60000;
        checkRingMatchesSequential<HashJoin::Type::two_level_key64, HashJoin::MapsOne>(
            many_keys, {.robin_hood_mode = RobinHoodMode::Always, .hands_off_mid_slice = true});
    }

    /// Wide cells can cross a cache line and need a second prefetch.
    VectorWithMemoryTracking<UInt256> wide_keys(100000);
    for (size_t i = 0; i < wide_keys.size(); ++i)
        wide_keys[i] = i % 1009 == 0 ? UInt256{} : UInt256{1 + intHash64(i) % 30000, UInt64{i % 3}, UInt64{0}, UInt64{7}};
    checkRingMatchesSequential<HashJoin::Type::two_level_keys256, HashJoin::MapsAll>(wide_keys, {.cells = 4096});
}
