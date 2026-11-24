#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <map>
#include <random>
#include <utility>
#include <vector>

#include <Interpreters/HashJoin/AmacRing.h>
#include <Interpreters/HashJoin/HashJoinPartitionedBuildImpl.h>

using namespace DB;

namespace
{

struct CountingPolicy
{
    struct Ring
    {
        std::array<UInt32, amac_ring_size> row{};
        std::array<UInt8, amac_ring_size> remaining{};
    };

    std::vector<UInt32> & completions;
    size_t & synchronous;

    bool start(Ring & ring, size_t s, size_t row)
    {
        if (row % 5 == 0)
        {
            ++completions[row];
            ++synchronous;
            return false;
        }
        ring.row[s] = static_cast<UInt32>(row);
        ring.remaining[s] = static_cast<UInt8>(row % 4);
        return true;
    }

    AmacStepResult step(Ring & ring, size_t s)
    {
        if (ring.remaining[s] > 0)
        {
            --ring.remaining[s];
            return AmacStepResult::Advance;
        }
        ++completions[ring.row[s]];
        return AmacStepResult::Done;
    }
};

}

TEST(AmacRing, EveryRowCompletesOnce)
{
    /// Every fifth row finishes in `start`, so this many rows fill the ring exactly.
    constexpr size_t full_ring_rows = amac_ring_size * 5 / 4;
    for (const size_t rows : {0uz, 1uz, full_ring_rows - 1, full_ring_rows, full_ring_rows + 1, 10007uz})
    {
        std::vector<UInt32> completions(rows, 0);
        size_t synchronous = 0;
        CountingPolicy policy{completions, synchronous};
        amacRun(policy, rows);
        EXPECT_TRUE(std::ranges::all_of(completions, [](UInt32 count) { return count == 1; })) << "rows " << rows;
        EXPECT_EQ(synchronous, (rows + 4) / 5) << "rows " << rows;
    }
}

namespace
{

using namespace DB::JoinPartitionedBuild::detail;

struct CountingPrefetcher
{
    size_t calls = 0;
    void prefetchAt(size_t) { ++calls; }
};

/// Inserts `keys` into two partitions of `cells` cells: the first `prefill` rows one by one into both, the rest through
/// `insertWithRing` into one and one by one into the other. Then compares, for each key, the rows that `store` saw in their
/// order and whether each row inserted the key.
template <typename Map>
void checkRingMatchesSequential(size_t cells, size_t prefill, const std::vector<typename Map::key_type> & keys)
{
    using View = JoinPartitionedView<Map>;
    using Key = typename Map::key_type;
    View ring_view(/*partition_bits=*/1, /*robin_hood_allowed_=*/false);
    View sequential_view(/*partition_bits=*/1, /*robin_hood_allowed_=*/false);
    for (View * view : {&ring_view, &sequential_view})
    {
        view->configureCommonCapacity(cells, /*robin_hood=*/false);
        view->createPartition(0);
    }
    Map & ring_map = ring_view.partition(0);
    Map & sequential_map = sequential_view.partition(0);

    using StoreLog = std::map<Key, std::vector<std::pair<size_t, bool>>>;
    StoreLog ring_log;
    StoreLog sequential_log;
    const auto key_at = [&keys](size_t i) { return keys[i]; };
    const auto make_store = [&](StoreLog & log)
    {
        return [&log, &keys](size_t i, typename Map::LookupResult it, bool inserted)
        {
            if (keys[i] != Key{})
                EXPECT_EQ(it->getKey(), keys[i]) << "row " << i;
            if (inserted)
                new (&it->getMapped()) typename Map::mapped_type(0, i % 65536);
            log[keys[i]].emplace_back(i, inserted);
        };
    };
    const auto ring_store = make_store(ring_log);
    const auto sequential_store = make_store(sequential_log);

    const auto insert_sequentially = [&](View & view, Map & map, const auto & store, size_t begin, size_t end)
    {
        for (size_t i = begin; i < end; ++i)
        {
            typename Map::LookupResult it;
            bool inserted = false;
            view.template emplaceInPartition<false>(map, keys[i], it, inserted, map.hash(keys[i]));
            store(i, it, inserted);
        }
    };
    insert_sequentially(ring_view, ring_map, ring_store, 0, prefill);
    insert_sequentially(sequential_view, sequential_map, sequential_store, 0, keys.size());

    CountingPrefetcher prefetcher;
    size_t cancellation_checks = 0;
    insertWithRing(ring_view, ring_map, prefill, keys.size(), key_at, ring_store, prefetcher, [&] { ++cancellation_checks; });

    EXPECT_EQ(ring_log, sequential_log);
    EXPECT_EQ(ring_map.size(), sequential_map.size());
    EXPECT_EQ(ring_map.hasZero(), sequential_map.hasZero());
    EXPECT_EQ(ring_map.getBufferSizeInCells(), sequential_map.getBufferSizeInCells());
    size_t expected_checks = 0;
    for (size_t i = prefill; i < keys.size(); ++i)
        expected_checks += (i & 65535) == 65535;
    EXPECT_EQ(cancellation_checks, expected_checks);
    /// Only the rows close to a growth go one by one.
    EXPECT_LT(prefetcher.calls, (keys.size() - prefill) / 2);
}

}

/// Duplicates, zero keys, many growths, and a map that already holds keys and has grown when `insertWithRing` starts.
TEST(PartitionInsertRing, MatchesSequentialInsert)
{
    std::mt19937_64 rng(42);
    std::vector<UInt64> keys(150000);
    for (size_t i = 0; i < keys.size(); ++i)
        keys[i] = i % 997 == 0 ? 0 : 1 + rng() % 20000;
    for (const size_t prefill : {0uz, 1000uz, 30000uz})
    {
        SCOPED_TRACE(prefill);
        checkRingMatchesSequential<JoinPartitionMapOf<HashJoin::Type::key64, HashJoin::MapsOne>>(1024, prefill, keys);
    }

    /// Cells of 40 bytes, which take a second prefetch.
    std::vector<UInt256> wide_keys(100000);
    for (size_t i = 0; i < wide_keys.size(); ++i)
        wide_keys[i] = i % 1009 == 0 ? UInt256{} : UInt256{UInt64{1 + rng() % 30000}, UInt64{i % 3}, UInt64{0}, UInt64{7}};
    checkRingMatchesSequential<JoinPartitionMapOf<HashJoin::Type::keys256, HashJoin::MapsAll>>(4096, 0, wide_keys);
}
