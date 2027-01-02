#include <gtest/gtest.h>

#include <Common/HashTable/HashMap.h>
#include <Common/HashTable/HashSet.h>
#include <Common/HashTable/TwoLevelHashMap.h>

#include <memory>
#include <mutex>
#include <random>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>


namespace
{

/// Gives access to the protected state of the table. A table with `TwoLevelHashTableGroupedAllocator` grows its buckets
/// together by default, with every constructor.
template <typename Base>
struct Grouped : Base
{
    using Base::Base;

    bool bucketInArena(size_t bucket) { return this->isBucketInArena(bucket); }
    [[nodiscard]] bool bucketAtFillLimit(size_t bucket) const { return this->isBucketAtFillLimit(bucket); }
    static constexpr bool supports() { return Base::supports_grouped_growth; }
};

using Map = Grouped<TwoLevelHashMap<UInt64, UInt64, DefaultHash<UInt64>, TwoLevelHashTableGrower<>, TwoLevelHashTableGroupedAllocator>>;
/// With fewer buckets, the buckets reach the Robin Hood mode with fewer elements.
using Map16 = Grouped<TwoLevelHashMap<UInt64, UInt64, DefaultHash<UInt64>, TwoLevelHashTableGrower<>, TwoLevelHashTableGroupedAllocator, HashMapTable, 4>>;
using Set = Grouped<TwoLevelHashSet<UInt64, DefaultHash<UInt64>, TwoLevelHashTableGrower<>, TwoLevelHashTableGroupedAllocator>>;

static_assert(Map::supports());
static_assert(Map16::supports());
static_assert(Set::supports());

/// The grouped growth is opt-in: the default types keep the plain allocator.
static_assert(!Grouped<TwoLevelHashMap<UInt64, UInt64>>::supports());
static_assert(!Grouped<TwoLevelHashSet<UInt64>>::supports());

std::vector<UInt64> randomKeys(size_t n, UInt64 seed)
{
    std::mt19937_64 rng(seed);
    std::vector<UInt64> keys(n);
    for (auto & key : keys)
        key = rng() % (n * 4);
    keys[0] = 0; /// The zero key is stored separately.
    return keys;
}

/// The buckets in the shared area have the same size. A bucket that reached its fill limit before the table as a whole
/// grows on its own and leaves the area, but that happens only to the buckets with more elements than average,
/// so most of the buckets stay in the area.
template <typename TwoLevel>
void checkSharedArea(TwoLevel & map)
{
    size_t in_arena = 0;
    size_t cells = 0;
    for (size_t i = 0; i < TwoLevel::NUM_BUCKETS; ++i)
    {
        if (!map.bucketInArena(i))
            continue;
        if (in_arena == 0)
            cells = map.impls[i].getBufferSizeInCells();
        ASSERT_EQ(map.impls[i].getBufferSizeInCells(), cells) << i;
        ++in_arena;
    }
    ASSERT_GE(in_arena, TwoLevel::NUM_BUCKETS / 2);
}

}


template <typename Map>
void testInsertFindIterate(std::initializer_list<size_t> sizes)
{
    for (size_t n : sizes)
    {
        auto keys = randomKeys(n, n);
        std::unordered_map<UInt64, UInt64> reference;
        auto map_holder = std::make_unique<Map>();
        auto & map = *map_holder;
        for (UInt64 key : keys)
        {
            map[key] += key + 1;
            reference[key] += key + 1;
        }

        ASSERT_EQ(map.size(), reference.size());
        for (const auto & [key, value] : reference)
        {
            auto * it = map.find(key);
            ASSERT_NE(it, nullptr) << key;
            ASSERT_EQ(it->getMapped(), value);
        }
        ASSERT_EQ(map.find(n * 4 + 1), nullptr);

        size_t iterated = 0;
        for (auto it = map.begin(); it != map.end(); ++it)
            ++iterated;
        ASSERT_EQ(iterated, reference.size());

        if (n >= 100'000)
            checkSharedArea(map);
    }
}

TEST(TwoLevelHashTableGrouped, InsertFindIterate)
{
    if (!HugePageAllocator::hugePageSize())
        GTEST_SKIP() << "the buckets grow together only with transparent huge pages";
    testInsertFindIterate<Map>({10, 1000, 100'000, 1'000'000});
    /// Crosses the 4x growth steps, the switch to the Robin Hood mode and the 2x growth steps after it.
    testInsertFindIterate<Map16>({3'000'000});
}

TEST(TwoLevelHashTableGrouped, Set)
{
    if (!HugePageAllocator::hugePageSize())
        GTEST_SKIP() << "the buckets grow together only with transparent huge pages";
    auto keys = randomKeys(500'000, 1);
    std::unordered_set<UInt64> reference(keys.begin(), keys.end());
    auto set_holder = std::make_unique<Set>();
    auto & set = *set_holder;
    for (UInt64 key : keys)
        set.insert(key);
    ASSERT_EQ(set.size(), reference.size());
    for (UInt64 key : reference)
        ASSERT_NE(set.find(key), nullptr);
    checkSharedArea(set);
}

namespace
{

/// Right after the buckets were moved into the shared area, or while they are far from their fill limit.
bool allBucketsInArenaWithSameSize(Map & map)
{
    for (size_t i = 0; i < Map::NUM_BUCKETS; ++i)
        if (!map.bucketInArena(i) || map.impls[i].getBufferSizeInCells() != map.impls[0].getBufferSizeInCells())
            return false;
    return true;
}

HashMap<UInt64, UInt64> makeSingleLevel(const std::vector<UInt64> & keys)
{
    HashMap<UInt64, UInt64> single_level;
    for (UInt64 key : keys)
        single_level[key] = key * 3 + 1;
    return single_level;
}

}

/// The converting constructor, as in `AggregatedDataVariants::convertToTwoLevel`.
TEST(TwoLevelHashTableGrouped, ConvertFromSingleLevel)
{
    if (!HugePageAllocator::hugePageSize())
        GTEST_SKIP() << "the buckets grow together only with transparent huge pages";
    auto keys = randomKeys(200'000, 2);
    auto single_level = makeSingleLevel(keys);
    ASSERT_TRUE(single_level.has(0));

    auto map = std::make_unique<Map>(single_level);
    ASSERT_EQ(map->size(), single_level.size());
    for (auto it = single_level.begin(); it != single_level.end(); ++it)
    {
        const auto * cell = map->find(it->getKey());
        ASSERT_NE(cell, nullptr) << it->getKey();
        ASSERT_EQ(cell->getMapped(), it->getKey() * 3 + 1);
    }
    const auto * zero = map->find(0);
    ASSERT_NE(zero, nullptr);
    ASSERT_EQ(zero->getMapped(), 1);
    ASSERT_EQ(map->find(keys.size() * 4 + 1), nullptr);

    size_t iterated = 0;
    for (auto it = map->begin(); it != map->end(); ++it)
        ++iterated;
    ASSERT_EQ(iterated, single_level.size());
    ASSERT_TRUE(allBucketsInArenaWithSameSize(*map));

    /// The table keeps growing together after the conversion.
    for (UInt64 key = 1; key <= 2'000'000; ++key)
        (*map)[(1ULL << 40) + key] = key;
    ASSERT_EQ(map->size(), single_level.size() + 2'000'000);
    checkSharedArea(*map);
    ASSERT_EQ(map->find(0)->getMapped(), 1);
}

/// The constructor with a size hint, as in `AggregatedDataVariants::init`.
TEST(TwoLevelHashTableGrouped, SizeHint)
{
    if (!HugePageAllocator::hugePageSize())
        GTEST_SKIP() << "the buckets grow together only with transparent huge pages";
    auto keys = randomKeys(200'000, 2);
    auto single_level = makeSingleLevel(keys);

    const size_t default_cells = std::make_unique<Map>()->impls[0].getBufferSizeInCells();

    auto map = std::make_unique<Map>(1'000'000);
    ASSERT_TRUE(map->empty());
    ASSERT_TRUE(allBucketsInArenaWithSameSize(*map)) << "the size hint preallocates the buckets in the shared area";
    const size_t cells = map->impls[0].getBufferSizeInCells();
    ASSERT_GT(cells, default_cells);

    for (auto it = single_level.begin(); it != single_level.end(); ++it)
        (*map)[it->getKey()] = it->getMapped();
    ASSERT_EQ(map->size(), single_level.size());
    for (auto it = single_level.begin(); it != single_level.end(); ++it)
    {
        const auto * cell = map->find(it->getKey());
        ASSERT_NE(cell, nullptr) << it->getKey();
        ASSERT_EQ(cell->getMapped(), it->getKey() * 3 + 1);
    }

    /// 200 thousand keys fit into the buckets preallocated for a million.
    ASSERT_EQ(map->impls[0].getBufferSizeInCells(), cells);
    ASSERT_TRUE(allBucketsInArenaWithSameSize(*map));

    /// A small hint leaves the buckets at their initial size, each in its own buffer.
    auto small = std::make_unique<Map>(100);
    ASSERT_EQ(small->impls[0].getBufferSizeInCells(), default_cells);
    ASSERT_FALSE(small->bucketInArena(0));
}

TEST(TwoLevelHashTableGrouped, BucketsLeaveTheArena)
{
    if (!HugePageAllocator::hugePageSize())
        GTEST_SKIP() << "the buckets grow together only with transparent huge pages";
    auto keys = randomKeys(100'000, 3);
    std::unordered_map<UInt64, UInt64> reference;
    auto map = std::make_unique<Map>();
    for (UInt64 key : keys)
    {
        (*map)[key] = key;
        reference[key] = key;
    }
    ASSERT_TRUE(map->bucketInArena(5));

    /// A bucket that grows on its own moves to a private buffer.
    auto & bucket = map->impls[5];
    const size_t cells = bucket.getBufferSizeInCells();
    for (UInt64 key = 1; bucket.getBufferSizeInCells() == cells; ++key)
    {
        UInt64 big_key = (1ULL << 40) + key;
        size_t hash_value = map->hash(big_key);
        if (Map::getBucketFromHash(hash_value) != 5)
            continue;
        Map::LookupResult it = nullptr;
        bool inserted = false;
        bucket.emplace(big_key, it, inserted, hash_value);
        it->getMapped() = big_key;
        reference[big_key] = big_key;
    }
    ASSERT_FALSE(map->bucketInArena(5));
    ASSERT_TRUE(map->bucketInArena(6));

    /// A bucket moved to another table keeps the arena alive after the table is destroyed.
    auto other = std::make_unique<Map>();
    other->impls[6] = std::move(map->impls[6]);
    std::swap(map->impls[7], map->impls[8]);
    std::swap(map->impls[7], map->impls[8]);
    map.reset();

    for (auto it = other->impls[6].begin(); it != other->impls[6].end(); ++it)
        ASSERT_EQ(it->getMapped(), reference.at(it->getKey()));
}

TEST(TwoLevelHashTableGrouped, ExistingKeyAtFillLimitDoesNotGrow)
{
    if (!HugePageAllocator::hugePageSize())
        GTEST_SKIP() << "the buckets grow together only with transparent huge pages";
    auto map = std::make_unique<Map>();
    auto & bucket = map->impls[3];

    /// Fill bucket 3 exactly to the limit at which the next new key would grow all buckets.
    std::vector<UInt64> bucket_keys;
    for (UInt64 key = 1; !map->bucketAtFillLimit(3); ++key)
    {
        size_t hash_value = map->hash(key);
        if (Map::getBucketFromHash(hash_value) != 3)
            continue;
        (*map)[key] = key;
        bucket_keys.push_back(key);
    }
    ASSERT_FALSE(bucket_keys.empty());

    const size_t cells = bucket.getBufferSizeInCells();
    const auto * buf = bucket.begin().getPtr();

    /// Inserting existing keys must neither reallocate nor grow any bucket.
    for (int round = 0; round < 3; ++round)
    {
        for (UInt64 key : bucket_keys)
        {
            Map::LookupResult it = nullptr;
            bool inserted = true;
            map->emplace(key, it, inserted);
            ASSERT_FALSE(inserted);
            ASSERT_EQ(it->getMapped(), key);
        }
    }
    ASSERT_EQ(bucket.getBufferSizeInCells(), cells);
    ASSERT_EQ(bucket.begin().getPtr(), buf);
    ASSERT_EQ(map->size(), bucket_keys.size());

    /// A new key grows the bucket. The other buckets are almost empty, so it grows on its own.
    for (UInt64 key = (1ULL << 40);; ++key)
    {
        size_t hash_value = map->hash(key);
        if (Map::getBucketFromHash(hash_value) != 3)
            continue;
        (*map)[key] = key;
        break;
    }
    ASSERT_GT(bucket.getBufferSizeInCells(), cells);
    ASSERT_EQ(map->impls[4].getBufferSizeInCells(), cells);
    ASSERT_FALSE(map->bucketInArena(3));
}

/// The number of elements in the buckets varies. When it is a bit below the fill limit on average, a few buckets
/// reach the limit first. Only these buckets grow, as with independent growth: growing all buckets for them would
/// multiply the memory of the whole table, and external aggregation would spill it.
TEST(TwoLevelHashTableGrouped, FewFullBucketsGrowOnTheirOwn)
{
    if (!HugePageAllocator::hugePageSize())
        GTEST_SKIP() << "the buckets grow together only with transparent huge pages";
    auto map = std::make_unique<Map>();

    /// Fill every bucket to just below its fill limit, then the buckets are in the shared area with the same size.
    UInt64 key = 1;
    for (; map->size() < Map::NUM_BUCKETS * 1500; ++key)
        (*map)[key] = key;
    ASSERT_TRUE(allBucketsInArenaWithSameSize(*map));
    const size_t cells = map->impls[0].getBufferSizeInCells();

    /// Fill one bucket over its limit.
    while (map->impls[7].getBufferSizeInCells() == cells)
    {
        size_t hash_value = map->hash(key);
        if (Map::getBucketFromHash(hash_value) == 7)
            (*map)[key] = key;
        ++key;
    }
    ASSERT_FALSE(map->bucketInArena(7));
    for (size_t i = 0; i < Map::NUM_BUCKETS; ++i)
    {
        if (i == 7)
            continue;
        ASSERT_TRUE(map->bucketInArena(i)) << i;
        ASSERT_EQ(map->impls[i].getBufferSizeInCells(), cells) << i;
    }
}


/// A table can be filled by several threads, with different buckets at the same time, each under the lock of its bucket.
/// It must call `disableGroupedGrowth` first: otherwise `growAllBuckets` moves the buckets that other threads are writing.
/// The TSan build of the unit tests reports a data race if the buckets still grow together.
TEST(TwoLevelHashTableGrouped, ConcurrentFillAfterDisableGroupedGrowth)
{
    constexpr size_t num_threads = 16;
    constexpr UInt64 keys_per_thread = 20000;

    auto map_holder = std::make_unique<Map>();
    auto & map = *map_holder;
    map.disableGroupedGrowth();

    std::vector<std::mutex> bucket_mutexes(Map::NUM_BUCKETS);
    std::vector<std::thread> threads;
    threads.reserve(num_threads);
    for (size_t t = 0; t < num_threads; ++t)
    {
        const UInt64 first_key = t * keys_per_thread + 1;
        threads.emplace_back([&map, &bucket_mutexes, first_key]
        {
            for (UInt64 key = first_key; key < first_key + keys_per_thread; ++key)
            {
                const size_t hash_value = map.hash(key);
                std::lock_guard lock(bucket_mutexes[Map::getBucketFromHash(hash_value)]);
                Map::LookupResult it = nullptr;
                bool inserted = false;
                map.emplace(key, it, inserted, hash_value);
                it->getMapped() = key * 5;
            }
        });
    }
    for (auto & thread : threads)
        thread.join();

    ASSERT_EQ(map.size(), num_threads * keys_per_thread);
    for (UInt64 key = 1; key <= num_threads * keys_per_thread; ++key)
    {
        const auto * cell = map.find(key);
        ASSERT_NE(cell, nullptr) << "key " << key << " was lost";
        ASSERT_EQ(cell->getMapped(), key * 5) << "key " << key;
    }
    for (size_t i = 0; i < Map::NUM_BUCKETS; ++i)
        ASSERT_FALSE(map.bucketInArena(i));
}
