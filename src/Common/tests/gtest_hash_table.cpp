#include <iomanip>
#include <limits>
#include <numeric>
#include <random>
#include <ranges>
#include <unordered_map>

#include <Interpreters/AggregationCommon.h>

#include <base/arithmeticOverflow.h>
#include <Common/HashTable/HashMap.h>
#include <Common/HashTable/HashSet.h>
#include <Common/HashTable/StringHashMap.h>
#include <Common/HashTable/TwoLevelHashMap.h>
#include <Common/HashTable/Hash.h>
#include <Common/MemoryTracker.h>
#include <Common/iota.h>

#include <IO/ReadBufferFromString.h>
#include <IO/WriteHelpers.h>

#include <gtest/gtest.h>


using namespace DB;

namespace
{
std::vector<UInt64> getVectorWithNumbersUpToN(size_t n)
{
    std::vector<UInt64> res(n);
    iota(res.data(), res.size(), UInt64(0));
    return res;
}

}


/// To test dump functionality without using other hashes that can change
template <typename T>
struct DummyHash
{
    size_t operator()(T key) const { return T(key); }
};

template<typename HashTable>
std::set<std::string> convertToSet(const HashTable & table)
{
    std::set<std::string> result;

    for (auto v: table)
        result.emplace(toString(v.getValue()));

    return result;
}


TEST(HashTable, Insert)
{
    using Cont = HashSet<int, DefaultHash<int>, HashTableGrowerWithPrecalculation<1>>;

    Cont cont;

    cont.insert(1);
    cont.insert(2);

    ASSERT_EQ(cont.size(), 2);
}

TEST(HashTable, Emplace)
{
    using Cont = HashSet<int, DefaultHash<int>, HashTableGrowerWithPrecalculation<1>>;

    Cont cont;

    Cont::LookupResult it = {};
    bool inserted = false;
    cont.emplace(1, it, inserted);
    ASSERT_EQ(it->getKey(), 1);
    ASSERT_EQ(inserted, true);

    cont.emplace(2, it, inserted);
    ASSERT_EQ(it->getKey(), 2);
    ASSERT_EQ(inserted, true);

    cont.emplace(1, it, inserted);
    ASSERT_EQ(it->getKey(), 1);
    ASSERT_EQ(inserted, false);
}

TEST(HashTable, Lookup)
{
    using Cont = HashSet<int, DefaultHash<int>, HashTableGrowerWithPrecalculation<1>>;

    Cont cont;

    cont.insert(1);
    cont.insert(2);

    Cont::LookupResult it = cont.find(1);
    ASSERT_TRUE(it != nullptr);

    it = cont.find(2);
    ASSERT_TRUE(it != nullptr);

    it = cont.find(3);
    ASSERT_TRUE(it == nullptr);
}

TEST(HashTable, Iteration)
{
    using Cont = HashSet<int, DefaultHash<int>, HashTableGrowerWithPrecalculation<1>>;

    Cont cont;

    cont.insert(1);
    cont.insert(2);
    cont.insert(3);

    std::set<std::string> expected = {"1", "2", "3"};
    std::set<std::string> actual = convertToSet(cont);

    ASSERT_EQ(actual, expected);
}

TEST(HashTable, Erase)
{
    {
        /// Check zero element deletion
        using Cont = HashSet<int, DummyHash<int>, HashTableGrowerWithPrecalculation<4>>;
        Cont cont;

        cont.insert(0);

        ASSERT_TRUE(cont.find(0) != nullptr && cont.find(0)->getKey() == 0);

        cont.erase(0);

        ASSERT_TRUE(cont.find(0) == nullptr);
    }
    {
        using Cont = HashSet<int, DummyHash<int>, HashTableGrowerWithPrecalculation<4>>;
        Cont cont;

        /// [.(1)..............] erase of (1).
        cont.insert(1);

        ASSERT_TRUE(cont.find(1) != nullptr && cont.find(1)->getKey() == 1);

        cont.erase(1);

        ASSERT_TRUE(cont.find(1) == nullptr);
    }
    {
        using Cont = HashSet<int, DummyHash<int>, HashTableGrowerWithPrecalculation<4>>;
        Cont cont;

        /// [.(1)(2)(3)............] erase of (1) does not break search for (2) (3).
        cont.insert(1);
        cont.insert(2);
        cont.insert(3);
        cont.erase(1);

        ASSERT_TRUE(cont.find(1) == nullptr);
        ASSERT_TRUE(cont.find(2) != nullptr && cont.find(2)->getKey() == 2);
        ASSERT_TRUE(cont.find(3) != nullptr && cont.find(3)->getKey() == 3);

        cont.erase(2);
        cont.erase(3);
        ASSERT_TRUE(cont.find(2) == nullptr);
        ASSERT_TRUE(cont.find(3) == nullptr);
        ASSERT_EQ(cont.size(), 0);
    }
    {
        using Cont = HashSet<int, DummyHash<int>, HashTableGrowerWithPrecalculation<4>>;
        Cont cont;

        /// [.(1)(17).............] erase of (1) breaks search for (17) because their natural position is 1.
        cont.insert(1);
        cont.insert(17);
        cont.erase(1);

        ASSERT_TRUE(cont.find(1) == nullptr);
        ASSERT_TRUE(cont.find(17) != nullptr && cont.find(17)->getKey() == 17);
    }
    {
        using Cont = HashSet<int, DummyHash<int>, HashTableGrowerWithPrecalculation<4>>;
        Cont cont;

        /// [.(1)(2)(3)(17)...........] erase of (2) breaks search for (17) because their natural position is 1.

        cont.insert(1);
        cont.insert(2);
        cont.insert(3);
        cont.insert(17);
        cont.erase(2);

        ASSERT_TRUE(cont.find(2) == nullptr);
        ASSERT_TRUE(cont.find(1) != nullptr && cont.find(1)->getKey() == 1);
        ASSERT_TRUE(cont.find(3) != nullptr && cont.find(3)->getKey() == 3);
        ASSERT_TRUE(cont.find(17) != nullptr && cont.find(17)->getKey() == 17);
    }
    {
        using Cont = HashSet<int, DummyHash<int>, HashTableGrowerWithPrecalculation<4>>;
        Cont cont;

        /// [(16)(30)............(14)(15)] erase of (16) breaks search for (30) because their natural position is 14.
        cont.insert(14);
        cont.insert(15);
        cont.insert(16);
        cont.insert(30);
        cont.erase(16);

        ASSERT_TRUE(cont.find(16) == nullptr);
        ASSERT_TRUE(cont.find(14) != nullptr && cont.find(14)->getKey() == 14);
        ASSERT_TRUE(cont.find(15) != nullptr && cont.find(15)->getKey() == 15);
        ASSERT_TRUE(cont.find(30) != nullptr && cont.find(30)->getKey() == 30);
    }
    {
        using Cont = HashSet<int, DummyHash<int>, HashTableGrowerWithPrecalculation<4>>;
        Cont cont;

        /// [(16)(30)............(14)(15)] erase of (15) breaks search for (30) because their natural position is 14.
        cont.insert(14);
        cont.insert(15);
        cont.insert(16);
        cont.insert(30);
        cont.erase(15);

        ASSERT_TRUE(cont.find(15) == nullptr);
        ASSERT_TRUE(cont.find(14) != nullptr && cont.find(14)->getKey() == 14);
        ASSERT_TRUE(cont.find(16) != nullptr && cont.find(16)->getKey() == 16);
        ASSERT_TRUE(cont.find(30) != nullptr && cont.find(30)->getKey() == 30);
    }
    {
        using Cont = HashSet<int, DefaultHash<int>, HashTableGrowerWithPrecalculation<1>>;
        Cont cont;

        for (int i = 0; i < 5000; ++i)
        {
            cont.insert(i);
        }

        for (int i = 0; i < 2500; ++i)
        {
            cont.erase(i);
        }

        for (int i = 5000; i < 10000; ++i)
        {
            cont.insert(i);
        }

        for (int i = 5000; i < 10000; ++i)
        {
            cont.erase(i);
        }

        for (int i = 2500; i < 5000; ++i)
        {
            cont.erase(i);
        }

        ASSERT_EQ(cont.size(), 0);
    }
}

TEST(HashTable, SerializationDeserialization)
{
    {
        /// Use dummy hash to make it reproducible if default hash implementation will be changed
        using Cont = HashSet<int, DummyHash<int>, HashTableGrowerWithPrecalculation<1>>;

        Cont cont;

        cont.insert(1);
        cont.insert(2);
        cont.insert(3);

        WriteBufferFromOwnString wb;
        cont.writeText(wb);

        std::string expected = "3,1,2,3";

        ASSERT_EQ(wb.str(), expected);

        ReadBufferFromString rb(expected);

        Cont deserialized;
        deserialized.readText(rb);
        ASSERT_EQ(convertToSet(cont), convertToSet(deserialized));
    }
    {
        using Cont = HashSet<int, DefaultHash<int>, HashTableGrowerWithPrecalculation<1>>;

        Cont cont;

        cont.insert(1);
        cont.insert(2);
        cont.insert(3);

        WriteBufferFromOwnString wb;
        cont.write(wb);

        ReadBufferFromString rb(wb.str());

        Cont deserialized;
        deserialized.read(rb);
        ASSERT_EQ(convertToSet(cont), convertToSet(deserialized));
    }
    {
        using Cont = HashSet<int, DummyHash<int>, HashTableGrowerWithPrecalculation<1>>;
        Cont cont;

        WriteBufferFromOwnString wb;
        cont.writeText(wb);

        std::string expected = "0";
        ASSERT_EQ(wb.str(), expected);

        ReadBufferFromString rb(expected);

        Cont deserialized;
        deserialized.readText(rb);
        ASSERT_EQ(convertToSet(cont), convertToSet(deserialized));
    }
    {
        using Cont = HashSet<UInt128, UInt128TrivialHash>;
        Cont cont;

        WriteBufferFromOwnString wb;
        cont.write(wb);

        std::string expected;
        expected += static_cast<char>(0);

        ASSERT_EQ(wb.str(), expected);

        ReadBufferFromString rb(expected);

        Cont deserialized;
        deserialized.read(rb);
        ASSERT_EQ(convertToSet(cont), convertToSet(deserialized));
    }
}

template <typename T>
struct IdentityHash
{
    size_t operator()(T x) const { return x; }
};

struct OneElementResizeGrower
{
    /// If collision resolution chains are contiguous, we can implement erase operation by moving the elements.
    static constexpr auto performs_linear_probing_with_single_step = true;

    static constexpr size_t initial_count = 1;

    [[nodiscard]] size_t bufSize() const { return buf_size; }

    [[nodiscard]] size_t place(size_t x) const { return x % buf_size; }

    [[nodiscard]] size_t next(size_t pos) const { return (pos + 1) % buf_size; }

    [[nodiscard]] bool overflow(size_t elems) const { return elems >= buf_size; }

    void increaseSize() { ++buf_size; }

    void set(size_t) { }

    void setBufSize(size_t buf_size_) { buf_size = buf_size_; }

    size_t buf_size = initial_count;
};

TEST(HashTable, Resize)
{
    {
        /// Test edge case if after resize all cells are resized in end of buf and will take half of
        /// hash table place.
        using HashSet = HashSet<int, IdentityHash<int>, OneElementResizeGrower>;
        HashSet cont;

        cont.insert(3);
        cont.insert(1);

        std::set<std::string> expected = {"1", "3"};
        std::set<std::string> actual = convertToSet(cont);

        ASSERT_EQ(actual, expected);
    }
}


using HashSetContent = std::vector<UInt64>;

class TwoLevelHashSetFixture : public ::testing::TestWithParam<HashSetContent>
{
};


TEST_P(TwoLevelHashSetFixture, WriteAsSingleLevel)
{
    using Key = UInt64;

    {
        const auto & hash_set_content = GetParam();

        TwoLevelHashSet<Key, HashCRC32<Key>> two_level;
        for (const auto & elem : hash_set_content)
            two_level.insert(elem);

        WriteBufferFromOwnString wb;
        two_level.writeAsSingleLevel(wb);

        ReadBufferFromString rb(wb.str());
        HashSet<Key, HashCRC32<Key>> single_level;
        single_level.read(rb);

        EXPECT_EQ(single_level.size(), hash_set_content.size());
        for (const auto & elem : hash_set_content)
            EXPECT_NE(single_level.find(elem), nullptr);
    }
}


INSTANTIATE_TEST_SUITE_P(
    TwoLevelHashSetTests,
    TwoLevelHashSetFixture,
    ::testing::Values(
        HashSetContent{},
        getVectorWithNumbersUpToN(1),
        getVectorWithNumbersUpToN(100),
        getVectorWithNumbersUpToN(1000),
        getVectorWithNumbersUpToN(10000),
        getVectorWithNumbersUpToN(100000),
        getVectorWithNumbersUpToN(1000000)));


class TwoLevelHashSetMergingFixture : public ::testing::TestWithParam<std::tuple<size_t, bool, bool>>
{
};


TEST_P(TwoLevelHashSetMergingFixture, MergeWithSingleLevelSet)
{
    using Key = UInt64;

    const auto [set_size, two_level_has_zero, single_level_has_zero] = GetParam();

    TwoLevelHashSet<Key, HashCRC32<Key>> two_level;
    for (size_t elem = 1; elem < set_size + 1; ++elem)
        two_level.insert(elem);
    if (two_level_has_zero)
        two_level.insert(0);

    HashSet<Key, HashCRC32<Key>> single_level;
    for (size_t elem = 42; elem < set_size + 42; ++elem)
        single_level.insert(elem);
    if (single_level_has_zero)
        single_level.insert(0);

    two_level.merge(single_level);

    ASSERT_EQ(two_level.size(), 2 * set_size + ((two_level_has_zero || single_level_has_zero) ? 1 : 0));

    if (two_level_has_zero || single_level_has_zero)
        ASSERT_NE(two_level.find(0), nullptr);
    else
        ASSERT_EQ(two_level.find(0), nullptr);

    for (size_t elem = 1; elem < set_size + 1; ++elem)
        ASSERT_NE(two_level.find(elem), nullptr);

    for (size_t elem = 42; elem < set_size + 42; ++elem)
        ASSERT_NE(two_level.find(elem), nullptr);
}


INSTANTIATE_TEST_SUITE_P(
    TwoLevelHashSetMergingTests,
    TwoLevelHashSetMergingFixture,
    ::testing::Values(
        std::make_tuple(0, false, false),
        std::make_tuple(0, false, true),
        std::make_tuple(0, true, false),
        std::make_tuple(0, true, true),

        std::make_tuple(1, false, false),
        std::make_tuple(1, false, true),
        std::make_tuple(1, true, false),
        std::make_tuple(1, true, true),

        std::make_tuple(10, false, false),
        std::make_tuple(10, false, true),
        std::make_tuple(10, true, false),
        std::make_tuple(10, true, true)
    )
);

TEST(HashTable, StringHashMapMoveConstructorDoesNotAllocate)
{
    /// Populate a StringHashMap that covers all five sub-maps:
    /// m0 (empty key), m1 (1-8 bytes), m2 (9-16 bytes), m3 (17-24 bytes), ms (25+ bytes).
    /// Then move-construct it under DENY_ALLOCATIONS_IN_SCOPE to verify
    /// the move constructor does not allocate memory.

    using Map = StringHashMap<UInt64>;
    Map src;

    std::pair<std::string, UInt64> entries[] = {
        {"", 0},                              // m0 (empty key)
        {"hello", 1},                         // m1 (1-8 bytes)
        {"medium_key_9abc", 2},               // m2 (9-16 bytes)
        {"long_key_17bytes_value", 3},        // m3 (17-24 bytes)
        {"this_is_a_very_long_key_value!!", 4}, // ms (25+ bytes)
    };

    for (const auto & [key, value] : entries)
    {
        Map::LookupResult it;
        bool inserted = false;
        std::string_view key_view = key;
        src.emplace(key_view, it, inserted);
        ASSERT_TRUE(inserted);
        it->getMapped() = value;
    }

    auto check_map = [&](const auto & map)
    {
        ASSERT_EQ(map.size(), 5);

        /// Verify all keys are findable in the destination map.
        for (const auto & [key, value] : entries)
        {
            std::string_view key_view = key;
            auto it = map.find(key_view);
            ASSERT_TRUE(it != nullptr) << "key not found after move: size=" << key.size();
            ASSERT_EQ(it->getMapped(), value);
        }
    };

    /// The move constructor must not allocate — it only swaps buffer pointers.
    DENY_ALLOCATIONS_IN_SCOPE;
    Map dst1(std::move(src));
    ALLOW_ALLOCATIONS_IN_SCOPE;

    check_map(dst1);

    DENY_ALLOCATIONS_IN_SCOPE;
    Map dst2 = std::move(dst1);
    ALLOW_ALLOCATIONS_IN_SCOPE;

    check_map(dst2);
}

namespace
{

/// Records the allocation overlap required by the memory tracker before a replacement is admitted.
struct GrowthTrackingAllocator : HashTableAllocator
{
    static inline size_t allocated_bytes = 0;
    static inline size_t peak_bytes = 0;

    void * alloc(size_t bytes)
    {
        void * result = HashTableAllocator::alloc(bytes);
        allocated_bytes += bytes;
        peak_bytes = std::max(peak_bytes, allocated_bytes);
        return result;
    }

    void * realloc(void * buffer, size_t old_bytes, size_t new_bytes)
    {
        peak_bytes = std::max(peak_bytes, allocated_bytes + new_bytes);
        void * result = HashTableAllocator::realloc(buffer, old_bytes, new_bytes);
        allocated_bytes = allocated_bytes + new_bytes - old_bytes;
        return result;
    }

    void free(void * buffer, size_t bytes)
    {
        HashTableAllocator::free(buffer, bytes);
        allocated_bytes -= bytes;
    }
};


template <typename Grower>
void checkGrowthAllocations()
{
    using Table = HashSet<UInt64, DefaultHash<UInt64>, Grower, GrowthTrackingAllocator>;
    Table table;
    UInt64 next_key = 1;
    for (size_t additional_keys : {0, 1, 2, 20, 500, 2000, 40000})
    {
        const size_t initial_bytes = GrowthTrackingAllocator::allocated_bytes;
        GrowthTrackingAllocator::peak_bytes = initial_bytes;
        const size_t growth_memory = table.estimateGrowthMemory(additional_keys);
        for (size_t i = 0; i < additional_keys; ++i)
            table.insert(next_key++);
        EXPECT_EQ(GrowthTrackingAllocator::peak_bytes, initial_bytes + growth_memory);
    }
}

}

TEST(HashTableGrowth, MatchesSuccessiveReplacementAllocations)
{
    checkGrowthAllocations<HashTableGrower<2>>();
    checkGrowthAllocations<HashTableGrowerWithPrecalculation<2>>();
    checkGrowthAllocations<TwoLevelHashTableGrower<15>>();
}

TEST(HashTableGrowth, SaturatesAtRepresentableSize)
{
    constexpr size_t max_size = std::numeric_limits<size_t>::max();
    auto check = [&]<typename Key, typename Grower>()
    {
        HashSet<Key, DefaultHash<Key>, Grower> table;
        const size_t initial_bytes = table.getBufferSizeInBytes();
        EXPECT_EQ(table.estimateGrowthMemory(max_size), max_size);
        EXPECT_EQ(table.estimateGrowthMemory(max_size / 2), max_size);
        EXPECT_TRUE(table.empty());
        EXPECT_EQ(table.getBufferSizeInBytes(), initial_bytes);

        table.insert(1);
        EXPECT_EQ(table.estimateGrowthMemory(max_size), max_size);
        EXPECT_EQ(table.size(), 1);
        EXPECT_EQ(table.getBufferSizeInBytes(), initial_bytes);
    };
    check.template operator()<UInt8, HashTableGrower<2>>();
    check.template operator()<UInt64, HashTableGrower<2>>();
    check.template operator()<UInt8, HashTableGrowerWithPrecalculation<2>>();
    check.template operator()<UInt64, HashTableGrowerWithPrecalculation<2>>();
    check.template operator()<UInt8, TwoLevelHashTableGrower<15>>();
    check.template operator()<UInt64, TwoLevelHashTableGrower<15>>();
    check.template operator()<UInt8, StringHashTableGrower<2>>();
    check.template operator()<UInt64, StringHashTableGrower<2>>();
}

TEST(HashTableGrowth, SaturatesCombinedReplacementMemory)
{
    /// Each buffer fits in `size_t`, but accounting for both during replacement exceeds it.
    HashMap<UInt64, std::pair<UInt64, UInt64>> table;
    const size_t initial_bytes = table.getBufferSizeInBytes();
    EXPECT_EQ(table.estimateGrowthMemory(size_t(1) << 58), std::numeric_limits<size_t>::max());
    EXPECT_TRUE(table.empty());
    EXPECT_EQ(table.getBufferSizeInBytes(), initial_bytes);
}

namespace
{

/// Gives access to the internals of a hash table to check the invariants of the collision resolution chains.
template <typename Base>
struct HashTableWithInvariantsCheck : Base
{
    using Base::Base;

    [[nodiscard]] bool isRobinHoodMode() const { return this->isRobinHood(); }

    void checkInvariants() const
    {
        const auto & grower = this->grower;
        if constexpr (CellWithZeroKeyInBuffer<typename Base::cell_type>)
        {
            /// The cell at the remembered position holds the zero key.
            const size_t zero_key_position = this->zero_key_position;
            if (zero_key_position != this->no_zero_key)
            {
                ASSERT_LT(zero_key_position, grower.bufSize());
                ASSERT_TRUE(this->buf[zero_key_position].isZero(*this));
            }
        }

        size_t num_elements = this->hasZero() ? 1 : 0;
        for (size_t i = 0; i < grower.bufSize(); ++i)
        {
            if (this->isEmptyPlace(i))
                continue;
            ++num_elements;

            /// The element is reachable from its optimal position.
            size_t distance = this->distanceFromOptimalPosition(this->buf[i], i);
            for (size_t j = 1; j <= distance; ++j)
                ASSERT_FALSE(this->isEmptyPlace(grower.place(i + grower.bufSize() - j))) << "element at " << i << " is unreachable";

            /// The elements are ordered by their optimal positions.
            /// The buffer size is added to avoid an unsigned wraparound when going back from position zero.
            size_t prev = grower.place(i + grower.bufSize() - 1);
            if (this->isRobinHood() && !this->isEmptyPlace(prev))
                ASSERT_GE(this->distanceFromOptimalPosition(this->buf[prev], prev) + 1, distance) << "elements at " << prev << " and " << i << " are out of order";
        }
        ASSERT_EQ(num_elements, this->size());
    }

    [[nodiscard]] size_t placeOf(const typename Base::cell_type * cell) const { return static_cast<size_t>(cell - this->buf); }
};

/// Many keys share the optimal position, and the chains wrap around the end of the buffer.
struct CollidingHash
{
    size_t operator()(UInt64 key) const { return common::mulIgnoreOverflow(key / 8, 0x9E3779B97F4A7C15ULL); }
};

template <typename Map>
void checkRandomOperations(size_t num_operations, UInt64 max_key, bool with_erase, bool expect_robin_hood = true)
{
    Map map;
    std::unordered_map<UInt64, UInt64> expected;
    std::mt19937_64 rng(42); /// NOLINT(cert-msc32-c,cert-msc51-cpp,bugprone-random-generator-seed) a reproducible sequence
    bool switched_to_robin_hood = false;

    for (size_t i = 0; i < num_operations; ++i)
    {
        UInt64 key = rng() % max_key;
        size_t operation = rng() % 8;
        if (with_erase && operation == 0)
        {
            ASSERT_EQ(map.erase(key), expected.erase(key) != 0);
        }
        else if (operation <= 2)
        {
            auto * it = map.find(key);
            auto expected_it = expected.find(key);
            ASSERT_EQ(it != nullptr, expected_it != expected.end());
            if (it)
                ASSERT_EQ(it->getMapped(), expected_it->second);
        }
        else
        {
            typename Map::LookupResult it;
            bool inserted = false;
            map.emplace(key, it, inserted);
            ASSERT_EQ(inserted, expected.emplace(key, i).second);
            ASSERT_EQ(it->getKey(), key);
            if (inserted)
                new (&it->getMapped()) UInt64(i);
            ASSERT_EQ(it->getMapped(), expected[key]);
        }

        switched_to_robin_hood |= map.isRobinHoodMode();
        if (i % 1000 == 0)
            map.checkInvariants();
    }

    ASSERT_EQ(switched_to_robin_hood, expect_robin_hood);
    map.checkInvariants();
    ASSERT_EQ(map.size(), expected.size());

    size_t num_iterated = 0;
    for (const auto & cell : map)
    {
        /// Stops an iteration that comes back to the cells it visited.
        ASSERT_LT(num_iterated, expected.size());
        ASSERT_EQ(cell.getMapped(), expected.at(cell.getKey()));
        ++num_iterated;
    }
    ASSERT_EQ(num_iterated, expected.size());

    for (const auto & [key, value] : expected)
    {
        auto * it = map.find(key);
        ASSERT_TRUE(it);
        ASSERT_EQ(it->getMapped(), value);
    }
}

using RobinHoodTestGrower = HashTableGrowerWithPrecalculationAndRobinHood<4, 23, 8>;

}

TEST(HashTableRobinHood, RandomOperations)
{
    using Map = HashTableWithInvariantsCheck<HashMap<UInt64, UInt64, DefaultHash<UInt64>, RobinHoodTestGrower>>;
    using MapWithSavedHash = HashTableWithInvariantsCheck<HashMapWithSavedHash<UInt64, UInt64, DefaultHash<UInt64>, RobinHoodTestGrower>>;
    using MapWithCollisions = HashTableWithInvariantsCheck<HashMap<UInt64, UInt64, CollidingHash, RobinHoodTestGrower>>;

    for (bool with_erase : {false, true})
    {
        checkRandomOperations<Map>(200000, 30000, with_erase);
        checkRandomOperations<MapWithSavedHash>(200000, 30000, with_erase);
        checkRandomOperations<MapWithCollisions>(200000, 30000, with_erase);
        /// The table stays small, so the erasures happen on a table with the high load factor.
        checkRandomOperations<Map>(100000, 1000, with_erase);
        checkRandomOperations<MapWithCollisions>(100000, 1000, with_erase);
    }
}

TEST(HashTableZeroKeyInBuffer, RandomOperations)
{
    using Map = HashTableWithInvariantsCheck<HashMapWithZeroKeyInBuffer<UInt64, UInt64, DefaultHash<UInt64>, RobinHoodTestGrower>>;
    using MapWithSavedHash
        = HashTableWithInvariantsCheck<HashMapWithSavedHashAndZeroKeyInBuffer<UInt64, UInt64, DefaultHash<UInt64>, RobinHoodTestGrower>>;
    using MapWithCollisions = HashTableWithInvariantsCheck<HashMapWithZeroKeyInBuffer<UInt64, UInt64, CollidingHash, RobinHoodTestGrower>>;

    for (bool with_erase : {false, true})
    {
        checkRandomOperations<Map>(200000, 30000, with_erase);
        checkRandomOperations<MapWithSavedHash>(200000, 30000, with_erase);
        checkRandomOperations<MapWithCollisions>(200000, 30000, with_erase);
        checkRandomOperations<Map>(100000, 1000, with_erase);
        checkRandomOperations<MapWithCollisions>(100000, 1000, with_erase);
    }
}

TEST(HashTableZeroKeyInBuffer, LinearProbing)
{
    using Map = HashTableWithInvariantsCheck<HashMapWithZeroKeyInBuffer<UInt64, UInt64, CollidingHash>>;
    using MapWithSavedHash = HashTableWithInvariantsCheck<HashMapWithSavedHashAndZeroKeyInBuffer<UInt64, UInt64, CollidingHash>>;

    for (bool with_erase : {false, true})
    {
        checkRandomOperations<Map>(200000, 30000, with_erase, /*expect_robin_hood=*/false);
        checkRandomOperations<MapWithSavedHash>(100000, 1000, with_erase, /*expect_robin_hood=*/false);
        /// Few keys, so the zero key is inserted and erased many times.
        checkRandomOperations<Map>(100000, 64, with_erase, /*expect_robin_hood=*/false);
    }
}

TEST(HashTableZeroKeyInBuffer, EraseAroundZeroKey)
{
    const auto check = [&]<typename Map>(bool robin_hood)
    {
        Map map;
        if (robin_hood)
            map.reserve(1000);
        ASSERT_EQ(map.isRobinHoodMode(), robin_hood);

        const auto insert = [&](UInt64 key)
        {
            typename Map::LookupResult it = nullptr;
            bool inserted = false;
            map.emplace(key, it, inserted);
            ASSERT_TRUE(inserted);
            it->getMapped() = key + 100;
        };

        /// The keys share the optimal position, so the zero key sits inside a collision resolution chain.
        for (UInt64 key : {1, 2, 0, 3})
            insert(key);
        map.checkInvariants();
        ASSERT_TRUE(map.find(0));
        ASSERT_EQ(map.zeroKeyCell(), map.find(0));

        ASSERT_TRUE(map.erase(1));
        map.checkInvariants();
        ASSERT_TRUE(map.find(0));
        ASSERT_EQ(map.find(0)->getMapped(), 100);
        ASSERT_EQ(map.zeroKeyCell(), map.find(0));

        ASSERT_TRUE(map.erase(0));
        map.checkInvariants();
        ASSERT_FALSE(map.find(0));
        ASSERT_FALSE(map.zeroKeyCell());
        ASSERT_FALSE(map.erase(0));
        for (UInt64 key : {2, 3})
            ASSERT_EQ(map.find(key)->getMapped(), key + 100);

        insert(0);
        ASSERT_TRUE(map.erase(2));
        ASSERT_TRUE(map.erase(3));
        map.checkInvariants();
        ASSERT_EQ(map.size(), 1);
        ASSERT_EQ(map.find(0)->getMapped(), 100);
        ASSERT_EQ(map.zeroKeyCell(), map.find(0));
    };

    check.template operator()<HashTableWithInvariantsCheck<HashMapWithZeroKeyInBuffer<UInt64, UInt64, CollidingHash>>>(false);
    check.template operator()<HashTableWithInvariantsCheck<HashMapWithZeroKeyInBuffer<UInt64, UInt64, CollidingHash, RobinHoodTestGrower>>>(
        true);
}

TEST(HashTableZeroKeyInBuffer, IterationVisitsEachKeyOnce)
{
    /// `std::string_view` keys make `forEachValue` take the prefetching iterator above twice this number of cells.
    constexpr size_t num_keys = 10000;
    static_assert(num_keys > 2 * PrefetchingHelper::iterationsToMeasure());
    using Map = HashMapWithSavedHashAndZeroKeyInBuffer<std::string_view, UInt64>;

    /// The empty string is the zero key.
    std::vector<std::string> keys(num_keys);
    for (size_t i = 1; i < num_keys; ++i)
        keys[i] = std::to_string(i);

    Map map;
    for (size_t i = 0; i < num_keys; ++i)
    {
        Map::LookupResult it = nullptr;
        bool inserted = false;
        map.emplace(std::string_view(keys[i]), it, inserted);
        ASSERT_TRUE(inserted);
        it->getMapped() = i;
    }
    ASSERT_EQ(map.find(std::string_view{})->getMapped(), 0);

    /// Stops an iteration that comes back to the cells it visited.
    std::vector<size_t> visits(num_keys);
    size_t num_visits = 0;
    const auto visit = [&](const std::string_view & key, UInt64 mapped)
    {
        if (++num_visits > 2 * num_keys)
            throw std::runtime_error("The iteration visits a key twice");
        if (key != keys[mapped])
            throw std::runtime_error("The iteration visits an empty cell");
        ++visits[mapped];
    };
    ASSERT_NO_THROW({
        for (const auto & cell : map)
            visit(cell.getKey(), cell.getMapped());
    });
    ASSERT_NO_THROW(map.forEachValue([&](const std::string_view & key, UInt64 & mapped) { visit(key, mapped); }));
    for (size_t i = 0; i < num_keys; ++i)
        ASSERT_EQ(visits[i], 2) << i;
}

TEST(HashTableZeroKeyInBuffer, OrderingChainsMovesZeroKey)
{
    /// The optimal position of a key is its bits above 16, so the zero key belongs to cell 0.
    struct HighBitsHash
    {
        size_t operator()(UInt64 key) const { return key >> 16; }
    };
    using Map = HashTableWithInvariantsCheck<HashMapWithZeroKeyInBuffer<UInt64, UInt64, HighBitsHash, RobinHoodTestGrower>>;

    /// Fills a table of 256 cells by linear probing, then switches it to the Robin Hood mode in place, which orders the chains.
    const auto check = [](std::initializer_list<UInt64> keys, size_t zero_key_place_before, size_t zero_key_place_after)
    {
        Map map;
        for (UInt64 home = 100; home < 140; ++home)
            map[home << 16] = home;
        for (UInt64 key : keys)
            map[key] = key + 1;
        ASSERT_EQ(map.getBufferSizeInCells(), 256);
        ASSERT_FALSE(map.isRobinHoodMode());
        ASSERT_EQ(map.zeroKeyCell(), map.find(0));
        ASSERT_EQ(map.placeOf(map.find(0)), zero_key_place_before);

        map.reserve(200);
        ASSERT_EQ(map.getBufferSizeInCells(), 256);
        ASSERT_TRUE(map.isRobinHoodMode());
        map.checkInvariants();
        ASSERT_TRUE(map.find(0));
        ASSERT_EQ(map.find(0)->getMapped(), 1);
        ASSERT_EQ(map.zeroKeyCell(), map.find(0));
        ASSERT_EQ(map.placeOf(map.find(0)), zero_key_place_after);
        for (UInt64 key : keys)
            ASSERT_EQ(map.find(key)->getMapped(), key + 1);
    };

    /// The zero key moves before the key that belongs to cell 1.
    check({5, 1 << 16, 0}, 2, 1);
    /// The key that belongs to cell 255 and wrapped around moves before the zero key, which moves one cell to the right.
    check({(255 << 16) | 1, 0, (255 << 16) | 2}, 0, 1);
}

TEST(HashTableZeroKeyInBuffer, TwoLevelConversionAndOffsets)
{
    using Map = HashMapWithZeroKeyInBuffer<UInt64, UInt64, HashCRC32<UInt64>>;
    using TwoLevelMap = TwoLevelHashMapWithZeroKeyInBuffer<UInt64, UInt64, HashCRC32<UInt64>>;
    constexpr UInt64 num_keys = 100000;

    Map map;
    for (UInt64 key = 0; key < num_keys; ++key)
        map[key] = key + 1;

    TwoLevelMap two_level(map);
    ASSERT_EQ(two_level.size(), num_keys);
    for (UInt64 key = 0; key < num_keys; ++key)
    {
        auto * it = two_level.find(key);
        ASSERT_TRUE(it);
        ASSERT_EQ(it->getMapped(), key + 1);
    }

    two_level.computeBucketPrefix();
    std::vector<bool> seen(two_level.getBufferSizeInCells() + 1);
    size_t num_cells = 0;
    for (auto it = two_level.begin(); it != two_level.end(); ++it)
    {
        const size_t offset = two_level.offsetInternal(it.getPtr());
        ASSERT_GE(offset, 1);
        ASSERT_LE(offset, two_level.getBufferSizeInCells());
        ASSERT_FALSE(seen[offset]);
        seen[offset] = true;
        ++num_cells;
    }
    ASSERT_EQ(num_cells, num_keys);

    const auto * zero_key_cell = two_level.find(0);
    const size_t zero_key_bucket = TwoLevelMap::getBucketFromHash(two_level.hash(0));
    for (size_t bucket = 0; bucket < TwoLevelMap::NUM_BUCKETS; ++bucket)
        ASSERT_EQ(two_level.bucket_cells[bucket].zero_cell, bucket == zero_key_bucket ? zero_key_cell : nullptr) << bucket;
}

namespace
{

/// A key holder that cannot persist its key, like an arena allocation over the memory limit.
struct ThrowingKeyHolder
{
    UInt64 key;
};

UInt64 & keyHolderGetKey(ThrowingKeyHolder & holder) { return holder.key; }
void keyHolderPersistKey(ThrowingKeyHolder &) { throw std::runtime_error("Cannot persist the key"); }
void keyHolderDiscardKey(ThrowingKeyHolder &) {}

}

TEST(HashTableZeroKeyInBuffer, FailedInsertKeepsKeysReachable)
{
    using Map = HashTableWithInvariantsCheck<HashMapWithZeroKeyInBuffer<UInt64, UInt64, CollidingHash, RobinHoodTestGrower>>;
    constexpr UInt64 num_keys = 1000;

    Map map;
    size_t failed_inserts_in_robin_hood_mode = 0;
    for (UInt64 key = 0; key < num_keys; ++key)
    {
        Map::LookupResult it = nullptr;
        bool inserted = false;
        map.emplace(2 * key, it, inserted);
        ASSERT_TRUE(inserted);
        it->getMapped() = 2 * key + 1;

        /// The absent key shares the collision resolution chain of `2 * key`.
        ASSERT_THROW(map.emplace(ThrowingKeyHolder{2 * key + 1}, it, inserted), std::runtime_error);
        failed_inserts_in_robin_hood_mode += map.isRobinHoodMode();
        ASSERT_EQ(map.size(), key + 1);
        for (UInt64 inserted_key = 0; inserted_key <= key; ++inserted_key)
            ASSERT_TRUE(map.find(2 * inserted_key)) << "key " << 2 * inserted_key << " after the failed insert of " << 2 * key + 1;
    }

    ASSERT_GT(failed_inserts_in_robin_hood_mode, 0);
    ASSERT_NO_FATAL_FAILURE(map.checkInvariants());
    for (UInt64 key = 0; key < num_keys; ++key)
    {
        ASSERT_EQ(map.find(2 * key)->getMapped(), 2 * key + 1);
        ASSERT_FALSE(map.find(2 * key + 1));
    }
}

TEST(HashTableRobinHood, GrowerSwitchesInPlace)
{
    HashTableGrowerWithPrecalculationAndRobinHood<4, 23, 8> grower;
    while (grower.bufSize() < 256)
    {
        ASSERT_FALSE(grower.isRobinHood());
        ASSERT_TRUE(grower.overflow(grower.bufSize() / 2 + 1));
        grower.increaseSize();
    }
    ASSERT_EQ(grower.bufSize(), 256);
    ASSERT_FALSE(grower.isRobinHood());

    /// The switch to the Robin Hood mode keeps the size and increases the load factor.
    grower.increaseSize();
    ASSERT_EQ(grower.bufSize(), 256);
    ASSERT_TRUE(grower.isRobinHood());
    ASSERT_FALSE(grower.overflow(230));
    ASSERT_TRUE(grower.overflow(231));

    /// Then the size doubles.
    grower.increaseSize();
    ASSERT_EQ(grower.bufSize(), 512);
    ASSERT_TRUE(grower.isRobinHood());

    grower.set(100);
    ASSERT_EQ(grower.bufSize(), 256);
    ASSERT_FALSE(grower.isRobinHood());
    grower.set(1000);
    ASSERT_EQ(grower.bufSize(), 2048);
    ASSERT_TRUE(grower.isRobinHood());
    grower.set(10000);
    ASSERT_EQ(grower.bufSize(), 16384);
    ASSERT_TRUE(grower.isRobinHood());
}

TEST(HashTableRobinHood, ReserveSwitchesInPlace)
{
    using Map = HashTableWithInvariantsCheck<HashMap<UInt64, UInt64, CollidingHash, RobinHoodTestGrower>>;

    Map map;
    for (UInt64 i = 0; i < 100; ++i)
        map[i * 3] = i;
    ASSERT_EQ(map.getBufferSizeInCells(), 256);
    ASSERT_FALSE(map.isRobinHoodMode());

    /// The reserved number of elements fits into the same buffer with the higher load factor.
    map.reserve(200);
    ASSERT_EQ(map.getBufferSizeInCells(), 256);
    ASSERT_TRUE(map.isRobinHoodMode());
    map.checkInvariants();

    for (UInt64 i = 0; i < 200; ++i)
        map[i * 3] = i;
    ASSERT_EQ(map.getBufferSizeInCells(), 256);
    map.checkInvariants();
}

TEST(HashTableRobinHood, ReserveSerializationAndTwoLevel)
{
    using Map = HashTableWithInvariantsCheck<HashMap<UInt64, UInt64, CollidingHash, RobinHoodTestGrower>>;

    Map map;
    for (UInt64 i = 0; i < 100; ++i)
        map[i * 3] = i;
    ASSERT_FALSE(map.isRobinHoodMode());

    /// Reserving the space for many elements switches to the Robin Hood mode and has to reorder the existing elements.
    map.reserve(10000);
    ASSERT_TRUE(map.isRobinHoodMode());
    map.checkInvariants();
    for (UInt64 i = 0; i < 10000; ++i)
        map[i * 3] = i;
    map.checkInvariants();

    WriteBufferFromOwnString out;
    map.write(out);
    ReadBufferFromString in(out.str());
    Map deserialized;
    deserialized.read(in);
    ASSERT_TRUE(deserialized.isRobinHoodMode());
    deserialized.checkInvariants();
    ASSERT_EQ(deserialized.size(), 10000);

    /// The conversion to the two-level table copies the cells with `insertUniqueNonZero`.
    using TwoLevelMap = TwoLevelHashMap<UInt64, UInt64, CollidingHash, HashTableGrowerWithPrecalculationAndRobinHood<4, 15, 5>>;
    TwoLevelMap two_level(map);
    ASSERT_EQ(two_level.size(), 10000);
    for (UInt64 i = 0; i < 10000; ++i)
    {
        auto * it = two_level.find(i * 3);
        ASSERT_TRUE(it);
        ASSERT_EQ(it->getMapped(), i);
        ASSERT_FALSE(two_level.find(i * 3 + 1));
    }

    for (UInt64 i = 0; i < 10000; ++i)
        ASSERT_TRUE(deserialized.erase(i * 3));
    ASSERT_TRUE(deserialized.empty());
    deserialized.checkInvariants();
}

namespace
{

/// Says yes once it is asked about a bucket of at least `latch_at_cells` cells, and to every question after that.
struct LatchingBudget final : HashTableGrowthBudget
{
    explicit LatchingBudget(size_t latch_at_cells_)
        : latch_at_cells(latch_at_cells_)
    {
    }

    bool preferSmallerTable(size_t /*growth_cells*/, size_t bucket_cells) override
    {
        ++asked;
        latched = latched || bucket_cells >= latch_at_cells;
        return latched;
    }

    size_t latch_at_cells;
    size_t asked = 0;
    bool latched = false;
};

}

TEST(HashTableRobinHood, GrowerOnMemoryPressure)
{
    using Grower = HashTableGrowerWithPrecalculationAndRobinHood<4, 23, 8>;

    LatchingBudget budget(64);
    Grower grower;
    grower.setRobinHoodMode(RobinHoodMode::OnMemoryPressure, &budget);

    /// The budget is asked at every size, also below the size at which the mode `Always` switches. The first answer is no.
    grower.increaseSize();
    ASSERT_EQ(budget.asked, 1);
    ASSERT_EQ(grower.bufSize(), 64);
    ASSERT_FALSE(grower.isRobinHood());

    /// The second one is yes: the bucket switches in place, to the higher load factor.
    grower.increaseSize();
    ASSERT_EQ(budget.asked, 2);
    ASSERT_EQ(grower.bufSize(), 64);
    ASSERT_TRUE(grower.isRobinHood());
    ASSERT_FALSE(grower.overflow(57));
    ASSERT_TRUE(grower.overflow(58));

    /// A bucket in the Robin Hood mode only doubles, and nobody is asked.
    grower.increaseSize();
    ASSERT_EQ(budget.asked, 2);
    ASSERT_EQ(grower.bufSize(), 128);
    ASSERT_TRUE(grower.isRobinHood());

    /// Sizing for a number of elements asks about the plain size, and takes the smallest Robin Hood size on a yes.
    LatchingBudget no(size_t(1) << 40);
    LatchingBudget yes(1);
    Grower plain_sized;
    plain_sized.setRobinHoodMode(RobinHoodMode::OnMemoryPressure, &no);
    plain_sized.set(600);
    ASSERT_EQ(no.asked, 1);
    ASSERT_EQ(plain_sized.bufSize(), 2048);
    ASSERT_FALSE(plain_sized.isRobinHood());

    Grower robin_hood_sized;
    robin_hood_sized.setRobinHoodMode(RobinHoodMode::OnMemoryPressure, &yes);
    robin_hood_sized.set(600);
    ASSERT_EQ(yes.asked, 1);
    ASSERT_EQ(robin_hood_sized.bufSize(), 1024);
    ASSERT_TRUE(robin_hood_sized.isRobinHood());
    ASSERT_FALSE(robin_hood_sized.overflow(600));

    /// 1000 elements need 2048 cells in both modes, so the plain mode is kept without asking.
    Grower same_size;
    same_size.setRobinHoodMode(RobinHoodMode::OnMemoryPressure, &yes);
    same_size.set(1000);
    ASSERT_EQ(yes.asked, 1);
    ASSERT_EQ(same_size.bufSize(), 2048);
    ASSERT_FALSE(same_size.isRobinHood());

    /// The mode `Never` needs no budget, and stays out of the Robin Hood mode past the size at which `Always` switches.
    Grower never;
    never.setRobinHoodMode(RobinHoodMode::Never, nullptr);
    for (size_t i = 0; i < 10; ++i)
        never.increaseSize();
    ASSERT_FALSE(never.isRobinHood());

    Grower never_sized;
    never_sized.setRobinHoodMode(RobinHoodMode::Never, nullptr);
    never_sized.set(600);
    ASSERT_EQ(never_sized.bufSize(), 2048);
    ASSERT_FALSE(never_sized.isRobinHood());
}

TEST(HashTableRobinHood, HalveInRobinHoodMode)
{
    struct Map : HashTableWithInvariantsCheck<HashMap<UInt64, UInt64, CollidingHash, RobinHoodTestGrower>>
    {
        void setMode(RobinHoodMode mode, HashTableGrowthBudget * budget) { this->grower.setRobinHoodMode(mode, budget); }
    };
    constexpr size_t cell_bytes = sizeof(Map::cell_type);
    LatchingBudget never_latches(size_t(1) << 40);

    /// 300 keys grow the hash table to 1024 cells. Half the cells hold up to 460 keys in the Robin Hood mode.
    Map map;
    map.setMode(RobinHoodMode::OnMemoryPressure, &never_latches);
    for (UInt64 key = 0; key < 300; ++key)
        map[key] = key * 10;
    ASSERT_EQ(map.getBufferSizeInBytes(), 1024 * cell_bytes);
    ASSERT_FALSE(map.isRobinHoodMode());

    ASSERT_EQ(map.bytesFreedByHalving(), 512 * cell_bytes);
    ASSERT_EQ(map.halveInRobinHoodMode(), 512 * cell_bytes);
    map.checkInvariants();
    ASSERT_TRUE(map.isRobinHoodMode());
    ASSERT_EQ(map.getBufferSizeInBytes(), 512 * cell_bytes);
    ASSERT_EQ(map.size(), 300);
    for (UInt64 key = 0; key < 300; ++key)
    {
        auto * it = map.find(key);
        ASSERT_TRUE(it);
        ASSERT_EQ(it->getMapped(), key * 10);
    }

    /// A hash table in the Robin Hood mode is not halved again, and grows by doubling.
    ASSERT_EQ(map.bytesFreedByHalving(), 0);
    ASSERT_EQ(map.halveInRobinHoodMode(), 0);
    for (UInt64 key = 300; key < 2000; ++key)
        map[key] = key * 10;
    map.checkInvariants();
    ASSERT_TRUE(map.isRobinHoodMode());
    for (UInt64 key = 0; key < 2000; ++key)
        ASSERT_TRUE(map.find(key));

    /// 470 keys do not fit half the cells, so nothing changes.
    Map full;
    full.setMode(RobinHoodMode::OnMemoryPressure, &never_latches);
    for (UInt64 key = 0; key < 470; ++key)
        full[key] = key;
    ASSERT_EQ(full.getBufferSizeInBytes(), 1024 * cell_bytes);
    ASSERT_EQ(full.bytesFreedByHalving(), 0);
    ASSERT_EQ(full.halveInRobinHoodMode(), 0);
    ASSERT_FALSE(full.isRobinHoodMode());
    full.checkInvariants();
}

TEST(HashTableRobinHood, OnMemoryPressureLeavesACellForUndoingAnInsert)
{
    /// In the Robin Hood mode, an insert that overflows the hash table takes a cell before `resize`, and undoing it when
    /// `resize` throws needs an empty cell. The budget says yes at every size, so the hash table switches at the first size
    /// where that mode holds more elements, 8 cells.
    using Grower = HashTableGrowerWithPrecalculationAndRobinHood<1, 1>;
    LatchingBudget yes(1);
    Grower grower;
    grower.setRobinHoodMode(RobinHoodMode::OnMemoryPressure, &yes);
    while (grower.bufSize() < 1024)
    {
        if (grower.isRobinHood())
        {
            size_t overflowing = 0;
            while (!grower.overflow(overflowing))
                ++overflowing;
            ASSERT_LT(overflowing, grower.bufSize());
        }
        else
            ASSERT_LE(grower.bufSize(), 8);
        grower.increaseSize();
    }
    ASSERT_TRUE(grower.isRobinHood());
}

TEST(HashTableRobinHood, OnMemoryPressureMovesCellsThatOwnMemory)
{
    /// The cells of an `ASOF` map own their lookup vectors.
    struct Map : HashTableWithInvariantsCheck<HashMap<UInt64, std::unique_ptr<UInt64>, CollidingHash, RobinHoodTestGrower>>
    {
        void setMode(RobinHoodMode mode, HashTableGrowthBudget * budget) { this->grower.setRobinHoodMode(mode, budget); }
    };
    const auto check = [](const Map & map, UInt64 keys)
    {
        map.checkInvariants();
        ASSERT_EQ(map.size(), keys);
        for (UInt64 key = 0; key < keys; ++key)
        {
            const auto * it = map.find(key);
            ASSERT_TRUE(it);
            ASSERT_EQ(*it->getMapped(), key * 10);
        }
    };

    LatchingBudget latches_at_64(64);
    Map switched;
    switched.setMode(RobinHoodMode::OnMemoryPressure, &latches_at_64);
    for (UInt64 key = 0; key < 1000; ++key)
        switched[key] = std::make_unique<UInt64>(key * 10);
    ASSERT_TRUE(switched.isRobinHoodMode());
    check(switched, 1000);

    LatchingBudget never_latches(size_t(1) << 40);
    Map halved;
    halved.setMode(RobinHoodMode::OnMemoryPressure, &never_latches);
    for (UInt64 key = 0; key < 300; ++key)
        halved[key] = std::make_unique<UInt64>(key * 10);
    ASSERT_GT(halved.halveInRobinHoodMode(), 0);
    ASSERT_TRUE(halved.isRobinHoodMode());
    check(halved, 300);
}

TEST(HashTableZeroKeyInBuffer, HalveInRobinHoodMode)
{
    struct Map : HashTableWithInvariantsCheck<HashMapWithZeroKeyInBuffer<UInt64, UInt64, CollidingHash, RobinHoodTestGrower>>
    {
        void setMode(RobinHoodMode mode, HashTableGrowthBudget * budget) { this->grower.setRobinHoodMode(mode, budget); }
    };
    LatchingBudget never_latches(size_t(1) << 40);

    Map map;
    map.setMode(RobinHoodMode::OnMemoryPressure, &never_latches);
    for (UInt64 key = 0; key < 300; ++key)
        map[key] = key * 10 + 1;
    ASSERT_FALSE(map.isRobinHoodMode());

    ASSERT_GT(map.halveInRobinHoodMode(), 0);
    map.checkInvariants();
    ASSERT_TRUE(map.isRobinHoodMode());
    ASSERT_EQ(map.size(), 300);
    ASSERT_EQ(map.zeroKeyCell(), map.find(0));
    for (UInt64 key = 0; key < 300; ++key)
    {
        auto * it = map.find(key);
        ASSERT_TRUE(it);
        ASSERT_EQ(it->getMapped(), key * 10 + 1);
    }
}
