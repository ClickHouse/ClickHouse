#include <AggregateFunctions/UniqExactSet.h>
#include <Common/HashTable/HashSet.h>
#include <Common/ThreadPool.h>
#include <Common/VectorWithMemoryTracking.h>

#include <IO/WriteBufferFromString.h>

#include <gtest/gtest.h>

using namespace DB;

namespace
{
/// Instantiate the same concrete type used by AggregateFunctionUniqExact<UInt64>.
using Key = UInt64;
using TestSet = UniqExactSet<Key, HashCRC32<Key>>;

void fillSet(TestSet & set, size_t start, size_t count)
{
    for (size_t i = start; i < start + count; ++i)
    {
        Key key = i;
        set.insert<Key, SetLevelHint::unknown>(std::move(key));
    }
}
}

/// Force a probe chain across the end of both the initial and the grown table.
/// Compare the bytes with the original hash set after each insertion.
TEST(UniqExactSmallSet, SerializedOrderAcrossGrowth)
{
    /// The zero key counts towards the size at which the table grows, inserted before or after the others.
    for (const auto & keys : {std::vector<Key>{63, 127, 191, 255, 319, 383, 447, 511, 0, 0, 63, 575, 639},
                              std::vector<Key>{0, 63, 127, 191, 255, 319, 383, 447, 511, 575}})
    {
        UniqExactSet<Key, TrivialHash> set;
        HashSetWithStackMemory<Key, TrivialHash, 4> reference;
        for (const Key key : keys)
        {
            set.insert<const Key &, SetLevelHint::singleLevel>(key);
            reference.insert(key);

            WriteBufferFromOwnString actual;
            WriteBufferFromOwnString expected;
            set.write(actual);
            reference.write(expected);
            EXPECT_EQ(actual.str(), expected.str()) << key;
        }
    }
}

TEST(UniqExactSmallSet, SerializedOrderAfterTableMerge)
{
    using Set = UniqExactSet<Key, TrivialHash>;
    using Reference = HashSetWithStackMemory<Key, TrivialHash, 4>;
    Set source;
    Reference ref_source;
    for (const Key key : {1, 2, 3, 4, 5, 6, 7, 8, 33})
    {
        source.insert<const Key &, SetLevelHint::singleLevel>(key);
        ref_source.insert(key);
    }

    for (bool empty : {true, false})
    {
        Set dst;
        Reference ref_dst;
        if (!empty)
        {
            /// Keys 15 and 47 collide across the end of the inline table.
            for (const Key key : {15, 47, 0})
            {
                dst.insert<const Key &, SetLevelHint::singleLevel>(key);
                ref_dst.insert(key);
            }
        }

        dst.merge(source);
        ref_dst.merge(ref_source);
        WriteBufferFromOwnString actual;
        WriteBufferFromOwnString expected;
        dst.write(actual);
        ref_dst.write(expected);
        EXPECT_EQ(actual.str(), expected.str()) << empty;
    }
}

/// Test pairwise merge (the existing path) with thread pool.
TEST(UniqExactParallelMerge, PairwiseMerge)
{
    constexpr size_t N = 200'000;

    TestSet a;
    TestSet b;
    fillSet(a, 0, N);
    fillSet(b, N / 2, N);

    ThreadPool pool(CurrentMetrics::end(), CurrentMetrics::end(), CurrentMetrics::end(), 4);
    std::atomic<bool> is_cancelled{false};

    a.merge(b, &pool, &is_cancelled);

    /// a should contain the union: [0, N + N/2)
    ASSERT_EQ(a.size(), N + N / 2);
}

/// Test batch merge (parallelizeMergeMulti) — the new path.
TEST(UniqExactParallelMerge, BatchMergeMulti)
{
    constexpr size_t NUM_SETS = 8;
    constexpr size_t ELEMENTS_PER_SET = 200'000;

    std::vector<TestSet> sets(NUM_SETS);

    /// Each set gets a range that partially overlaps with its neighbors.
    for (size_t s = 0; s < NUM_SETS; ++s)
        fillSet(sets[s], s * (ELEMENTS_PER_SET / 2), ELEMENTS_PER_SET);

    /// Convert to two-level (required for parallelizeMergeMulti fast path).
    for (auto & set : sets)
        set.convertToTwoLevel();

    /// Collect pointers.
    VectorWithMemoryTracking<TestSet *> ptrs;
    ptrs.reserve(NUM_SETS);
    for (auto & set : sets)
        ptrs.push_back(&set);

    ThreadPool pool(CurrentMetrics::end(), CurrentMetrics::end(), CurrentMetrics::end(), 4);
    std::atomic<bool> is_cancelled{false};

    TestSet::parallelizeMergeMulti(ptrs, [](TestSet * p) { return p; }, pool, is_cancelled);

    /// Compute expected size: union of ranges [s * ELEMENTS_PER_SET/2, s * ELEMENTS_PER_SET/2 + ELEMENTS_PER_SET)
    size_t max_val = (NUM_SETS - 1) * (ELEMENTS_PER_SET / 2) + ELEMENTS_PER_SET;
    ASSERT_EQ(sets[0].size(), max_val);
}

/// Test that batch merge with a single set is a no-op.
TEST(UniqExactParallelMerge, BatchMergeSingleSet)
{
    constexpr size_t N = 1000;

    TestSet a;
    fillSet(a, 0, N);
    a.convertToTwoLevel();

    VectorWithMemoryTracking<TestSet *> ptrs = {&a};
    ThreadPool pool(CurrentMetrics::end(), CurrentMetrics::end(), CurrentMetrics::end(), 4);
    std::atomic<bool> is_cancelled{false};

    TestSet::parallelizeMergeMulti(ptrs, [](TestSet * p) { return p; }, pool, is_cancelled);
    ASSERT_EQ(a.size(), N);
}

/// Test batch merge with mixed single-level and two-level sets (fallback path).
TEST(UniqExactParallelMerge, BatchMergeMixedLevels)
{
    constexpr size_t N = 200'000;

    TestSet a;
    TestSet b;
    fillSet(a, 0, N);
    fillSet(b, N, N);

    /// a is two-level (large), b stays at its natural level.
    a.convertToTwoLevel();

    VectorWithMemoryTracking<TestSet *> ptrs = {&a, &b};
    ThreadPool pool(CurrentMetrics::end(), CurrentMetrics::end(), CurrentMetrics::end(), 4);
    std::atomic<bool> is_cancelled{false};

    TestSet::parallelizeMergeMulti(ptrs, [](TestSet * p) { return p; }, pool, is_cancelled);
    ASSERT_EQ(a.size(), 2 * N);
}

/// Test cancellation support.
TEST(UniqExactParallelMerge, BatchMergeCancellation)
{
    constexpr size_t N = 200'000;

    TestSet a;
    TestSet b;
    fillSet(a, 0, N);
    fillSet(b, N, N);
    a.convertToTwoLevel();
    b.convertToTwoLevel();

    VectorWithMemoryTracking<TestSet *> ptrs = {&a, &b};
    ThreadPool pool(CurrentMetrics::end(), CurrentMetrics::end(), CurrentMetrics::end(), 4);
    std::atomic<bool> is_cancelled{true}; /// Pre-cancelled.

    TestSet::parallelizeMergeMulti(ptrs, [](TestSet * p) { return p; }, pool, is_cancelled);
    /// With cancellation, the merge may be partial or empty — just verify no crash.
    ASSERT_LE(a.size(), 2 * N);
}

namespace
{
/// `num_sets` sets with disjoint ranges of `per_set` keys each, the first one of `first_size` keys.
std::vector<TestSet> makeDisjointSets(size_t num_sets, size_t per_set, size_t first_size)
{
    std::vector<TestSet> sets(num_sets);
    fillSet(sets[0], 0, first_size);
    for (size_t s = 1; s < num_sets; ++s)
        fillSet(sets[s], first_size + (s - 1) * per_set, per_set);
    return sets;
}

VectorWithMemoryTracking<TestSet *> pointers(std::vector<TestSet> & sets)
{
    VectorWithMemoryTracking<TestSet *> ptrs;
    for (auto & set : sets)
        ptrs.push_back(&set);
    return ptrs;
}

void prepareAndMerge(std::vector<TestSet> & sets, std::vector<bool> & two_level_after_prepare)
{
    ThreadPool pool(CurrentMetrics::end(), CurrentMetrics::end(), CurrentMetrics::end(), 4);
    std::atomic<bool> is_cancelled{false};
    auto ptrs = pointers(sets);
    auto accessor = [](TestSet * p) { return p; };

    TestSet::parallelizeMergePrepare(ptrs, accessor, pool, is_cancelled);
    two_level_after_prepare.clear();
    for (const auto & set : sets)
        two_level_after_prepare.push_back(set.isTwoLevel());

    TestSet::parallelizeMergeMulti(ptrs, accessor, pool, is_cancelled);
}
}

/// Sets of more than 6000 values on average whose union is two-level: only the destination is converted.
TEST(UniqExactParallelMerge, PrepareConvertsOnlyDestination)
{
    auto sets = makeDisjointSets(32, 8000, 8000);
    std::vector<bool> two_level;
    prepareAndMerge(sets, two_level);

    ASSERT_TRUE(two_level[0]);
    for (size_t s = 1; s < sets.size(); ++s)
        ASSERT_FALSE(two_level[s]) << s;
    ASSERT_EQ(sets[0].size(), 32 * 8000);
}

/// Mixed levels with a single-level destination, at most 6000 values on average: only the destination is converted.
TEST(UniqExactParallelMerge, PrepareConvertsOnlyDestinationOfMixedLevels)
{
    auto sets = makeDisjointSets(32, 1000, 1000);
    fillSet(sets[1], 10'000'000, 150'000);
    ASSERT_TRUE(sets[1].isTwoLevel());
    std::vector<bool> two_level;
    prepareAndMerge(sets, two_level);

    ASSERT_TRUE(two_level[0]);
    ASSERT_TRUE(two_level[1]);
    for (size_t s = 2; s < sets.size(); ++s)
        ASSERT_FALSE(two_level[s]) << s;
    ASSERT_EQ(sets[0].size(), 32 * 1000 + 150'000);
}

/// At most 6000 values on average: nothing is converted, even if the union is two-level.
TEST(UniqExactParallelMerge, PrepareKeepsManySmallSetsAsTheyAre)
{
    auto sets = makeDisjointSets(24, 4400, 4400);
    std::vector<bool> two_level;
    prepareAndMerge(sets, two_level);

    for (size_t s = 0; s < sets.size(); ++s)
        ASSERT_FALSE(two_level[s]) << s;
    ASSERT_EQ(sets[0].size(), 24 * 4400);
}

/// The union stays single-level: nothing is converted.
TEST(UniqExactParallelMerge, PrepareKeepsSmallGroupSingleLevel)
{
    auto sets = makeDisjointSets(8, 10000, 10000);
    std::vector<bool> two_level;
    prepareAndMerge(sets, two_level);

    for (size_t s = 0; s < sets.size(); ++s)
        ASSERT_FALSE(two_level[s]) << s;
    ASSERT_EQ(sets[0].size(), 8 * 10000);
}

/// A two-level destination with single-level sources: the sources are not converted.
TEST(UniqExactParallelMerge, PrepareLeavesTwoLevelDestination)
{
    auto sets = makeDisjointSets(5, 20000, 200000);
    sets[0].convertToTwoLevel();
    std::vector<bool> two_level;
    prepareAndMerge(sets, two_level);

    ASSERT_TRUE(two_level[0]);
    for (size_t s = 1; s < sets.size(); ++s)
        ASSERT_FALSE(two_level[s]) << s;
    ASSERT_EQ(sets[0].size(), 200000 + 4 * 20000);
}

TEST(UniqExactParallelMerge, PrepareConvertsLoneSetOfMoreThan6000Values)
{
    auto sets = makeDisjointSets(1, 0, 6001);
    std::vector<bool> two_level;
    prepareAndMerge(sets, two_level);
    ASSERT_TRUE(two_level[0]);
    ASSERT_EQ(sets[0].size(), 6001);

    sets = makeDisjointSets(1, 0, 6000);
    prepareAndMerge(sets, two_level);
    ASSERT_FALSE(two_level[0]);
    ASSERT_EQ(sets[0].size(), 6000);

    sets = makeDisjointSets(1, 0, 6001);
    ThreadPool pool(CurrentMetrics::end(), CurrentMetrics::end(), CurrentMetrics::end(), 4);
    std::atomic<bool> is_cancelled{true};
    TestSet::parallelizeMergePrepare(pointers(sets), [](TestSet * p) { return p; }, pool, is_cancelled);
    ASSERT_FALSE(sets[0].isTwoLevel());
}

/// An empty destination adopts a large source instead of copying it.
TEST(UniqExactParallelMerge, EmptyDestinationAdoptsSource)
{
    std::vector<TestSet> sets(2);
    fillSet(sets[1], 0, 200000);
    ASSERT_TRUE(sets[1].isTwoLevel());
    std::vector<bool> two_level;
    prepareAndMerge(sets, two_level);

    ASSERT_EQ(sets[0].size(), 200000);
    ASSERT_EQ(sets[0].getTwoLevelSet().get(), sets[1].getTwoLevelSet().get());
}
