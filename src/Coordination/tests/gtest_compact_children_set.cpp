#include "config.h"

#if USE_NURAFT

#include <gtest/gtest.h>
#include <Common/Exception.h>
#include <Coordination/CompactChildrenSet.h>
#include <base/StringViewHash.h>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_set>
#include <vector>

using namespace DB;

/// We need stable string data that outlives insert/erase operations,
/// similar to how SnapshotableHashTable's GlobalArena works in production.
static constexpr std::string_view CHILD_A = "child_a";
static constexpr std::string_view CHILD_B = "child_b";
static constexpr std::string_view CHILD_C = "child_c";

TEST(CompactChildrenSet, EmptyState)
{
    CompactChildrenSet cs;
    EXPECT_TRUE(cs.empty());
    EXPECT_EQ(cs.size(), 0);
    EXPECT_FALSE(cs.contains(CHILD_A));
    EXPECT_EQ(cs.begin(), cs.end());
    EXPECT_EQ(cs.heapSizeInBytes(), 0);
}

TEST(CompactChildrenSet, EmptyToSingleTransition)
{
    CompactChildrenSet cs;
    cs.insert(CHILD_A);
    EXPECT_FALSE(cs.empty());
    EXPECT_EQ(cs.size(), 1);
    EXPECT_TRUE(cs.contains(CHILD_A));
    EXPECT_FALSE(cs.contains(CHILD_B));
    EXPECT_EQ(cs.heapSizeInBytes(), 0);

    /// Iterator should yield exactly one element
    auto it = cs.begin();
    EXPECT_NE(it, cs.end());
    EXPECT_EQ(*it, CHILD_A);
    ++it;
    EXPECT_EQ(it, cs.end());
}

TEST(CompactChildrenSet, SingleToSetPromotion)
{
    CompactChildrenSet cs;
    cs.insert(CHILD_A);
    cs.insert(CHILD_B);
    EXPECT_FALSE(cs.empty());
    EXPECT_EQ(cs.size(), 2);
    EXPECT_TRUE(cs.contains(CHILD_A));
    EXPECT_TRUE(cs.contains(CHILD_B));
    EXPECT_GT(cs.heapSizeInBytes(), 0);
}

TEST(CompactChildrenSet, DuplicateInsertInSingleMode)
{
    CompactChildrenSet cs;
    cs.insert(CHILD_A);
    cs.insert(CHILD_A);
    EXPECT_EQ(cs.size(), 1);
    EXPECT_EQ(cs.heapSizeInBytes(), 0);
}

TEST(CompactChildrenSet, DuplicateInsertInSetMode)
{
    CompactChildrenSet cs;
    cs.insert(CHILD_A);
    cs.insert(CHILD_B);
    cs.insert(CHILD_A);
    EXPECT_EQ(cs.size(), 2);
}

TEST(CompactChildrenSet, SetToSingleDemotion)
{
    CompactChildrenSet cs;
    cs.insert(CHILD_A);
    cs.insert(CHILD_B);
    EXPECT_EQ(cs.size(), 2);

    cs.erase(CHILD_A);
    EXPECT_EQ(cs.size(), 1);
    EXPECT_FALSE(cs.contains(CHILD_A));
    EXPECT_TRUE(cs.contains(CHILD_B));
    /// After demotion, heap allocation is freed
    EXPECT_EQ(cs.heapSizeInBytes(), 0);
}

TEST(CompactChildrenSet, SetToEmptyDemotion)
{
    CompactChildrenSet cs;
    cs.insert(CHILD_A);
    cs.insert(CHILD_B);

    cs.erase(CHILD_A);
    cs.erase(CHILD_B);
    EXPECT_TRUE(cs.empty());
    EXPECT_EQ(cs.size(), 0);
    EXPECT_EQ(cs.begin(), cs.end());
}

TEST(CompactChildrenSet, SingleToEmpty)
{
    CompactChildrenSet cs;
    cs.insert(CHILD_A);
    cs.erase(CHILD_A);
    EXPECT_TRUE(cs.empty());
    EXPECT_EQ(cs.size(), 0);
}

TEST(CompactChildrenSet, EraseNonExistent)
{
    CompactChildrenSet cs;
    /// Erase on empty — no-op
    cs.erase(CHILD_A);
    EXPECT_TRUE(cs.empty());

    /// Erase non-matching in single mode — no-op
    cs.insert(CHILD_A);
    cs.erase(CHILD_B);
    EXPECT_EQ(cs.size(), 1);
    EXPECT_TRUE(cs.contains(CHILD_A));

    /// Erase non-matching in set mode — no-op
    cs.insert(CHILD_B);
    cs.erase(CHILD_C);
    EXPECT_EQ(cs.size(), 2);
}

TEST(CompactChildrenSet, FullCycle)
{
    /// Empty → single → set → single → empty
    CompactChildrenSet cs;
    EXPECT_TRUE(cs.empty());

    cs.insert(CHILD_A);
    EXPECT_EQ(cs.size(), 1);

    cs.insert(CHILD_B);
    EXPECT_EQ(cs.size(), 2);

    cs.erase(CHILD_A);
    EXPECT_EQ(cs.size(), 1);
    EXPECT_TRUE(cs.contains(CHILD_B));

    cs.erase(CHILD_B);
    EXPECT_TRUE(cs.empty());
}

TEST(CompactChildrenSet, ReserveOnEmpty)
{
    CompactChildrenSet cs;
    cs.reserve(10);
    /// Must still be logically empty after reserve
    EXPECT_TRUE(cs.empty());
    EXPECT_EQ(cs.size(), 0);
    EXPECT_EQ(cs.begin(), cs.end());

    /// Subsequent insert should work
    cs.insert(CHILD_A);
    EXPECT_EQ(cs.size(), 1);
    EXPECT_TRUE(cs.contains(CHILD_A));
}

TEST(CompactChildrenSet, ReserveOnSingle)
{
    CompactChildrenSet cs;
    cs.insert(CHILD_A);
    cs.reserve(10);
    /// Should preserve the existing child
    EXPECT_EQ(cs.size(), 1);
    EXPECT_TRUE(cs.contains(CHILD_A));
}

TEST(CompactChildrenSet, ReserveSmallIsNoOp)
{
    CompactChildrenSet cs;
    cs.reserve(0);
    EXPECT_TRUE(cs.empty());
    EXPECT_EQ(cs.heapSizeInBytes(), 0);

    cs.reserve(1);
    EXPECT_TRUE(cs.empty());
    EXPECT_EQ(cs.heapSizeInBytes(), 0);
}

TEST(CompactChildrenSet, Clear)
{
    CompactChildrenSet cs;
    cs.insert(CHILD_A);
    cs.insert(CHILD_B);
    cs.clear();
    EXPECT_TRUE(cs.empty());
    EXPECT_EQ(cs.size(), 0);

    /// Clear on empty — no-op
    cs.clear();
    EXPECT_TRUE(cs.empty());
}

TEST(CompactChildrenSet, CopyFromEmpty)
{
    CompactChildrenSet cs;
    const CompactChildrenSet copy(cs); // NOLINT(performance-unnecessary-copy-initialization) - intentionally testing copy constructor
    EXPECT_TRUE(copy.empty());
}

TEST(CompactChildrenSet, CopyFromSingle)
{
    CompactChildrenSet cs;
    cs.insert(CHILD_A);

    const CompactChildrenSet copy(cs);
    EXPECT_EQ(copy.size(), 1);
    EXPECT_TRUE(copy.contains(CHILD_A));

    /// Original unchanged
    EXPECT_EQ(cs.size(), 1);
}

TEST(CompactChildrenSet, CopyFromSet)
{
    CompactChildrenSet cs;
    cs.insert(CHILD_A);
    cs.insert(CHILD_B);

    CompactChildrenSet copy(cs);
    EXPECT_EQ(copy.size(), 2);
    EXPECT_TRUE(copy.contains(CHILD_A));
    EXPECT_TRUE(copy.contains(CHILD_B));

    /// Mutating copy doesn't affect original
    copy.erase(CHILD_A);
    EXPECT_EQ(copy.size(), 1);
    EXPECT_EQ(cs.size(), 2);
}

TEST(CompactChildrenSet, CopyAssignmentFromSetToSet)
{
    CompactChildrenSet cs1;
    cs1.insert(CHILD_A);
    cs1.insert(CHILD_B);

    CompactChildrenSet cs2;
    cs2.insert(CHILD_C);
    cs2.insert(CHILD_A);

    cs2 = cs1;
    EXPECT_EQ(cs2.size(), 2);
    EXPECT_TRUE(cs2.contains(CHILD_A));
    EXPECT_TRUE(cs2.contains(CHILD_B));
}

TEST(CompactChildrenSet, CopyAssignmentSelfAssign)
{
    CompactChildrenSet cs;
    cs.insert(CHILD_A);
    cs.insert(CHILD_B);

    auto & ref = cs;
    cs = ref;  // NOLINT: intentional self-assignment test
    EXPECT_EQ(cs.size(), 2);
}

TEST(CompactChildrenSet, MoveFromSingle)
{
    CompactChildrenSet cs;
    cs.insert(CHILD_A);

    CompactChildrenSet moved(std::move(cs));
    EXPECT_EQ(moved.size(), 1);
    EXPECT_TRUE(moved.contains(CHILD_A));
    EXPECT_TRUE(cs.empty());  // NOLINT: testing moved-from state
}

TEST(CompactChildrenSet, MoveFromSet)
{
    CompactChildrenSet cs;
    cs.insert(CHILD_A);
    cs.insert(CHILD_B);

    CompactChildrenSet moved(std::move(cs));
    EXPECT_EQ(moved.size(), 2);
    EXPECT_TRUE(cs.empty());  // NOLINT: testing moved-from state
}

TEST(CompactChildrenSet, MoveAssignment)
{
    CompactChildrenSet cs1;
    cs1.insert(CHILD_A);
    cs1.insert(CHILD_B);

    CompactChildrenSet cs2;
    cs2.insert(CHILD_C);

    cs2 = std::move(cs1);
    EXPECT_EQ(cs2.size(), 2);
    EXPECT_TRUE(cs2.contains(CHILD_A));
    EXPECT_TRUE(cs1.empty());  // NOLINT: testing moved-from state
}

TEST(CompactChildrenSet, IteratorSetMode)
{
    CompactChildrenSet cs;
    cs.insert(CHILD_A);
    cs.insert(CHILD_B);
    cs.insert(CHILD_C);

    size_t count = 0;
    bool found_a = false;
    bool found_b = false;
    bool found_c = false;
    for (const auto & child : cs)
    {
        if (child == CHILD_A) found_a = true;
        if (child == CHILD_B) found_b = true;
        if (child == CHILD_C) found_c = true;
        ++count;
    }
    EXPECT_EQ(count, 3);
    EXPECT_TRUE(found_a);
    EXPECT_TRUE(found_b);
    EXPECT_TRUE(found_c);
}

TEST(CompactChildrenSet, IteratorPostIncrement)
{
    CompactChildrenSet cs;
    cs.insert(CHILD_A);

    auto it = cs.begin();
    auto prev = it;
    ++it;
    EXPECT_EQ(*prev, CHILD_A);
    EXPECT_EQ(it, cs.end());
}

TEST(CompactChildrenSet, RejectsEmptyChildName)
{
#ifndef DEBUG_OR_SANITIZER_BUILD
    /// `LOGICAL_ERROR` aborts in debug/sanitizer builds, so we can only test
    /// the throwing path in release builds.
    CompactChildrenSet cs;
    EXPECT_THROW(cs.insert(""), Exception);

    /// Also in single mode
    cs.insert(CHILD_A);
    EXPECT_THROW(cs.insert(""), Exception);

    /// Also in set mode
    cs.insert(CHILD_B);
    EXPECT_THROW(cs.insert(""), Exception);

    /// Container unchanged after rejected inserts
    EXPECT_EQ(cs.size(), 2);
#endif
}

TEST(CompactChildrenSet, CopyAssignmentSetToSingle)
{
    CompactChildrenSet cs_set;
    cs_set.insert(CHILD_A);
    cs_set.insert(CHILD_B);

    CompactChildrenSet cs_single;
    cs_single.insert(CHILD_C);

    cs_single = cs_set;
    EXPECT_EQ(cs_single.size(), 2);
    EXPECT_TRUE(cs_single.contains(CHILD_A));
    EXPECT_TRUE(cs_single.contains(CHILD_B));
}

TEST(CompactChildrenSet, CopyAssignmentSetToEmpty)
{
    CompactChildrenSet cs_set;
    cs_set.insert(CHILD_A);
    cs_set.insert(CHILD_B);

    CompactChildrenSet cs_empty;
    cs_empty = cs_set;
    EXPECT_EQ(cs_empty.size(), 2);
    EXPECT_TRUE(cs_empty.contains(CHILD_A));
    EXPECT_TRUE(cs_empty.contains(CHILD_B));
}

TEST(CompactChildrenSet, CopyAssignmentSingleToSet)
{
    CompactChildrenSet cs_single;
    cs_single.insert(CHILD_A);

    CompactChildrenSet cs_set;
    cs_set.insert(CHILD_B);
    cs_set.insert(CHILD_C);

    cs_set = cs_single;
    EXPECT_EQ(cs_set.size(), 1);
    EXPECT_TRUE(cs_set.contains(CHILD_A));
    EXPECT_FALSE(cs_set.contains(CHILD_B));
}

TEST(CompactChildrenSet, MoveAssignmentToSetTarget)
{
    CompactChildrenSet src;
    src.insert(CHILD_A);

    CompactChildrenSet tgt;
    tgt.insert(CHILD_B);
    tgt.insert(CHILD_C);

    tgt = std::move(src);
    EXPECT_EQ(tgt.size(), 1);
    EXPECT_TRUE(tgt.contains(CHILD_A));
    EXPECT_TRUE(src.empty());  // NOLINT: testing moved-from state
}

TEST(CompactChildrenSet, MoveAssignmentSetToSet)
{
    CompactChildrenSet src;
    src.insert(CHILD_A);
    src.insert(CHILD_B);

    CompactChildrenSet tgt;
    tgt.insert(CHILD_C);
    tgt.insert(CHILD_A);

    tgt = std::move(src);
    EXPECT_EQ(tgt.size(), 2);
    EXPECT_TRUE(tgt.contains(CHILD_A));
    EXPECT_TRUE(tgt.contains(CHILD_B));
    EXPECT_TRUE(src.empty());  // NOLINT: testing moved-from state
}

TEST(CompactChildrenSet, ReserveOnSetMode)
{
    CompactChildrenSet cs;
    cs.insert(CHILD_A);
    cs.insert(CHILD_B);

    /// Reserve on already-set-mode container should just forward to the set
    cs.reserve(100);
    EXPECT_EQ(cs.size(), 2);
    EXPECT_TRUE(cs.contains(CHILD_A));
    EXPECT_TRUE(cs.contains(CHILD_B));
}

TEST(CompactChildrenSet, CopyAssignmentEmptyToSet)
{
    CompactChildrenSet cs_empty;

    CompactChildrenSet cs_set;
    cs_set.insert(CHILD_A);
    cs_set.insert(CHILD_B);

    /// Overwrite set-mode target with empty source
    cs_set = cs_empty;
    EXPECT_TRUE(cs_set.empty());
    EXPECT_EQ(cs_set.size(), 0);
}

TEST(CompactChildrenSet, MoveAssignmentFromEmpty)
{
    CompactChildrenSet src;

    CompactChildrenSet tgt;
    tgt.insert(CHILD_A);
    tgt.insert(CHILD_B);

    /// Move empty into set-mode target
    tgt = std::move(src);
    EXPECT_TRUE(tgt.empty());
    EXPECT_TRUE(src.empty());  // NOLINT: testing moved-from state
}

TEST(CompactChildrenSet, ReserveOnSingleThenEraseToZero)
{
    CompactChildrenSet cs;
    cs.insert(CHILD_A);

    /// Promote single to set via reserve
    cs.reserve(10);
    EXPECT_EQ(cs.size(), 1);
    EXPECT_TRUE(cs.contains(CHILD_A));

    /// Erase the only element — should clean up the set
    cs.erase(CHILD_A);
    EXPECT_TRUE(cs.empty());
    EXPECT_EQ(cs.size(), 0);
    EXPECT_EQ(cs.heapSizeInBytes(), 0);
}

TEST(CompactChildrenSet, ChildNameHashKeepsHashOfLongNames)
{
    /// Names of 8 bytes or more hash exactly as with StringViewHash.
    for (const std::string_view name : {"12345678", "123456789", "child_000", "lock-0000000042", "202612_1_1_0", "abcdefghijklmnopqrstuvwxyz"})
        EXPECT_EQ(ChildNameHash{}(name), StringViewHash{}(name)) << name;
}

TEST(CompactChildrenSet, ChildNameHashUsesTopBitsForShortNames)
{
    /// abseil takes the control byte of a slot from the 7 most significant bits of the hash. With a 32-bit
    /// hash of a short name these bits were always 0, so every slot matched every probe.
    std::unordered_set<size_t> top_bits;
    for (size_t id = 0; id < 100000; ++id)
    {
        const std::string name = std::to_string(id);
        const size_t hash = ChildNameHash{}(name);
        const size_t base_hash = StringViewHash{}(name);

        /// The lower half is the hash of StringViewHash.
        EXPECT_EQ(hash & 0xFFFFFFFFULL, base_hash & 0xFFFFFFFFULL) << name;
        if constexpr (std::is_base_of_v<CRC32Hash, StringViewHash>)
            EXPECT_EQ(hash >> 32, hash & 0xFFFFFFFFULL) << name;
        else
            EXPECT_EQ(hash, base_hash) << name;

        top_bits.insert(hash >> 57);
    }
    EXPECT_GE(top_bits.size(), 120);
}

TEST(CompactChildrenSet, ManyShortNames)
{
    /// Decimal ids of 1 to 6 bytes, the names whose hash ChildNameHash fills.
    std::vector<std::string> names;
    names.reserve(200000);
    for (size_t id = 0; id < 200000; ++id)
        names.push_back(std::to_string(id));

    CompactChildrenSet cs;
    for (size_t i = 0; i < 100000; ++i)
        cs.insert(names[i]);
    EXPECT_EQ(cs.size(), 100000);

    for (size_t i = 0; i < 100000; ++i)
        ASSERT_TRUE(cs.contains(names[i])) << names[i];
    for (size_t i = 100000; i < 200000; ++i)
        ASSERT_FALSE(cs.contains(names[i])) << names[i];

    for (size_t i = 0; i < 100000; i += 2)
        cs.erase(names[i]);
    EXPECT_EQ(cs.size(), 50000);
    for (size_t i = 0; i < 100000; ++i)
        ASSERT_EQ(cs.contains(names[i]), i % 2 == 1) << names[i];

    size_t iterated = 0;
    for (const auto & name : cs)
    {
        EXPECT_TRUE(cs.contains(name));
        ++iterated;
    }
    EXPECT_EQ(iterated, 50000);
}

#endif
