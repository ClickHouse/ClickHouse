#include <base/scope_guard.h>
#include <Common/FailPoint.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/SpaceSaving.h>
#include <Common/VectorWithMemoryTracking.h>

#include <array>
#include <limits>
#include <string>

#include <gtest/gtest.h>


namespace DB::FailPoints
{
extern const char space_saving_copy_arena_throw[];
}

namespace DB
{

using StringSpaceSaving = SpaceSaving<std::string_view, StringViewHash>;
using StringKeySet = SetWithMemoryTracking<std::string>;

static StringKeySet collectKeys(const StringSpaceSaving & state)
{
    StringKeySet keys;
    for (const auto & counter : state.topK(state.size()))
        keys.emplace(counter.key);
    return keys;
}

TEST(SpaceSaving, ZeroCapacityEviction)
{
    StringSpaceSaving state(0);
    EXPECT_THROW(
        {
            for (size_t i = 0; i < 64; ++i)
                state.insert(std::to_string(i));
        },
        Exception);
}

TEST(SpaceSaving, StringViewMergeIntoEmptyCorrectness)
{
    /// Exercise inline storage, the compact block and the index.
    for (size_t count : {3, 10, 100})
    {
        StringSpaceSaving src(100);
        StringKeySet expected;
        for (size_t i = 0; i < count; ++i)
        {
            auto key = std::to_string(i);
            src.insert(key);
            expected.insert(key);
        }

        StringSpaceSaving dst(100);
        dst.merge(src);
        src.clear();
        src.resize(100);
        src.insert("replacement");
        EXPECT_EQ(collectKeys(dst), expected);
        EXPECT_EQ(collectKeys(src), StringKeySet{"replacement"});

        dst.insert("delta");
        expected.insert("delta");
        EXPECT_EQ(collectKeys(dst), expected);
    }
}

TEST(SpaceSaving, StringViewMergeExceptionSafety)
{
    /// Throw after the first copy. Destroying the partial copy must leave the source intact.
    for (size_t count : {3, 10, 100})
    {
        StringSpaceSaving src(100);
        for (size_t i = 0; i < count; ++i)
            src.insert(std::to_string(i));
        const auto expected = collectKeys(src);
        {
            StringSpaceSaving dst(100);
            FailPointInjection::enableFailPoint(FailPoints::space_saving_copy_arena_throw);
            SCOPE_EXIT({ FailPointInjection::disableFailPoint(FailPoints::space_saving_copy_arena_throw); });
            ASSERT_THROW(dst.merge(src), Exception);
        }
        EXPECT_EQ(collectKeys(src), expected);
    }
}

TEST(SpaceSaving, StringBatchOwnsSurvivingKeys)
{
    StringSpaceSaving state(5);
    VectorWithMemoryTracking<std::string> input;
    for (size_t i = 0; i < 2048; ++i)
        input.push_back(std::to_string(i));

    input[100].clear();
    input[200] = std::string(70000, 'a');
    auto key = [&](size_t i) -> std::string_view { return input[i]; };
    auto weight = [](size_t i) -> UInt64 { return i == 200 ? 20000 : (i == 100 ? 10000 : 1); };
    auto skip = [](size_t) { return false; };
    state.insertBatch(0, input.size(), key, weight, skip);

    /// Overwrite the input before the next batch touches the retained keys.
    input[200].assign(70000, 'b');
    const auto top = collectKeys(state);
    EXPECT_TRUE(top.contains(""));
    EXPECT_TRUE(top.contains(std::string(70000, 'a')));

    /// The next batch adds one key. Keep the large key in place and copy the new key before the input changes.
    const auto original = state.topK(1).front().key;
    ASSERT_EQ(original.size(), 70000u);
    const auto * original_address = &original.front();
    std::string added = "another key";
    state.insertBatch(0, input.size(), [&](size_t) -> std::string_view { return added; }, [](size_t) { return 1; }, skip);
    added.front() = 'x';
    const auto current = state.topK(1).front().key;
    ASSERT_EQ(current.size(), original.size());
    EXPECT_EQ(&current.front(), original_address);
    EXPECT_TRUE(collectKeys(state).contains("another key"));

    auto fail = [&](size_t i) -> UInt64
    {
        if (i == 201)
            throw Exception(ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Injected failure in a string batch");
        return weight(i);
    };
    ASSERT_THROW(state.insertBatch(0, input.size(), key, fail, skip), Exception);
    input.clear();
    state.resize(5);
    state.insert("new");
    EXPECT_EQ(collectKeys(state), StringKeySet{"new"});
}

TEST(SpaceSaving, ShortStringFingerprints)
{
    StringSpaceSaving state(128);
    for (size_t i = 0; i < 64; ++i)
        state.insert(std::to_string(i));

    /// End each view at the allocation boundary so ASan can detect an overread.
    /// Vary every byte in turn, including the bytes before trailing zeros.
    std::array<char, 8> bytes{};
    for (size_t length = 0; length <= bytes.size(); ++length)
    {
        const std::string_view key(bytes.data() + bytes.size() - length, length);
        state.insert(key);
        for (size_t i = bytes.size() - length; i < bytes.size(); ++i)
        {
            bytes[i] = 'x';
            state.insert(key);
            bytes[i] = 0;
        }
    }

    /// Nine zero-filled strings and 1 + 2 + ... + 8 single-byte changes.
    EXPECT_EQ(state.size(), 64 + 9 + 36);
}

TEST(SpaceSaving, IndexGrowthAfterCollisions)
{
    /// Start each probe at the last slot. The chain wraps around and moves when the index grows.
    struct ConstantHash
    {
        size_t operator()(UInt64) const { return std::numeric_limits<size_t>::max(); }
    };

    constexpr size_t keys = 200;
    SpaceSaving<UInt64, ConstantHash> state(keys);
    for (UInt64 key = 0; key < keys; ++key)
    {
        state.insert(key, key + 1);
        state.insert(key);
    }
    for (UInt64 key = 0; key < keys; ++key)
        state.insert(key);

    ASSERT_EQ(state.size(), keys);
    for (const auto & counter : state.topK(keys))
    {
        EXPECT_EQ(counter.count, counter.key + 3);
        EXPECT_EQ(counter.error, 0);
    }
}

}
