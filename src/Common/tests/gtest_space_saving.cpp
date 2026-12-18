#include <Common/SpaceSaving.h>

#include <set>
#include <string>

#include <gtest/gtest.h>

#include <base/scope_guard.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>

namespace DB::FailPoints
{
extern const char space_saving_copy_arena_throw[];
}

namespace DB::ErrorCodes
{
extern const int MEMORY_LIMIT_EXCEEDED;
}

using namespace DB;

/// Collect the key strings from a topK result into a std::set for comparison.
static std::set<std::string> collectKeys(const std::vector<SpaceSaving<std::string_view, StringViewHash>::Counter> & counters)
{
    std::set<std::string> keys;
    for (const auto & c : counters)
        keys.emplace(c.key);
    return keys;
}

/// Test that SpaceSaving<std::string_view> merge into empty destination
/// correctly deep-copies keys into the destination arena.
TEST(SpaceSaving, StringViewMergeIntoEmptyCorrectness)
{
    SpaceSaving<std::string_view, StringViewHash> src(10);
    src.insert("alpha");
    src.insert("beta");
    src.insert("gamma");
    ASSERT_EQ(src.size(), 3);

    SpaceSaving<std::string_view, StringViewHash> dst(10);
    dst.merge(src); /// triggers operator= since dst is empty

    auto src_top = src.topK(10);
    auto dst_top = dst.topK(10);
    ASSERT_EQ(src_top.size(), 3);
    ASSERT_EQ(dst_top.size(), 3);

    /// Verify the actual key values match between source and destination.
    auto src_keys = collectKeys(src_top);
    auto dst_keys = collectKeys(dst_top);
    ASSERT_EQ(src_keys, dst_keys);
    ASSERT_TRUE(dst_keys.count("alpha"));
    ASSERT_TRUE(dst_keys.count("beta"));
    ASSERT_TRUE(dst_keys.count("gamma"));

    /// dst should be independently usable (keys owned by its own arena).
    dst.insert("delta");
    ASSERT_EQ(dst.topK(10).size(), 4);
}

/// Keys of one state are kept in two places: in the buffer inside the state while they fit, then in the arena.
/// The keys below fill the buffer exactly, add an empty key to the full buffer, and go to the arena after that,
/// including keys above the largest block of `ArenaWithFreeLists`. Five keys are heavy and stay. Truncation frees
/// the light keys, among them one in the buffer and one above the largest arena block.
/// The copy into an empty state (`merge` calls `operator=`) copies keys of both kinds.
TEST(SpaceSaving, StringViewInlineAndArenaKeys)
{
    const size_t buffer_size = SpaceSavingArena<std::string_view>::inline_size;

    /// These two keys fill the buffer exactly.
    const std::string evicted_inline_key(14, 'e');
    const std::string heavy_inline_key(buffer_size - 14, 'a');
    const std::string empty;
    const std::string short_arena_key = "short";
    const std::string small_arena_key(buffer_size + 1, 'b');
    const std::string large_arena_key(65537, 'c');
    const std::string evicted_large_key(70000, 'f');

    SpaceSaving<std::string_view, StringViewHash> src(5);
    src.insert(evicted_inline_key, 1);
    src.insert(heavy_inline_key, 1000);
    src.insert(empty, 1000);
    src.insert(short_arena_key, 1000);
    src.insert(small_arena_key, 1000);
    /// Heavier than the other heavy keys, so that it also stays when the copy below truncates to its capacity.
    src.insert(large_arena_key, 1500);
    src.insert(evicted_large_key, 1);

    /// More distinct keys than the counter list holds, so that the state truncates: it keeps the five heavy keys
    /// and frees all others.
    for (size_t i = 0; i < 1000; ++i)
        src.insert(std::to_string(i));

    const std::set<std::string> expected{heavy_inline_key, empty, short_arena_key, small_arena_key, large_arena_key};
    ASSERT_EQ(collectKeys(src.topK(5)), expected);

    auto all_keys = collectKeys(src.topK(src.size()));
    ASSERT_FALSE(all_keys.contains(evicted_inline_key));
    ASSERT_FALSE(all_keys.contains(evicted_large_key));

    SpaceSaving<std::string_view, StringViewHash> dst(5);
    dst.merge(src);
    ASSERT_EQ(collectKeys(dst.topK(5)), expected);

    /// The copy owns its keys: it stays valid after the source is cleared, and takes new keys.
    /// The new key can fill the counter list of the copy, which then truncates to its capacity of five keys
    /// and frees one of the heavy keys of weight 1000.
    src.clear();
    dst.insert("after_clear", 2000);
    auto dst_top = dst.topK(5);
    ASSERT_EQ(dst_top.size(), 5);
    ASSERT_EQ(dst_top.front().key, "after_clear");
    ASSERT_TRUE(collectKeys(dst_top).contains(large_arena_key));
}

/// A long key creates the arena first, and the short keys after it still go into the buffer until it is full:
/// three of the short keys fit, the fourth crosses the size of the buffer and goes to the arena.
/// The state is then written, read into another state, merged into a state that has keys, cleared and used again.
TEST(SpaceSaving, StringViewKeysCrossingTheBuffer)
{
    using Set = SpaceSaving<std::string_view, StringViewHash>;

    const size_t buffer_size = SpaceSavingArena<std::string_view>::inline_size;
    const size_t short_key_size = buffer_size * 5 / 16;
    ASSERT_LE(3 * short_key_size, buffer_size);
    ASSERT_GT(4 * short_key_size, buffer_size);

    const std::string long_key(buffer_size + 36, 'x');
    std::set<std::string> expected{long_key};

    Set src(10);
    src.insert(long_key, 10);
    for (char c : {'a', 'b', 'c', 'd'})
    {
        std::string key(short_key_size, c);
        src.insert(key, 10);
        expected.insert(key);
    }
    ASSERT_EQ(collectKeys(src.topK(10)), expected);

    WriteBufferFromOwnString out;
    src.write(out);

    Set restored;
    ReadBufferFromString in(out.str());
    restored.read(in, 10);
    ASSERT_EQ(collectKeys(restored.topK(10)), expected);

    /// `merge` into a state that has keys inserts the keys one by one.
    Set other(10);
    other.insert("short", 1);
    other.insert(std::string(buffer_size + 6, 'y'), 1);
    other.merge(restored);
    auto merged = collectKeys(other.topK(10));
    ASSERT_EQ(merged.size(), 7);
    ASSERT_TRUE(merged.contains(long_key));
    ASSERT_TRUE(merged.contains("short"));

    /// After `clear` the buffer is empty again, and the arena reuses the blocks it freed.
    src.clear();
    src.resize(10);
    for (const auto & key : expected)
        src.insert(key, 1);
    src.insert("", 1);
    expected.insert("");
    ASSERT_EQ(collectKeys(src.topK(10)), expected);
}

/// Test that operator= is exception-safe: no double-free on partial copy.
///
/// Without the fix, the destination destructor frees keys that still belong
/// to the source arena, causing a double-free. This reliably crashes under
/// ASan (heap-use-after-free / double-free) or manifests as a SEGFAULT in
/// jemalloc's prof_free path in production builds.
///
/// Uses a ONCE failpoint that throws after the first key is emplaced, so
/// copied=1 and keys [1..n) still reference the source arena. The catch
/// block in operator= truncates counter_list to the copied prefix.
///
/// The fix is index-independent (try/catch + resize), so testing the
/// first-key boundary is sufficient to validate the invariant that
/// counter_list only contains locally-owned keys after an exception.
TEST(SpaceSaving, StringViewCopyAssignmentExceptionSafety)
{
    /// Keys of both kinds: a key above the size of the buffer inside the state is in the arena, a short key is in the buffer.
    /// The copy throws after the first key, so each order leaves the destination with one key of one kind
    /// while the other keys still belong to the source.
    const size_t buffer_size = SpaceSavingArena<std::string_view>::inline_size;
    const std::string long_key(buffer_size + 36, 'x');
    const std::string longer_key(2 * buffer_size, 'y');
    const std::vector<std::vector<std::string>> orders
    {
        {long_key, "hello", longer_key, "world"},
        {"hello", long_key, "world", longer_key},
    };

    for (const auto & keys : orders)
    {
        SpaceSaving<std::string_view, StringViewHash> src(10);
        for (const auto & key : keys)
            src.insert(key);
        ASSERT_EQ(src.size(), keys.size());

        {
            SpaceSaving<std::string_view, StringViewHash> dst(10);

            FailPointInjection::enableFailPoint(
                FailPoints::space_saving_copy_arena_throw);
            SCOPE_EXIT({ FailPointInjection::disableFailPoint(
                FailPoints::space_saving_copy_arena_throw); });

            /// merge calls operator= since dst is empty; should throw
            ASSERT_THROW(dst.merge(src), Exception);

            /// dst is destroyed here -- must not double-free / SEGFAULT
        }

        /// src should still be intact after the failed merge
        auto top = src.topK(10);
        ASSERT_EQ(top.size(), keys.size());
        ASSERT_EQ(collectKeys(top), std::set<std::string>(keys.begin(), keys.end()));
    }
}

/// A key above 65536 bytes is an allocation of its own, which only `free` of its counter returns.
/// The list of counters and the map grow when a key arrives. If one of these allocations throws,
/// no copy of the key without a counter and no counter without its entry in the map stay behind.
TEST(SpaceSaving, StringViewNewKeyWhenAllocationThrows)
{
    using Set = SpaceSaving<std::string_view, StringViewHash>;

    MainThreadStatus::getInstance();
    auto & thread_tracker = CurrentThread::get().memory_tracker;

    const Int64 saved_untracked_limit = CurrentThread::get().untracked_memory_limit;
    const Int64 saved_hard_limit = thread_tracker.getHardLimit();
    const UInt64 saved_min_alloc_to_throw = CurrentMemoryTracker::getMinAllocationSizeBytesToThrow();
    SCOPE_EXIT({
        thread_tracker.setHardLimit(saved_hard_limit);
        CurrentThread::get().untracked_memory_limit = saved_untracked_limit;
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_alloc_to_throw);
    });

    /// Every allocation and deallocation reaches the tracker at once.
    CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
    CurrentThread::get().untracked_memory_limit = 0;
    CurrentThread::flushUntrackedMemory();

    const std::string large_key(65537, 'x');
    std::vector<std::string> short_keys;
    for (size_t i = 0; i < 40; ++i)
        short_keys.push_back("key_" + std::to_string(i));

    size_t exceptions_in_insert = 0;
    size_t exceptions_in_merge = 0;
    for (bool by_merge : {false, true})
    {
        /// Room for the copy of the key, but not for all of the copy, a larger list of counters and a larger map.
        for (Int64 room_above_the_key : {64, 1024, 4096})
        {
            /// The number of keys at which the list and the map grow is an implementation detail: try each of them.
            for (size_t keys_before = 0; keys_before <= short_keys.size(); ++keys_before)
            {
                const Int64 tracked_before = thread_tracker.get();
                {
                    Set dst(100);
                    Set src(100);
                    for (size_t i = 0; i < keys_before; ++i)
                        dst.insert(short_keys[i], 10);
                    if (by_merge)
                        src.insert(large_key, 5);

                    thread_tracker.setHardLimit(thread_tracker.get() + static_cast<Int64>(large_key.size()) + room_above_the_key);
                    try
                    {
                        if (by_merge)
                            dst.merge(src);
                        else
                            dst.insert(large_key, 5);
                    }
                    catch (const DB::Exception & e)
                    {
                        /// Lift the limit first: a failed assertion allocates.
                        thread_tracker.setHardLimit(saved_hard_limit);
                        ASSERT_EQ(e.code(), ErrorCodes::MEMORY_LIMIT_EXCEEDED) << e.message();
                        ++(by_merge ? exceptions_in_merge : exceptions_in_insert);
                    }
                    thread_tracker.setHardLimit(saved_hard_limit);

                    /// After `insert` the state is still usable: the key is there once.
                    /// `merge` gives no such guarantee: it rebuilds the map at its end, and that can throw too.
                    if (!by_merge)
                    {
                        dst.insert(large_key, 5);
                        auto top = dst.topK(1000);
                        ASSERT_EQ(top.size(), keys_before + 1) << "keys_before = " << keys_before;
                        ASSERT_EQ(collectKeys(top).size(), top.size()) << "keys_before = " << keys_before;
                    }
                }
                /// Not an exact comparison: the tracker does not count every allocation of the exception itself.
                ASSERT_LT(thread_tracker.get() - tracked_before, static_cast<Int64>(large_key.size() / 2))
                    << "by_merge = " << by_merge << ", keys_before = " << keys_before;
            }
        }
    }

    /// Without an exception the test checks nothing.
    ASSERT_GT(exceptions_in_insert, 0);
    ASSERT_GT(exceptions_in_merge, 0);
}
