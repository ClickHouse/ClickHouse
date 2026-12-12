#include <iomanip>
#include <gtest/gtest.h>
#include <Common/CacheBase.h>
#include <Common/CurrentMetrics.h>

/// Use MarkCache* for tests (to avoid introducing one more metric)
namespace CurrentMetrics
{
    extern const Metric MarkCacheBytes;
    extern const Metric MarkCacheFiles;
}

TEST(LRUCache, set)
{
    using SimpleCacheBase = DB::CacheBase<int, int>;
    auto lru_cache = SimpleCacheBase("LRU", CurrentMetrics::MarkCacheBytes, CurrentMetrics::MarkCacheFiles, /*max_size_in_bytes*/ 10, /*max_count*/ 10, /*size_ratio*/ 0.5);
    lru_cache.set(1, std::make_shared<int>(2));
    lru_cache.set(2, std::make_shared<int>(3));

    ASSERT_EQ(lru_cache.sizeInBytes(), 2);
    ASSERT_EQ(lru_cache.count(), 2);

    ASSERT_EQ(CurrentMetrics::get(CurrentMetrics::MarkCacheBytes), 2);
    ASSERT_EQ(CurrentMetrics::get(CurrentMetrics::MarkCacheFiles), 2);
}

TEST(LRUCache, update)
{
    using SimpleCacheBase = DB::CacheBase<int, int>;
    auto lru_cache = SimpleCacheBase("LRU", CurrentMetrics::end(), CurrentMetrics::end(), /*max_size_in_bytes*/ 10, /*max_count*/ 10, /*size_ratio*/ 0.5);
    lru_cache.set(1, std::make_shared<int>(2));
    lru_cache.set(1, std::make_shared<int>(3));
    auto val = lru_cache.get(1);
    ASSERT_TRUE(val != nullptr);
    ASSERT_TRUE(*val == 3);
}

TEST(LRUCache, get)
{
    using SimpleCacheBase = DB::CacheBase<int, int>;
    auto lru_cache = SimpleCacheBase("LRU", CurrentMetrics::end(), CurrentMetrics::end(), /*max_size_in_bytes*/ 10, /*max_count*/ 10, /*size_ratio*/ 0.5);
    lru_cache.set(1, std::make_shared<int>(2));
    lru_cache.set(2, std::make_shared<int>(3));
    SimpleCacheBase::MappedPtr value = lru_cache.get(1);
    ASSERT_TRUE(value != nullptr);
    ASSERT_EQ(*value, 2);

    value = lru_cache.get(2);
    ASSERT_TRUE(value != nullptr);
    ASSERT_EQ(*value, 3);
}

struct ValueWeight
{
    size_t operator()(const size_t & x) const { return x; }
};

TEST(LRUCache, evictOnSize)
{
    using SimpleCacheBase = DB::CacheBase<int, size_t>;
    auto lru_cache = SimpleCacheBase("LRU", CurrentMetrics::end(), CurrentMetrics::end(), /*max_size_in_bytes*/ 20, /*max_count*/ 3, /*size_ratio*/ 0.5);
    lru_cache.set(1, std::make_shared<size_t>(2));
    lru_cache.set(2, std::make_shared<size_t>(3));
    lru_cache.set(3, std::make_shared<size_t>(4));
    lru_cache.set(4, std::make_shared<size_t>(5));

    auto n = lru_cache.count();
    ASSERT_EQ(n, 3);

    auto value = lru_cache.get(1);
    ASSERT_TRUE(value == nullptr);
}

TEST(LRUCache, evictOnWeight)
{
    using SimpleCacheBase = DB::CacheBase<int, size_t, std::hash<int>, ValueWeight>;
    auto lru_cache = SimpleCacheBase("LRU", CurrentMetrics::MarkCacheBytes, CurrentMetrics::MarkCacheFiles, /*max_size_in_bytes*/ 10, /*max_count*/ 10, /*size_ratio*/ 0.5);
    lru_cache.set(1, std::make_shared<size_t>(2));
    lru_cache.set(2, std::make_shared<size_t>(3));
    lru_cache.set(3, std::make_shared<size_t>(4));
    lru_cache.set(4, std::make_shared<size_t>(5));

    auto n = lru_cache.count();
    ASSERT_EQ(n, 2);
    ASSERT_EQ(CurrentMetrics::get(CurrentMetrics::MarkCacheFiles), 2);

    auto w = lru_cache.sizeInBytes();
    ASSERT_EQ(w, 9);
    ASSERT_EQ(CurrentMetrics::get(CurrentMetrics::MarkCacheBytes), 9);

    auto value = lru_cache.get(1);
    ASSERT_TRUE(value == nullptr);
    value = lru_cache.get(2);
    ASSERT_TRUE(value == nullptr);
}

TEST(LRUCache, getOrSet)
{
    using SimpleCacheBase = DB::CacheBase<int, size_t, std::hash<int>, ValueWeight>;
    auto lru_cache = SimpleCacheBase("LRU", CurrentMetrics::end(), CurrentMetrics::end(), /*max_size_in_bytes*/ 10, /*max_count*/ 10, /*size_ratio*/ 0.5);
    size_t x = 10;
    auto load_func = [&] { return std::make_shared<size_t>(x); };
    auto [value, loaded] = lru_cache.getOrSet(1, load_func);
    ASSERT_TRUE(value != nullptr);
    ASSERT_TRUE(*value == 10);
}


TEST(LRUCache, noOnRemoveEntryCallback)
{
    DB::LRUCachePolicy<std::string, size_t> lru_cache = {CurrentMetrics::end(), CurrentMetrics::end(), 10, 1, {}};
    lru_cache.set("key1", std::make_shared<size_t>(10));
    auto value = lru_cache.get("key1");
    ASSERT_TRUE(value != nullptr);
    ASSERT_TRUE(*value == 10);
    lru_cache.set("key2", std::make_shared<size_t>(20));
    value = lru_cache.get("key1");
    ASSERT_TRUE(value == nullptr);
    value = lru_cache.get("key2");
    ASSERT_TRUE(value != nullptr);
    ASSERT_TRUE(*value == 20);
}

namespace
{

/// Copying throws `std::bad_alloc` after `copies_before_failure` successful copies.
struct ThrowingCopyKey
{
    explicit ThrowingCopyKey(int value_) : value(value_) {}

    ThrowingCopyKey(const ThrowingCopyKey & other) : value(other.value)
    {
        if (copies_before_failure == 0)
        {
            copies_before_failure = -1;
            throw std::bad_alloc();
        }
        if (copies_before_failure > 0)
            --copies_before_failure;
    }

    bool operator==(const ThrowingCopyKey & other) const { return value == other.value; }

    int value;
    static inline int copies_before_failure = -1;
};

struct ThrowingCopyKeyHash
{
    size_t operator()(const ThrowingCopyKey & key) const { return std::hash<int>()(key.value); }
};

}

TEST(LRUCache, failedSetLeavesNoEntry)
{
    using Cache = DB::CacheBase<ThrowingCopyKey, int, ThrowingCopyKeyHash>;
    using Policy = DB::LRUCachePolicy<ThrowingCopyKey, int, ThrowingCopyKeyHash>;

    size_t failed_sets = 0;
    for (int copies = 0;; ++copies)
    {
        Cache cache{std::make_unique<Policy>(
            CurrentMetrics::end(), CurrentMetrics::end(), /*max_size_in_bytes*/ 1, /*max_count*/ 0, /*on_remove_entry_function*/ nullptr)};
        ThrowingCopyKey::copies_before_failure = copies;
        try
        {
            cache.set(ThrowingCopyKey(1), std::make_shared<int>(10));
        }
        catch (const std::bad_alloc &)
        {
            ++failed_sets;
            ThrowingCopyKey::copies_before_failure = -1;
            ASSERT_EQ(cache.count(), 0);
            ASSERT_FALSE(cache.contains(ThrowingCopyKey(1)));

            cache.set(ThrowingCopyKey(2), std::make_shared<int>(20));
            cache.set(ThrowingCopyKey(1), std::make_shared<int>(10));
            ASSERT_TRUE(cache.contains(ThrowingCopyKey(1)));
            ASSERT_FALSE(cache.contains(ThrowingCopyKey(2)));
            continue;
        }
        ThrowingCopyKey::copies_before_failure = -1;
        ASSERT_TRUE(cache.contains(ThrowingCopyKey(1)));
        break;
    }
    ASSERT_GE(failed_sets, 2);
}

TEST(LRUCache, containsValue)
{
    using SimpleCacheBase = DB::CacheBase<int, int>;
    using Flags = DB::VectorWithMemoryTracking<bool>;
    auto cache = SimpleCacheBase("LRU", CurrentMetrics::end(), CurrentMetrics::end(), /*max_size_in_bytes*/ 2, /*max_count*/ 0, /*size_ratio*/ 0.5);

    const auto value = std::make_shared<int>(1);
    const auto other = std::make_shared<int>(1);

    cache.set(1, value);
    EXPECT_EQ(cache.containsMany({1, 1, 2}, {value.get(), other.get(), value.get()}), Flags({true, false, false}));

    /// The same key with another value.
    cache.remove(1);
    EXPECT_EQ(cache.containsMany({1}, {value.get()}), Flags({false}));
    cache.set(1, other);
    EXPECT_EQ(cache.containsMany({1, 1, 2}, {value.get(), other.get(), value.get()}), Flags({false, true, false}));

    /// This is not an access.
    cache.set(2, value);
    EXPECT_EQ(cache.containsMany({1}, {other.get()}), Flags({true}));
    cache.set(3, value);
    EXPECT_FALSE(cache.contains(1));
    EXPECT_TRUE(cache.contains(2));
}
