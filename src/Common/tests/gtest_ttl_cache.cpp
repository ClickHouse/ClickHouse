#include <gtest/gtest.h>

#include <Common/CacheBase.h>
#include <Common/CurrentMetrics.h>
#include <Common/TTLCachePolicy.h>
#include <Core/UUID.h>

#include <algorithm>
#include <optional>
#include <vector>

/// Use `MarkCacheBytes` and `MarkCacheFiles` for tests (to avoid introducing one more metric)
namespace CurrentMetrics
{
    extern const Metric MarkCacheBytes;
    extern const Metric MarkCacheFiles;
}

using namespace DB;

namespace
{

/// The current time of the tests. An entry is stale if it expires before it.
Int64 now = 0;

struct Key
{
    int id = 0; /// the only member which is hashed and compared
    std::optional<UUID> user_id = std::nullopt;
    Int64 expires_at = 0;

    bool operator==(const Key & other) const { return id == other.id; }
};

struct KeyHasher
{
    size_t operator()(const Key & key) const { return std::hash<int>()(key.id); }
};

/// The value of an entry is its weight
struct Weight
{
    size_t operator()(const size_t & value) const { return value; }
};

struct IsStale
{
    bool operator()(const Key & key) const { return key.expires_at < now; }
};

/// An entry may be read by the user who wrote it
struct IsAccessible
{
    bool operator()(const Key & key, const Key & entry_key) const { return key.user_id == entry_key.user_id; }
};

const UUID alice = UUID(UInt128(1));
const UUID bob = UUID(UInt128(2));

class TTLCache : public CacheBase<Key, size_t, KeyHasher, Weight>
{
public:
    using Base = CacheBase<Key, size_t, KeyHasher, Weight>;

    TTLCache(size_t max_size_in_bytes, size_t max_count)
        : Base(std::make_unique<TTLCachePolicy<Key, size_t, KeyHasher, Weight, IsStale, IsAccessible>>(
            CurrentMetrics::MarkCacheBytes, CurrentMetrics::MarkCacheFiles, std::make_unique<PerUserTTLCachePolicyUserQuota>()))
    {
        now = 0;
        setMaxSizeInBytes(max_size_in_bytes);
        setMaxCount(max_count);
    }

    void put(int id, std::optional<UUID> user_id = {}, size_t size = 1, Int64 expires_at = 1000)
    {
        set(Key{.id = id, .user_id = user_id, .expires_at = expires_at}, std::make_shared<size_t>(size));
    }

    /// Looks the entry up as the given user. If this is the user who wrote the entry, it makes the entry the most recently used one.
    bool use(int id, std::optional<UUID> user_id = {})
    {
        return get(Key{.id = id, .user_id = user_id}) != nullptr;
    }

    [[nodiscard]] std::vector<int> ids() const
    {
        std::vector<int> res;
        for (const auto & [key, _] : dump())
            res.push_back(key.id);
        std::ranges::sort(res);
        return res;
    }
};

using Ids = std::vector<int>;

}

TEST(TTLCache, EvictsLeastRecentlyUsedEntryOnCount)
{
    TTLCache cache(/*max_size_in_bytes*/ 100, /*max_count*/ 3);
    cache.put(1);
    cache.put(2);
    cache.put(3);
    ASSERT_EQ(cache.ids(), Ids({1, 2, 3}));

    /// A lookup makes entry 1 the most recently used one, so entry 2 becomes the least recently used one.
    ASSERT_TRUE(cache.use(1));
    cache.put(4);
    ASSERT_EQ(cache.ids(), Ids({1, 3, 4}));

    /// `getWithKey` counts as a use as well.
    ASSERT_TRUE(cache.getWithKey(Key{.id = 3}).has_value());
    cache.put(5);
    ASSERT_EQ(cache.ids(), Ids({3, 4, 5}));

    /// `contains` does not.
    ASSERT_TRUE(cache.contains(Key{.id = 3}));
    ASSERT_TRUE(cache.use(4));
    ASSERT_TRUE(cache.use(5));
    ASSERT_TRUE(cache.contains(Key{.id = 3}));
    cache.put(6);
    ASSERT_EQ(cache.ids(), Ids({4, 5, 6}));
}

TEST(TTLCache, LookupWhichMayNotReadEntryIsNotUse)
{
    TTLCache cache(/*max_size_in_bytes*/ 100, /*max_count*/ 3);
    cache.put(1, alice);
    cache.put(2, alice);
    cache.put(3, bob);

    /// The lookups find the entry of another user (the keys are equal), but the entry stays the least recently used one.
    ASSERT_TRUE(cache.use(1, bob));
    ASSERT_TRUE(cache.use(1));
    ASSERT_TRUE(cache.getWithKey(Key{.id = 1, .user_id = bob}).has_value());
    cache.put(4, bob);
    ASSERT_EQ(cache.ids(), Ids({2, 3, 4}));

    /// A lookup of the user who wrote the entry is a use.
    ASSERT_TRUE(cache.use(2, alice));
    cache.put(5, bob);
    ASSERT_EQ(cache.ids(), Ids({2, 4, 5}));
}

TEST(TTLCache, EvictsLeastRecentlyUsedEntriesOnSize)
{
    TTLCache cache(/*max_size_in_bytes*/ 10, /*max_count*/ 100);
    cache.put(1, {}, /*size*/ 4);
    cache.put(2, {}, /*size*/ 4);
    cache.put(3, {}, /*size*/ 2);
    ASSERT_EQ(cache.sizeInBytes(), 10);

    /// The order of use is now 2, 3, 1. The new entry needs the space of entries 2 and 3.
    ASSERT_TRUE(cache.use(1));
    cache.put(4, {}, /*size*/ 5);
    ASSERT_EQ(cache.ids(), Ids({1, 4}));
    ASSERT_EQ(cache.sizeInBytes(), 9);

    /// As few entries as needed are evicted.
    cache.put(5, {}, /*size*/ 1);
    ASSERT_EQ(cache.ids(), Ids({1, 4, 5}));
    cache.put(6, {}, /*size*/ 1);
    ASSERT_EQ(cache.ids(), Ids({4, 5, 6}));
    ASSERT_EQ(cache.sizeInBytes(), 7);
}

TEST(TTLCache, EvictsStaleEntriesBeforeLeastRecentlyUsedEntries)
{
    TTLCache cache(/*max_size_in_bytes*/ 100, /*max_count*/ 3);
    cache.put(1, {}, /*size*/ 1, /*expires_at*/ 1000);
    cache.put(2, {}, /*size*/ 1, /*expires_at*/ 10);
    cache.put(3, {}, /*size*/ 1, /*expires_at*/ 1000);

    /// Entry 2 is stale now. It is evicted although it is the most recently used entry.
    now = 20;
    ASSERT_TRUE(cache.use(2));
    cache.put(4);
    ASSERT_EQ(cache.ids(), Ids({1, 3, 4}));

    /// No stale entries are left: the least recently used entry is evicted.
    cache.put(5);
    ASSERT_EQ(cache.ids(), Ids({3, 4, 5}));

    /// Stale entries are not removed as long as there is space.
    now = 2000;
    cache.remove(Key{.id = 5});
    cache.put(6, {}, /*size*/ 1, /*expires_at*/ 3000);
    ASSERT_EQ(cache.ids(), Ids({3, 4, 6}));
    cache.put(7, {}, /*size*/ 1, /*expires_at*/ 3000);
    ASSERT_EQ(cache.ids(), Ids({6, 7}));
}

TEST(TTLCache, RejectsEntryWhichCanNeverFit)
{
    TTLCache cache(/*max_size_in_bytes*/ 10, /*max_count*/ 100);
    cache.put(1, {}, /*size*/ 4);
    cache.put(2, alice, /*size*/ 4);

    /// Bigger than the cache: not cached, and nothing is evicted for it.
    cache.put(3, {}, /*size*/ 11);
    ASSERT_EQ(cache.ids(), Ids({1, 2}));

    /// Bigger than the quota of the user: the same.
    cache.setQuotaForUser(alice, /*max_size_in_bytes*/ 5, /*max_entries*/ 0);
    cache.put(4, alice, /*size*/ 6);
    ASSERT_EQ(cache.ids(), Ids({1, 2}));
    ASSERT_EQ(cache.sizeInBytes(), 8);

    /// As big as the quota of the user, respectively as the cache: cached, everything else has to go.
    cache.put(5, alice, /*size*/ 5);
    ASSERT_EQ(cache.ids(), Ids({1, 5}));
    cache.put(6, {}, /*size*/ 10);
    ASSERT_EQ(cache.ids(), Ids({6}));
    ASSERT_EQ(cache.sizeInBytes(), 10);
}

TEST(TTLCache, EvictsLeastRecentlyUsedEntriesOfUserOnQuota)
{
    TTLCache cache(/*max_size_in_bytes*/ 100, /*max_count*/ 100);
    cache.setQuotaForUser(alice, /*max_size_in_bytes*/ 0, /*max_entries*/ 2);
    cache.put(1, bob);
    cache.put(2, alice);
    cache.put(3, alice);
    cache.put(4);

    /// The quota of the user is exhausted. The least recently used entry of the user is evicted,
    /// the entries of other users are not touched although they have not been used for a longer time.
    ASSERT_TRUE(cache.use(2, alice));
    cache.put(5, alice);
    ASSERT_EQ(cache.ids(), Ids({1, 2, 4, 5}));

    /// The same with the quota on the size.
    cache.setQuotaForUser(alice, /*max_size_in_bytes*/ 10, /*max_entries*/ 0);
    cache.put(6, alice, /*size*/ 9);
    ASSERT_EQ(cache.ids(), Ids({1, 4, 5, 6}));
    cache.put(7, alice, /*size*/ 10);
    ASSERT_EQ(cache.ids(), Ids({1, 4, 7}));

    /// A lowered quota is applied with the next insert of the user.
    cache.setQuotaForUser(bob, /*max_size_in_bytes*/ 0, /*max_entries*/ 3);
    cache.put(8, bob);
    cache.put(9, bob);
    ASSERT_EQ(cache.ids(), Ids({1, 4, 7, 8, 9}));
    cache.setQuotaForUser(bob, /*max_size_in_bytes*/ 0, /*max_entries*/ 1);
    ASSERT_EQ(cache.ids(), Ids({1, 4, 7, 8, 9}));
    cache.put(10, bob);
    ASSERT_EQ(cache.ids(), Ids({4, 7, 10}));
}

TEST(TTLCache, EvictsEntriesOfAnyUserOnCacheLimits)
{
    TTLCache cache(/*max_size_in_bytes*/ 100, /*max_count*/ 3);
    cache.setQuotaForUser(alice, /*max_size_in_bytes*/ 0, /*max_entries*/ 2);
    cache.put(1, bob);
    cache.put(2, alice);
    cache.put(3, alice);

    /// Both the quota of the user and the cache are full. Evicting the least recently used entry of the user is enough for both.
    cache.put(4, alice);
    ASSERT_EQ(cache.ids(), Ids({1, 3, 4}));

    /// The cache is full: the least recently used entry is evicted, whoever owns it.
    cache.put(5, bob);
    ASSERT_EQ(cache.ids(), Ids({3, 4, 5}));
    cache.put(6);
    ASSERT_EQ(cache.ids(), Ids({4, 5, 6}));

    /// The quota of the user accounts for the entries which were evicted because the cache was full:
    /// the user has only one entry left, so only the cache limit applies and the entry of the other user is evicted.
    ASSERT_TRUE(cache.use(4, alice));
    cache.put(7, alice);
    ASSERT_EQ(cache.ids(), Ids({4, 6, 7}));
}

TEST(TTLCache, ReplacesEntryWithSameKey)
{
    TTLCache cache(/*max_size_in_bytes*/ 10, /*max_count*/ 2);
    cache.setQuotaForUser(alice, /*max_size_in_bytes*/ 0, /*max_entries*/ 1);
    cache.put(1, alice, /*size*/ 5);
    cache.put(2, {}, /*size*/ 5);

    /// The cache and the quota of the user are full, but the new entry takes the place of the old entry with the same key.
    cache.put(1, alice, /*size*/ 4);
    ASSERT_EQ(cache.ids(), Ids({1, 2}));
    ASSERT_EQ(cache.sizeInBytes(), 9);
    ASSERT_EQ(*cache.get(Key{.id = 1}), 4);

    /// The new entry may belong to another user.
    cache.put(1, bob, /*size*/ 3);
    ASSERT_EQ(cache.ids(), Ids({1, 2}));
    ASSERT_EQ(cache.sizeInBytes(), 8);
    cache.put(3, alice, /*size*/ 2);
    ASSERT_EQ(cache.ids(), Ids({1, 3}));
    ASSERT_EQ(cache.sizeInBytes(), 5);
}

TEST(TTLCache, ShrinksWithNextInsert)
{
    TTLCache cache(/*max_size_in_bytes*/ 100, /*max_count*/ 4);
    cache.put(1);
    cache.put(2);
    cache.put(3);
    cache.put(4);

    cache.setMaxCount(2);
    ASSERT_EQ(cache.ids(), Ids({1, 2, 3, 4}));
    cache.put(5);
    ASSERT_EQ(cache.ids(), Ids({4, 5}));
}

TEST(TTLCache, RemoveAndClear)
{
    TTLCache cache(/*max_size_in_bytes*/ 100, /*max_count*/ 4);
    cache.setQuotaForUser(alice, /*max_size_in_bytes*/ 0, /*max_entries*/ 2);
    cache.put(1, alice);
    cache.put(2, alice);
    cache.put(3, bob);
    cache.put(4);

    /// Removed entries are neither evicted again nor counted in the quota of the user.
    cache.remove(Key{.id = 1});
    cache.remove([](const Key & key, const TTLCache::MappedPtr &) { return key.id == 3; });
    ASSERT_EQ(cache.ids(), Ids({2, 4}));
    cache.put(5, alice);
    cache.put(6, bob);
    ASSERT_EQ(cache.ids(), Ids({2, 4, 5, 6}));
    cache.put(7, alice);
    ASSERT_EQ(cache.ids(), Ids({4, 5, 6, 7}));
    cache.put(8);
    ASSERT_EQ(cache.ids(), Ids({5, 6, 7, 8}));

    cache.clear();
    ASSERT_EQ(cache.ids(), Ids({}));
    ASSERT_EQ(cache.sizeInBytes(), 0);
    cache.put(9, alice);
    cache.put(10, alice);
    cache.put(11, alice);
    ASSERT_EQ(cache.ids(), Ids({10, 11}));
}

TEST(TTLCache, Metrics)
{
    const auto bytes_before = CurrentMetrics::get(CurrentMetrics::MarkCacheBytes);
    const auto count_before = CurrentMetrics::get(CurrentMetrics::MarkCacheFiles);

    {
        TTLCache cache(/*max_size_in_bytes*/ 10, /*max_count*/ 3);
        auto check = [&]
        {
            ASSERT_EQ(static_cast<size_t>(CurrentMetrics::get(CurrentMetrics::MarkCacheBytes) - bytes_before), cache.sizeInBytes());
            ASSERT_EQ(static_cast<size_t>(CurrentMetrics::get(CurrentMetrics::MarkCacheFiles) - count_before), cache.count());
        };

        cache.put(1, alice, /*size*/ 3);
        cache.put(2, {}, /*size*/ 3);
        cache.put(3, {}, /*size*/ 3);
        check();

        cache.put(4, {}, /*size*/ 8); /// evicts everything
        check();
        cache.put(5, {}, /*size*/ 1); /// evicts nothing
        check();
        cache.put(6, {}, /*size*/ 11); /// is rejected
        check();
        cache.put(5, {}, /*size*/ 2); /// replaces an entry
        check();
        ASSERT_EQ(cache.sizeInBytes(), 10);
        ASSERT_EQ(cache.count(), 2);

        cache.remove(Key{.id = 4});
        check();
    }

    ASSERT_EQ(CurrentMetrics::get(CurrentMetrics::MarkCacheBytes), bytes_before);
    ASSERT_EQ(CurrentMetrics::get(CurrentMetrics::MarkCacheFiles), count_before);
}
