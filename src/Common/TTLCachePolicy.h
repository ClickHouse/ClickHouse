#pragma once

#include <Common/ICachePolicy.h>
#include <Common/CurrentMetrics.h>
#include <Common/MapWithMemoryTracking.h>
#include <base/UUID.h>
#include <base/defines.h>
#include <base/scope_guard.h>
#include <base/types.h>

#include <limits>
#include <map>
#include <unordered_map>
#include <utility>

namespace DB
{

class PerUserTTLCachePolicyUserQuota : public ICachePolicyUserQuota
{
public:
    void setQuotaForUser(const UUID & user_id, size_t max_size_in_bytes, size_t max_entries) override
    {
        quotas[user_id] = {max_size_in_bytes, max_entries};
    }

    void increaseActual(const UUID & user_id, size_t entry_size_in_bytes) override
    {
        auto & actual_for_user = actual[user_id];
        actual_for_user.size_in_bytes += entry_size_in_bytes;
        actual_for_user.num_items += 1;
    }

    void decreaseActual(const UUID & user_id, size_t entry_size_in_bytes) override
    {
        chassert(actual.contains(user_id));

        chassert(actual[user_id].size_in_bytes >= entry_size_in_bytes);
        actual[user_id].size_in_bytes -= entry_size_in_bytes;

        chassert(actual[user_id].num_items >= 1);
        actual[user_id].num_items -= 1;
    }

    [[nodiscard]] bool approveWrite(const UUID & user_id, size_t entry_size_in_bytes) const override
    {
        auto it_actual = actual.find(user_id);
        Resources actual_for_user{.size_in_bytes = 0, .num_items = 0}; /// if no user is found, the default is no resource consumption
        if (it_actual != actual.end())
            actual_for_user = it_actual->second;

        return approveWriteImpl(user_id, actual_for_user, entry_size_in_bytes);
    }

    [[nodiscard]] bool entryFitsIntoQuota(const UUID & user_id, size_t entry_size_in_bytes) const override
    {
        return approveWriteImpl(user_id, Resources{.size_in_bytes = 0, .num_items = 0}, entry_size_in_bytes);
    }

    void clear() override
    {
        actual.clear();
    }

    struct Resources
    {
        size_t size_in_bytes = 0;
        size_t num_items = 0;
    };

    /// user id --> cache size quota (in bytes) / number of items quota
    std::map<UUID, Resources> quotas;
    /// user id --> actual cache usage (in bytes) / number of items
    std::map<UUID, Resources> actual;

private:
    /// Is the user allowed to write a new entry into the cache, given the resource usage `actual_for_user`?
    [[nodiscard]] bool approveWriteImpl(const UUID & user_id, const Resources & actual_for_user, size_t entry_size_in_bytes) const
    {
        auto it_quota = quotas.find(user_id);
        Resources quota_for_user{.size_in_bytes = std::numeric_limits<size_t>::max(), .num_items = std::numeric_limits<size_t>::max()}; /// if no user is found, the default is no threshold
        if (it_quota != quotas.end())
            quota_for_user = it_quota->second;

        /// Special case: A quota configured as 0 means no threshold
        if (quota_for_user.size_in_bytes == 0)
            quota_for_user.size_in_bytes = std::numeric_limits<UInt64>::max();
        if (quota_for_user.num_items == 0)
            quota_for_user.num_items = std::numeric_limits<UInt64>::max();

        /// Check size quota
        if (actual_for_user.size_in_bytes + entry_size_in_bytes > quota_for_user.size_in_bytes)
            return false;

        /// Check items quota
        if (actual_for_user.num_items + 1 > quota_for_user.num_items)
            return false;

        return true;
    }
};


/// `TTLCachePolicy` evicts entries for which `IsStaleFunction` returns true. If this does not free enough space for a new entry, it evicts
/// the least recently used of the remaining entries. In other words: the time-to-live decides when an entry becomes invalid, and the
/// recency of use decides which valid entries are dropped when the cache (or the quota of a user) is full.
///
/// An entry is used when it is written and when it is looked up by someone who is allowed to read it. `IsAccessibleFunction` decides the
/// latter: it gets the key of the lookup and the key of the found entry. The equality of keys does not say that: keys which belong to
/// different users can be equal. Without this check, a user could keep entries of other users in the cache (and push other entries
/// out of it) just by looking them up, even though the lookup returns nothing to that user.
///
/// The cache size (in bytes and number of entries) can be changed at runtime. It is expected to set both sizes explicitly after construction.
template <typename Key, typename Mapped, typename HashFunction, typename WeightFunction, typename IsStaleFunction, typename IsAccessibleFunction>
class TTLCachePolicy : public ICachePolicy<Key, Mapped, HashFunction, WeightFunction>
{
public:
    using Base = ICachePolicy<Key, Mapped, HashFunction, WeightFunction>;
    using typename Base::MappedPtr;
    using typename Base::KeyMapped;
    using typename Base::OnRemoveEntryFunction;

    explicit TTLCachePolicy(CurrentMetrics::Metric size_in_bytes_metric_, CurrentMetrics::Metric count_metric_, CachePolicyUserQuotaPtr quotas_)
        : Base(std::move(quotas_))
        , max_size_in_bytes(0)
        , max_count(0)
        , size_in_bytes_metric(size_in_bytes_metric_)
        , count_metric(count_metric_)
    {
    }

    ~TTLCachePolicy() override
    {
        clearImpl();
    }


    [[nodiscard]] size_t sizeInBytes() const override
    {
        return size_in_bytes;
    }

    [[nodiscard]] size_t count() const override
    {
        return cache.size();
    }

    [[nodiscard]] size_t maxSizeInBytes() const override
    {
        return max_size_in_bytes;
    }

    [[nodiscard]] size_t maxCount() const override
    {
        return max_count;
    }

    void setMaxCount(size_t max_count_) override
    {
        /// lazy behavior: the cache only shrinks upon the next insert
        max_count = max_count_;
    }

    void setMaxSizeInBytes(size_t max_size_in_bytes_) override
    {
        /// lazy behavior: the cache only shrinks upon the next insert
        max_size_in_bytes = max_size_in_bytes_;
    }

    void clear() override
    {
        clearImpl();
    }

    void remove(const Key & key) override
    {
        auto it = cache.find(key);
        if (it == cache.end())
            return;
        size_t sz = it->second.size_in_bytes;
        eraseEntry(it);

        CurrentMetrics::sub(size_in_bytes_metric, sz);
        CurrentMetrics::sub(count_metric);
    }

    void remove(std::function<bool(const Key &, const MappedPtr &)> predicate) override
    {
        const size_t old_size_in_bytes = size_in_bytes;
        const size_t old_size = cache.size();

        /// Update the metrics even if there was an exception.
        SCOPE_EXIT({
            CurrentMetrics::sub(size_in_bytes_metric, old_size_in_bytes - size_in_bytes);
            CurrentMetrics::sub(count_metric, old_size - cache.size());
        });

        for (auto it = cache.begin(); it != cache.end();)
        {
            if (predicate(it->first, it->second.mapped))
                it = eraseEntry(it);
            else
                ++it;
        }
    }

    MappedPtr get(const Key & key) override
    {
        auto it = cache.find(key);
        if (it == cache.end())
            return {};
        if (is_accessible_function(key, it->first))
            markAsRecentlyUsed(it);
        return it->second.mapped;
    }

    [[nodiscard]] bool contains(const Key & key) const override
    {
        return cache.count(key) != 0;
    }

    [[nodiscard]] MappedPtr getWithoutAccess(const Key & key) const override
    {
        auto it = cache.find(key);
        return it == cache.end() ? MappedPtr{} : it->second.mapped;
    }

    std::optional<KeyMapped> getWithKey(const Key & key) override
    {
        auto it = cache.find(key);
        if (it == cache.end())
            return std::nullopt;
        if (is_accessible_function(key, it->first))
            markAsRecentlyUsed(it);
        return std::make_optional<KeyMapped>({it->first, it->second.mapped});
    }

    /// Makes room for the new entry by evicting other entries: first all stale entries, then, if this was not enough, the least
    /// recently used non-stale entries. An entry which can never fit (it is bigger than the cache or than the quota of its user)
    /// is not cached, and nothing is evicted for it.
    void set(const Key & key, const MappedPtr & mapped) override
    {
        chassert(mapped.get());

        /// A limit of 0 means that the cache stores nothing. Otherwise an entry with a weight of 0 would fit into a cache with
        /// `max_size_in_bytes = 0`.
        if (max_size_in_bytes == 0 || max_count == 0)
            return;

        const size_t old_size_in_bytes = size_in_bytes;
        const size_t old_size = cache.size();
        const size_t entry_size_in_bytes = weight_function(*mapped);

        /// Update the metrics even if there was an exception.
        SCOPE_EXIT({
            /// Both operands have to be cast: with an unsigned right-hand side the subtraction happens
            /// in `size_t` and only the conversion of the wrapped result back to `Int64` makes a shrinking
            /// cache report a negative delta.
            CurrentMetrics::add(size_in_bytes_metric, static_cast<Int64>(size_in_bytes) - static_cast<Int64>(old_size_in_bytes));
            CurrentMetrics::add(count_metric, static_cast<Int64>(cache.size()) - static_cast<Int64>(old_size));
        });

        /// Checks against per-cache limits
        auto sufficient_space_in_cache = [&]()
        {
            return (size_in_bytes + entry_size_in_bytes <= max_size_in_bytes) && (cache.size() + 1 <= max_count);
        };

        /// Checks against per-user limits
        auto sufficient_space_in_cache_for_user = [&]()
        {
            if (key.user_id.has_value())
                return Base::user_quotas->approveWrite(*key.user_id, entry_size_in_bytes);
            return true;
        };

        /// An entry which does not fit into an empty cache, or into the quota of a user without other entries, can never be cached.
        /// Check this upfront, so that no other entries are evicted in vain.
        if (entry_size_in_bytes > max_size_in_bytes)
            return;
        if (key.user_id.has_value() && !Base::user_quotas->entryFitsIntoQuota(*key.user_id, entry_size_in_bytes))
            return;

        /// Remove an existing entry with the same key instead of overwriting its value: the new/old entry keys compare equal
        /// but the entry keys could carry different data. It is removed first, so that the new entry can reuse its space.
        if (auto it = cache.find(key); it != cache.end())
            eraseEntry(it);

        if (!sufficient_space_in_cache() || !sufficient_space_in_cache_for_user())
            removeStaleEntries();

        /// If there are too many non-stale entries, evict the least recently used ones: the entries of the user until the quota of
        /// the user is satisfied, then the entries of any user until the limits of the cache are satisfied. Because of the checks
        /// above, both find enough space before they run out of entries to evict.
        ///
        /// The evictions are not rolled back if the insertion below fails with an exception (the indexes allocate memory, which is
        /// subject to the memory limit). This is fine for a cache: the evicted entries were the least valuable ones, and the cache
        /// stays consistent.
        if (key.user_id.has_value())
        {
            while (!sufficient_space_in_cache_for_user())
            {
                if (!evictLeastRecentlyUsedEntryOfUser(*key.user_id))
                    break;
            }
        }

        while (!sufficient_space_in_cache())
        {
            if (!evictLeastRecentlyUsedEntry())
                break;
        }

        const bool has_space = sufficient_space_in_cache() && sufficient_space_in_cache_for_user();
        chassert(has_space, "No space for an entry which fits into the cache and into the quota of the user");
        if (!has_space)
            return;

        /// Either the cache, the expiry index, the LRU indexes and the user quota are all updated, or none of them.
        ++lru_clock;
        auto it = cache.emplace(key, Cell{.mapped = mapped, .size_in_bytes = entry_size_in_bytes, .last_used = lru_clock}).first;
        const Key & cached_key = it->first; /// the address of a key in `std::unordered_map` is stable
        const Cell & cell = it->second;
        auto expiry_it = expiry_index.end();
        try
        {
            expiry_it = expiry_index.emplace(cached_key.expires_at, &cached_key);
            lru_index.emplace_hint(lru_index.end(), cell.last_used, &cached_key);
            if (cached_key.user_id.has_value())
            {
                user_lru_index.emplace(UserAndLastUsed{*cached_key.user_id, cell.last_used}, &cached_key);
                Base::user_quotas->increaseActual(*cached_key.user_id, entry_size_in_bytes);
            }
        }
        catch (...)
        {
            if (expiry_it != expiry_index.end())
                expiry_index.erase(expiry_it);
            eraseFromLRUIndexes(cached_key, cell);
            cache.erase(it);
            throw;
        }

        size_in_bytes += entry_size_in_bytes;
    }

    [[nodiscard]] std::vector<KeyMapped> dump() const override
    {
        std::vector<KeyMapped> res;
        res.reserve(cache.size());
        for (const auto & [key, cell] : cache)
            res.push_back({key, cell.mapped});
        return res;
    }

private:
    struct Cell
    {
        MappedPtr mapped;
        /// The weight of `mapped` when it was inserted. Stored, so that the accounting of the cache and of the user quotas
        /// stays consistent when the entry is removed.
        size_t size_in_bytes = 0;
        /// When was the entry used (inserted or looked up) the last time? This is a value of `lru_clock` and the key of
        /// the entry in the LRU indexes.
        UInt64 last_used = 0;
    };

    using Cache = std::unordered_map<Key, Cell, HashFunction>;
    Cache cache;

    /// Additionally index the entries sorted by their expiry time (`Key::expires_at`).
    /// This allows to find stale entries faster than iterating `cache`.
    /// A multi-map because multiple expiry index entries can theoretically expire at the same time.
    using ExpiresAt = std::remove_const_t<decltype(Key::expires_at)>;
    using ExpiryIndex = MultiMapWithMemoryTracking<ExpiresAt, const Key *>;
    ExpiryIndex expiry_index;

    /// Additionally index the entries sorted by the time of their last use, to find the least recently used entries.
    /// The time is logical: `lru_clock` ticks with each insert and each lookup, so every entry has a unique time.
    /// There are two such indexes: one with all entries, used to evict entries when the cache is full, and one with the entries
    /// grouped by user, used to evict entries of a user when the quota of the user is exhausted. Entries without user are only
    /// in the former.
    using LRUIndex = MapWithMemoryTracking<UInt64, const Key *>;
    using UserAndLastUsed = std::pair<UUID, UInt64>;
    using UserLRUIndex = MapWithMemoryTracking<UserAndLastUsed, const Key *>;
    LRUIndex lru_index;
    UserLRUIndex user_lru_index;
    UInt64 lru_clock = 0;

    size_t size_in_bytes = 0;
    size_t max_size_in_bytes;
    size_t max_count;

    CurrentMetrics::Metric size_in_bytes_metric;
    CurrentMetrics::Metric count_metric;

    WeightFunction weight_function;
    IsStaleFunction is_stale_function;
    IsAccessibleFunction is_accessible_function;
    /// TODO support OnRemoveEntryFunction callback

    /// Remove an entry from the cache + the expiry index + the LRU indexes.
    /// Returns an iterator to the next cache entry.
    typename Cache::iterator eraseEntry(typename Cache::iterator it)
    {
        size_t sz = it->second.size_in_bytes;
        if (it->first.user_id.has_value())
            Base::user_quotas->decreaseActual(*it->first.user_id, sz);
        size_in_bytes -= sz;
        eraseFromExpiryIndex(it->first);
        chassert(lru_index.contains(it->second.last_used), "Cache entry without LRU index entry");
        eraseFromLRUIndexes(it->first, it->second);
        return cache.erase(it);
    }

    void eraseFromLRUIndexes(const Key & key, const Cell & cell)
    {
        lru_index.erase(cell.last_used);
        if (key.user_id.has_value())
            user_lru_index.erase(UserAndLastUsed{*key.user_id, cell.last_used});
    }

    /// Makes the entry the most recently used one.
    void markAsRecentlyUsed(typename Cache::iterator it)
    {
        const Key & key = it->first;
        Cell & cell = it->second;
        ++lru_clock;
        const UInt64 now = lru_clock;

        /// Move the nodes of the LRU indexes to their new position. This does not allocate memory, so it cannot fail.
        auto node = lru_index.extract(cell.last_used);
        chassert(!node.empty(), "Cache entry without LRU index entry");
        node.key() = now;
        lru_index.insert(lru_index.end(), std::move(node));

        if (key.user_id.has_value())
        {
            auto user_node = user_lru_index.extract(UserAndLastUsed{*key.user_id, cell.last_used});
            chassert(!user_node.empty(), "Cache entry without user LRU index entry");
            user_node.key().second = now;
            user_lru_index.insert(std::move(user_node));
        }

        cell.last_used = now;
    }

    /// Evicts the least recently used entry. Returns false if there is no entry to evict.
    bool evictLeastRecentlyUsedEntry()
    {
        if (lru_index.empty())
            return false;
        auto it = cache.find(*lru_index.begin()->second);
        chassert(it != cache.end());
        eraseEntry(it);
        return true;
    }

    /// Evicts the least recently used entry of the user. Returns false if the user has no entry to evict.
    bool evictLeastRecentlyUsedEntryOfUser(const UUID & user_id)
    {
        auto lru_it = user_lru_index.lower_bound(UserAndLastUsed{user_id, 0});
        if (lru_it == user_lru_index.end() || lru_it->first.first != user_id)
            return false;
        auto it = cache.find(*lru_it->second);
        chassert(it != cache.end());
        eraseEntry(it);
        return true;
    }

    void eraseFromExpiryIndex(const Key & key)
    {
        auto [begin, end] = expiry_index.equal_range(key.expires_at);
        for (auto expiry_it = begin; expiry_it != end; ++expiry_it)
        {
            if (expiry_it->second == &key)
            {
                expiry_index.erase(expiry_it);
                return;
            }
        }
        chassert(false, "Cache entry without expiry index entry");
    }

    void removeStaleEntries()
    {
        while (!expiry_index.empty())
        {
            const Key & oldest_entry = *expiry_index.begin()->second;
            if (!is_stale_function(oldest_entry))
                break;
            auto it = cache.find(oldest_entry);
            chassert(it != cache.end());
            eraseEntry(it);
        }
    }

    void clearImpl()
    {
        CurrentMetrics::sub(size_in_bytes_metric, size_in_bytes);
        CurrentMetrics::sub(count_metric, cache.size());

        cache.clear();
        expiry_index.clear();
        lru_index.clear();
        user_lru_index.clear();
        Base::user_quotas->clear();

        size_in_bytes = 0;
    }

};

}
