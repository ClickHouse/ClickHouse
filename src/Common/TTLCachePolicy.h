#pragma once

#include <Common/ICachePolicy.h>
#include <Common/CurrentMetrics.h>
#include <Common/MapWithMemoryTracking.h>
#include <base/UUID.h>
#include <base/defines.h>
#include <base/scope_guard.h>

#include <limits>
#include <map>
#include <unordered_map>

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
};


/// TTLCachePolicy evicts entries for which IsStaleFunction returns true.
///
/// The cache size (in bytes and number of entries) can be changed at runtime. It is expected to set both sizes explicitly after construction.
template <typename Key, typename Mapped, typename HashFunction, typename WeightFunction, typename IsStaleFunction>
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
        size_t sz = weight_function(*it->second);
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
            if (predicate(it->first, it->second))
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
        return it->second;
    }

    [[nodiscard]] bool contains(const Key & key) const override
    {
        return cache.count(key) != 0;
    }

    bool contains(const Key & key, const Mapped * mapped) const override
    {
        auto it = cache.find(key);
        return it != cache.end() && it->second.get() == mapped;
    }

    std::optional<KeyMapped> getWithKey(const Key & key) override
    {
        auto it = cache.find(key);
        if (it == cache.end())
            return std::nullopt;
        return std::make_optional<KeyMapped>({it->first, it->second});
    }

    /// Evicts on a best-effort basis. If there are too many non-stale entries, the new entry may not be cached at all!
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

        if (!sufficient_space_in_cache() || !sufficient_space_in_cache_for_user())
            removeStaleEntries();

        if (sufficient_space_in_cache() && sufficient_space_in_cache_for_user())
        {
            /// Remove existing entries instead of overwriting its value: the new/old entry keys compare equal
            /// but the entry keys could carry different data.
            if (auto it = cache.find(key); it != cache.end())
                eraseEntry(it);

            /// Either the cache, the expiry index and the user quota are all updated, or none of them.
            auto it = cache.emplace(key, mapped).first;
            auto expiry_it = expiry_index.end();
            try
            {
                expiry_it = expiry_index.emplace(it->first.expires_at, &it->first); /// the address of a key in `std::unordered_map` is stable
                if (key.user_id.has_value())
                    Base::user_quotas->increaseActual(*key.user_id, entry_size_in_bytes);
            }
            catch (...)
            {
                if (expiry_it != expiry_index.end())
                    expiry_index.erase(expiry_it);
                cache.erase(it);
                throw;
            }

            size_in_bytes += entry_size_in_bytes;
        }
    }

    [[nodiscard]] std::vector<KeyMapped> dump() const override
    {
        std::vector<KeyMapped> res;
        res.reserve(cache.size());
        for (const auto & [key, mapped] : cache)
            res.push_back({key, mapped});
        return res;
    }

private:
    using Cache = std::unordered_map<Key, MappedPtr, HashFunction>;
    Cache cache;

    /// Additionally index the entries sorted by their expiry time (`Key::expires_at`).
    /// This allows to find stale entries faster than iterating `cache`.
    /// A multi-map because multiple expiry index entries can theoretically expire at the same time.
    using ExpiresAt = std::remove_const_t<decltype(Key::expires_at)>;
    using ExpiryIndex = MultiMapWithMemoryTracking<ExpiresAt, const Key *>;
    ExpiryIndex expiry_index;

    size_t size_in_bytes = 0;
    size_t max_size_in_bytes;
    size_t max_count;

    CurrentMetrics::Metric size_in_bytes_metric;
    CurrentMetrics::Metric count_metric;

    WeightFunction weight_function;
    IsStaleFunction is_stale_function;
    /// TODO support OnRemoveEntryFunction callback

    /// Remove an entry from the cache + the expiry index.
    /// Returns an iterator to the next cache entry.
    typename Cache::iterator eraseEntry(typename Cache::iterator it)
    {
        size_t sz = weight_function(*it->second);
        if (it->first.user_id.has_value())
            Base::user_quotas->decreaseActual(*it->first.user_id, sz);
        size_in_bytes -= sz;
        eraseFromExpiryIndex(it->first);
        return cache.erase(it);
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
        Base::user_quotas->clear();

        size_in_bytes = 0;
    }

};

}
