#pragma once

#include <Common/Exception.h>
#include <Common/ICachePolicy.h>
#include <Common/LRUCachePolicy.h>
#include <Common/SLRUCachePolicy.h>
#include <Common/SIEVECachePolicy.h>
#include <Common/CurrentMetrics.h>
#include <Common/ServerOwnedMemory.h>
#include <base/scope_guard.h>

#include <base/UUID.h>
#include <base/defines.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>


namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

/// Thread-safe cache that evicts entries using special cache policy
/// (default policy evicts entries which are not used for a long time).
/// WeightFunction is a functor that takes Mapped as a parameter and returns "weight" (approximate size)
/// of that value.
/// Cache starts to evict entries when their total weight exceeds max_size_in_bytes.
/// Value weight should not change after insertion.
template <typename TKey, typename TMapped, typename HashFunction = std::hash<TKey>, typename WeightFunction = EqualWeightFunction<TMapped>>
class CacheBase
{
private:
    using CachePolicy = ICachePolicy<TKey, TMapped, HashFunction, WeightFunction>;

public:
    using Key = typename CachePolicy::Key;
    using Mapped = typename CachePolicy::Mapped;
    using MappedPtr = typename CachePolicy::MappedPtr;
    using KeyMapped = typename CachePolicy::KeyMapped;

    static constexpr auto NO_MAX_COUNT = 0uz;
    static constexpr auto DEFAULT_SIZE_RATIO = 0.5l;
    static constexpr auto DEFAULT_CACHE_POLICY = "SLRU";

    /// Use this ctor if you only care about the cache size but not internals like the cache policy.
    explicit CacheBase(
        CurrentMetrics::Metric size_in_bytes_metric,
        CurrentMetrics::Metric count_metric,
        size_t max_size_in_bytes,
        size_t max_count = NO_MAX_COUNT,
        double size_ratio = DEFAULT_SIZE_RATIO)
    {
        /// Construct the default policy directly instead of delegating to the ctor below, so that caches which never
        /// select a policy by name do not instantiate the code of the other policies.
        using SLRUPolicy = SLRUCachePolicy<TKey, TMapped, HashFunction, WeightFunction>;
        cache_policy = std::make_unique<SLRUPolicy>(size_in_bytes_metric, count_metric, max_size_in_bytes, max_count, size_ratio, makeOnRemoveEntryFunction());
    }

    /// Use this ctor if the user should be able to configure the cache policy and cache sizes via settings. Supports only general-purpose policies LRU, SLRU and SIEVE.
    explicit CacheBase(
        std::string_view cache_policy_name,
        CurrentMetrics::Metric size_in_bytes_metric,
        CurrentMetrics::Metric count_metric,
        size_t max_size_in_bytes,
        size_t max_count,
        double size_ratio)
    {
        auto on_remove_entry_function = makeOnRemoveEntryFunction();

        if (cache_policy_name.empty())
        {
            cache_policy_name = DEFAULT_CACHE_POLICY;
        }

        if (cache_policy_name == "LRU")
        {
            using LRUPolicy = LRUCachePolicy<TKey, TMapped, HashFunction, WeightFunction>;
            cache_policy = std::make_unique<LRUPolicy>(size_in_bytes_metric, count_metric, max_size_in_bytes, max_count, on_remove_entry_function);
        }
        else if (cache_policy_name == "SLRU")
        {
            using SLRUPolicy = SLRUCachePolicy<TKey, TMapped, HashFunction, WeightFunction>;
            cache_policy = std::make_unique<SLRUPolicy>(size_in_bytes_metric, count_metric, max_size_in_bytes, max_count, size_ratio, on_remove_entry_function);
        }
        else if (cache_policy_name == "SIEVE")
        {
            using SIEVEPolicy = SIEVECachePolicy<TKey, TMapped, HashFunction, WeightFunction>;
            cache_policy = std::make_unique<SIEVEPolicy>(size_in_bytes_metric, count_metric, max_size_in_bytes, max_count, on_remove_entry_function);
        }
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown cache policy name: {}", cache_policy_name);
    }

    /// Use this ctor to provide an arbitrary cache policy.
    explicit CacheBase(std::unique_ptr<ICachePolicy<TKey, TMapped, HashFunction, WeightFunction>> cache_policy_)
        : cache_policy(std::move(cache_policy_))
    {}

    /// The entries and the bookkeeping of the cache are the server's: setting, evicting and removing entries is done in a
    /// `ServerOwnedMemoryScope`, see `Common/ServerOwnedMemory.h`. Not for caches owned by a query.
    void markServerOwned() { server_owned = true; }

    MappedPtr get(const Key & key)
    {
        std::lock_guard lock(mutex);
        auto res = cache_policy->get(key);
        if (res)
            ++hits;
        else
            ++misses;
        return res;
    }

    std::optional<KeyMapped> getWithKey(const Key & key)
    {
        std::lock_guard lock(mutex);
        auto res = cache_policy->getWithKey(key);
        if (res.has_value())
            ++hits;
        else
            ++misses;
        return res;
    }

    std::vector<MappedPtr> getMany(const std::vector<Key> & keys)
    {
        std::vector<MappedPtr> values;
        values.resize(keys.size());

        std::lock_guard lock(mutex);

        for (size_t i = 0; i < keys.size(); ++i)
        {
            auto res = cache_policy->get(keys[i]);
            if (res)
                ++hits;
            else
                ++misses;

            values[i] = std::move(res);
        }

        return values;
    }

    /// Insert several entries under one lock.
    void setMany(const std::vector<Key> & keys, const std::vector<MappedPtr> & mapped)
    {
        [[maybe_unused]] auto server_owned_scope = serverOwnedScope();
        chassert(keys.size() == mapped.size());
        std::lock_guard lock(mutex);
        for (size_t i = 0; i < keys.size(); ++i)
            cache_policy->set(keys[i], mapped[i]);
    }

    /// `getMany` that does not touch the priorities of the entries and does not count hits and misses: for a
    /// caller that looks at the entries to decide whether to use them, and calls `getMany` if it does.
    std::vector<MappedPtr> getManyWithoutAccess(const std::vector<Key> & keys) const
    {
        std::vector<MappedPtr> values(keys.size());
        std::lock_guard lock(mutex);
        for (size_t i = 0; i < keys.size(); ++i)
            values[i] = cache_policy->getWithoutAccess(keys[i]);
        return values;
    }

    /// Which of the keys are in the cache, under one lock. Does not touch the priorities.
    std::vector<bool> containsMany(const std::vector<Key> & keys) const
    {
        std::vector<bool> result(keys.size());
        std::lock_guard lock(mutex);
        for (size_t i = 0; i < keys.size(); ++i)
            result[i] = cache_policy->contains(keys[i]);
        return result;
    }

    bool contains(const Key & key) const
    {
        std::lock_guard lock(mutex);
        return cache_policy->contains(key);
    }

    /// If the key is in the cache, calls func(value) with the value stored for it under the mutex of the cache,
    /// so that the entry cannot be evicted or replaced meanwhile, and returns true. Like `contains`, does not
    /// change the priority of the entry.
    template <typename Func>
    bool doIfContains(const Key & key, Func && func) const
    {
        std::lock_guard lock(mutex);
        const auto value = cache_policy->getWithoutAccess(key);
        if (!value)
            return false;
        func(value);
        return true;
    }

    void set(const Key & key, const MappedPtr & mapped)
    {
        [[maybe_unused]] auto server_owned_scope = serverOwnedScope();
        std::lock_guard lock(mutex);
        cache_policy->set(key, mapped);
    }

    /// `set`, but only if nothing is cached under `key`, in one lock, so that it never replaces what a concurrent `set` stored.
    /// Unlike `getOrSet`, it waits for no loader: `mapped` is made by the caller. Returns whether it was set.
    bool setIfAbsent(const Key & key, const MappedPtr & mapped)
    {
        [[maybe_unused]] auto server_owned_scope = serverOwnedScope();
        std::lock_guard lock(mutex);
        if (cache_policy->contains(key))
            return false;
        cache_policy->set(key, mapped);
        return true;
    }

    /// `set`, and whether `mapped` is in the cache right after it: the policy can refuse it or evict it at once.
    /// If it is, calls `on_resident` under the same lock, so nothing else can replace it before the call returns.
    template <typename OnResident>
    bool setAndContains(const Key & key, const MappedPtr & mapped, OnResident && on_resident)
    {
        [[maybe_unused]] auto server_owned_scope = serverOwnedScope();
        std::lock_guard lock(mutex);
        cache_policy->set(key, mapped);
        if (!cache_policy->contains(key))
            return false;
        on_resident();
        return true;
    }

    /// `setAndContains` for a value that the caller has made out of the one it has seen in the cache for the key,
    /// `expected` (null if it has seen none). If the cache holds another value for the key by now - another caller
    /// has stored its own in between - nothing is stored and `replaced` is set, so that the caller can make its
    /// value out of the new one: of two concurrent updates of the value of a key neither is lost. A value that was
    /// evicted in between does not count, `mapped` has what it had. `on_resident` gets the value that `mapped`
    /// has replaced: `expected`, or null if it was evicted in between.
    template <typename OnResident>
    bool setUnlessReplacedAndContains(const Key & key, const MappedPtr & expected, const MappedPtr & mapped, bool & replaced, OnResident && on_resident)
    {
        [[maybe_unused]] auto server_owned_scope = serverOwnedScope();
        std::lock_guard lock(mutex);
        const auto current = cache_policy->get(key);
        replaced = current && current != expected;
        if (replaced)
            return false;
        cache_policy->set(key, mapped);
        if (!cache_policy->contains(key))
            return false;
        on_resident(current);
        return true;
    }

    /// If the value for the key is in the cache, returns it. If it is not, calls load_func() to
    /// produce it, saves the result in the cache and returns it.
    /// Only one of several concurrent threads calling getOrSet() will call load_func(),
    /// others will wait for that call to complete and will use its result (this helps prevent cache stampede).
    /// Exceptions occurring in load_func will be propagated to the caller. Another thread from the
    /// set of concurrent threads will then try to call its load_func etc.
    ///
    /// Returns std::pair of the cached value and a bool indicating whether the value was produced during this call.
    template <typename LoadFunc>
    std::pair<MappedPtr, bool> getOrSet(const Key & key, LoadFunc && load_func)
    {
        /// Declared first, so that it covers the release of the token too.
        auto server_owned_scope = serverOwnedScope();
        InsertTokenHolder token_holder;
        {
            std::lock_guard cache_lock(mutex);
            auto val = cache_policy->get(key);
            if (val)
            {
                ++hits;
                return std::make_pair(val, false);
            }

            auto & token = insert_tokens[key];
            if (!token)
                token = std::make_shared<InsertToken>(*this);

            token_holder.acquire(&key, token, cache_lock);
        }

        InsertToken * token = token_holder.token.get();

        std::lock_guard token_lock(token->mutex);

        token_holder.cleaned_up = token->cleaned_up;

        if (token->value)
        {
            /// Another thread already produced the value while we waited for token->mutex.
            ++hits;
            return std::make_pair(token->value, false);
        }

        ++misses;
        {
            /// The value is made at the level of the caller, who decides whom it is charged to.
            server_owned_scope.reset();
            SCOPE_EXIT({ server_owned_scope = serverOwnedScope(); });
            token->value = load_func();
        }

        std::lock_guard cache_lock(mutex);

        /// Insert the new value only if the token is still in present in insert_tokens.
        /// (The token may be absent because of a concurrent clear() call).
        bool result = false;
        auto token_it = insert_tokens.find(key);
        if (token_it != insert_tokens.end() && token_it->second.get() == token)
        {
            cache_policy->set(key, token->value);
            result = true;
        }

        if (!token->cleaned_up)
            token_holder.cleanup(token_lock, cache_lock);

        return std::make_pair(token->value, result);
    }

    void getStats(size_t & out_hits, size_t & out_misses) const
    {
        std::lock_guard lock(mutex);
        out_hits = hits;
        out_misses = misses;
    }

    std::vector<KeyMapped> dump() const
    {
        std::lock_guard lock(mutex);
        return cache_policy->dump();
    }

    void clear()
    {
        clearAndThen([] {});
    }

    /// Like `clear`, and calls func() under the mutex of the cache right after, so that nothing is inserted
    /// in between. The cache policy removes the entries without calling `onEntryRemoval`.
    template <typename Func>
    void clearAndThen(Func && func)
    {
        [[maybe_unused]] auto server_owned_scope = serverOwnedScope();
        std::lock_guard lock(mutex);
        insert_tokens.clear();
        hits = 0;
        misses = 0;
        cache_policy->clear();
        func();
    }

    void remove(const Key & key)
    {
        [[maybe_unused]] auto server_owned_scope = serverOwnedScope();
        std::lock_guard lock(mutex);
        cache_policy->remove(key);
    }

    void remove(std::function<bool(const Key&, const MappedPtr &)> predicate)
    {
        [[maybe_unused]] auto server_owned_scope = serverOwnedScope();
        std::lock_guard lock(mutex);
        cache_policy->remove(predicate);
    }

    /// O(1) "remove iff" by key: looks up the resident under `key` and
    /// removes it only when `predicate(resident)` returns true. Returns
    /// whether the entry was removed. Atomic with respect to concurrent
    /// set/get/remove (single mutex acquisition for lookup + remove).
    ///
    /// Note: the predicate is invoked with a `MappedPtr` copy of the stored
    /// shared_ptr (cache_policy->get also bumps LRU position as a side
    /// effect), so the predicate sees `use_count() == stored_refs + 1`.
    /// Callers reasoning about use_count should account for the extra ref.
    bool removeIfMatches(const Key & key, std::function<bool(const MappedPtr &)> predicate)
    {
        [[maybe_unused]] auto server_owned_scope = serverOwnedScope();
        std::lock_guard lock(mutex);
        auto value = cache_policy->get(key);
        if (!value || !predicate(value))
            return false;
        cache_policy->remove(key);
        return true;
    }

    /// "Compare and set" by key: replaces the resident under `key` with `mapped` only when the
    /// resident is `expected` (the same object). Returns whether it was replaced. Atomic like
    /// removeIfMatches, and like it bumps the LRU position of the resident.
    bool replaceIfMatches(const Key & key, const MappedPtr & expected, const MappedPtr & mapped)
    {
        [[maybe_unused]] auto server_owned_scope = serverOwnedScope();
        std::lock_guard lock(mutex);
        auto value = cache_policy->get(key);
        if (!value || value != expected)
            return false;
        cache_policy->set(key, mapped);
        return true;
    }

    /// Like `removeIfMatches`, but if `update(resident)` returns true, sets the resident again to recompute its weight.
    /// `update` runs under the cache lock, so no eviction sees a changed resident with its old weight.
    bool updateIfMatches(const Key & key, std::function<bool(const MappedPtr &)> update)
    {
        [[maybe_unused]] auto server_owned_scope = serverOwnedScope();
        std::lock_guard lock(mutex);
        auto value = cache_policy->get(key);
        if (!value || !update(value))
            return false;
        cache_policy->set(key, value);
        return true;
    }

    size_t sizeInBytes() const
    {
        std::lock_guard lock(mutex);
        return cache_policy->sizeInBytes();
    }

    size_t count() const
    {
        std::lock_guard lock(mutex);
        return cache_policy->count();
    }

    size_t maxSizeInBytes() const
    {
        std::lock_guard lock(mutex);
        return cache_policy->maxSizeInBytes();
    }

    /// See `ICachePolicy::maxSizeOfEntry`.
    size_t maxSizeOfEntry(const Key & key) const
    {
        std::lock_guard lock(mutex);
        return cache_policy->maxSizeOfEntry(key);
    }

    size_t maxCount() const
    {
        std::lock_guard lock(mutex);
        return cache_policy->maxCount();
    }

    void setMaxCount(size_t max_count)
    {
        [[maybe_unused]] auto server_owned_scope = serverOwnedScope();
        std::lock_guard lock(mutex);
        cache_policy->setMaxCount(max_count);
    }

    void setMaxSizeInBytes(size_t max_size_in_bytes)
    {
        [[maybe_unused]] auto server_owned_scope = serverOwnedScope();
        std::lock_guard lock(mutex);
        cache_policy->setMaxSizeInBytes(max_size_in_bytes);
    }

    void setQuotaForUser(const UUID & user_id, size_t max_size_in_bytes, size_t max_entries)
    {
        std::lock_guard lock(mutex);
        cache_policy->setQuotaForUser(user_id, max_size_in_bytes, max_entries);
    }

    /// For unit tests.
    /// Do not use it anywhere else as this is not thread-safe.
    const CachePolicy & getCachePolicy()
    {
        std::lock_guard lock(mutex);
        return *cache_policy;
    }

    virtual ~CacheBase() = default;

protected:
    mutable std::mutex mutex;

private:
    std::unique_ptr<CachePolicy> cache_policy TSA_GUARDED_BY(mutex);
    bool server_owned = false;

    std::optional<ServerOwnedMemoryScope> serverOwnedScope() const
    {
        if (!server_owned)
            return {};
        return std::optional<ServerOwnedMemoryScope>(std::in_place);
    }

    typename CachePolicy::OnRemoveEntryFunction makeOnRemoveEntryFunction()
    {
        return [this](size_t weight_loss, const MappedPtr & mapped_ptr)
        {
            onEntryRemoval(weight_loss, mapped_ptr);
        };
    }

    std::atomic<size_t> hits{0};
    std::atomic<size_t> misses{0};

    /// Represents pending insertion attempt.
    struct InsertToken
    {
        explicit InsertToken(CacheBase & cache_) : cache(cache_) {}

        std::mutex mutex;
        bool cleaned_up TSA_GUARDED_BY(mutex) = false;
        MappedPtr value TSA_GUARDED_BY(mutex);

        CacheBase & cache;
        size_t refcount = 0; /// Protected by the cache mutex
    };

    using InsertTokenById = std::unordered_map<Key, std::shared_ptr<InsertToken>, HashFunction>;

    /// This class is responsible for removing used insert tokens from the insert_tokens map.
    /// Among several concurrent threads the first successful one is responsible for removal. But if they all
    /// fail, then the last one is responsible.
    struct InsertTokenHolder
    {
        const Key * key = nullptr;
        std::shared_ptr<InsertToken> token;
        bool cleaned_up = false;

        InsertTokenHolder() = default;

        void acquire(const Key * key_, const std::shared_ptr<InsertToken> & token_, std::lock_guard<std::mutex> & /* cache_lock */)
            TSA_NO_THREAD_SAFETY_ANALYSIS // disabled only because we can't reference the parent-level cache mutex from here
        {
            key = key_;
            token = token_;
            ++token->refcount;
        }

        void cleanup(std::lock_guard<std::mutex> & /* token_lock */, std::lock_guard<std::mutex> & /* cache_lock */)
            TSA_NO_THREAD_SAFETY_ANALYSIS // disabled only because we can't reference the parent-level cache mutex from here
        {
            token->cache.insert_tokens.erase(*key);
            token->cleaned_up = true;
            cleaned_up = true;
        }

        ~InsertTokenHolder()
        {
            if (!token)
                return;

            if (cleaned_up)
                return;

            std::lock_guard token_lock(token->mutex);

            if (token->cleaned_up)
                return;

            std::lock_guard cache_lock(token->cache.mutex);

            --token->refcount;
            if (token->refcount == 0)
                cleanup(token_lock, cache_lock);
        }
    };

    friend struct InsertTokenHolder;

    InsertTokenById insert_tokens TSA_GUARDED_BY(mutex);

    /// This is called when an entry is being evicted from the cache.
    /// Override this method if you want to handle individual entry removals from cache
    virtual void onEntryRemoval(size_t /*weight_loss*/, const MappedPtr &) { }
};


}
