#pragma once

#include <Common/CacheBase.h>
#include <Common/CurrentMetrics.h>
#include <Common/HashTable/Hash.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Common/ProfileEvents.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Types.h>

#include <atomic>
#include <chrono>
#include <memory>


namespace CurrentMetrics
{
    extern const Metric AICallResultCacheBytes;
    extern const Metric AICallResultCacheCells;
}

namespace ProfileEvents
{
    extern const Event AICallResultCacheEvictions;
}

namespace DB
{

/// A provider response to one request: `text` for chat functions, `embedding` for embedding functions.
/// It belongs to the server, so it is released without charging the query that drops it.
struct AICallResult
{
    String text;
    VectorWithMemoryTracking<Float32> embedding;
    std::chrono::steady_clock::time_point created = std::chrono::steady_clock::now();

    ~AICallResult()
    {
        MemoryTrackerBlockerInThread not_charged_to_query_or_user;
        String().swap(text);
        VectorWithMemoryTracking<Float32>().swap(embedding);
    }
};

struct AICallResultWeight
{
    /// The key, the `shared_ptr` control block and the node of the hash table.
    static constexpr size_t AI_CALL_RESULT_CACHE_OVERHEAD = 128;

    static size_t textWeight(size_t capacity)
    {
        return sizeof(AICallResult) + capacity + AI_CALL_RESULT_CACHE_OVERHEAD;
    }

    size_t operator()(const AICallResult & result) const
    {
        return textWeight(result.text.capacity()) + result.embedding.capacity() * sizeof(Float32);
    }
};

/// Provider responses kept for all queries of the server, keyed by the hash of the request and of the user who sent it:
/// the function, the provider, endpoint, API version and API key, the model, the other parameters and the input. Only successful
/// responses are stored. A response older than the TTL is not used, and is removed when it is looked up.
class AICallResultCache : public CacheBase<UInt128, AICallResult, UInt128TrivialHash, AICallResultWeight>
{
public:
    using Base = CacheBase<UInt128, AICallResult, UInt128TrivialHash, AICallResultWeight>;

    AICallResultCache(size_t max_size_in_bytes, UInt64 ttl_seconds_)
        : Base(CurrentMetrics::AICallResultCacheBytes, CurrentMetrics::AICallResultCacheCells, max_size_in_bytes)
        , count_evictions(max_size_in_bytes != 0)
        , ttl_seconds(ttl_seconds_)
    {
    }

    /// Read the SLRU queues without promoting entries.
    auto snapshot() const
    {
        const auto ttl = getTTL();
        const auto now = std::chrono::steady_clock::now();
        return snapshotSLRU([&](const AICallResult & entry)
        {
            return isFresh(entry, now, ttl);
        });
    }

    /// Use `getIfFresh`.
    MappedPtr get(const Key & key) = delete;

    /// The cached response, or null when there is none or it is older than the TTL. An expired response is removed.
    MappedPtr getIfFresh(const Key & key)
    {
        auto result = Base::get(key);
        if (!result)
            return nullptr;

        if (isFresh(*result, std::chrono::steady_clock::now(), getTTL()))
            return result;

        /// Another thread can have replaced it with a fresh response, which stays.
        if (removeIfMatches(key, [&](const MappedPtr & resident) { return resident == result; }))
            ProfileEvents::increment(ProfileEvents::AICallResultCacheEvictions);
        return nullptr;
    }

    /// Size 0 drops all responses, which are not counted as evictions, as with `clear`.
    void setMaxSizeInBytes(size_t max_size_in_bytes)
    {
        count_evictions.store(max_size_in_bytes != 0, std::memory_order_relaxed);
        Base::setMaxSizeInBytes(max_size_in_bytes);
    }

    /// 0 means that responses never expire.
    void setTTL(UInt64 ttl_seconds_) { ttl_seconds.store(ttl_seconds_, std::memory_order_relaxed); }
    UInt64 getTTL() const { return ttl_seconds.load(std::memory_order_relaxed); }

private:
    static bool isFresh(const AICallResult & entry, std::chrono::steady_clock::time_point now, UInt64 ttl)
    {
        const auto age = std::chrono::duration_cast<std::chrono::seconds>(now - entry.created);
        return ttl == 0 || static_cast<UInt64>(age.count()) < ttl;
    }

    /// Called for each response the cache drops to stay within its size, not by `clear` or `remove`.
    void onEntryRemoval(size_t /*weight_loss*/, const MappedPtr & /*mapped_ptr*/) override
    {
        if (count_evictions.load(std::memory_order_relaxed))
            ProfileEvents::increment(ProfileEvents::AICallResultCacheEvictions);
    }

    std::atomic<bool> count_evictions;
    std::atomic<UInt64> ttl_seconds;
};

using AICallResultCachePtr = std::shared_ptr<AICallResultCache>;

}
