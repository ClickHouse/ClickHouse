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
    extern const Metric AIFunctionResultCacheBytes;
    extern const Metric AIFunctionResultCacheCells;
}

namespace ProfileEvents
{
    extern const Event AIFunctionResultCacheEvictions;
}

namespace DB
{

/// A provider response to one request: `text` for chat functions, `embedding` for embedding functions.
/// It belongs to the server, so it is released without charging the query that drops it.
struct AIFunctionResult
{
    String text;
    VectorWithMemoryTracking<Float32> embedding;
    std::chrono::steady_clock::time_point created = std::chrono::steady_clock::now();

    ~AIFunctionResult()
    {
        MemoryTrackerBlockerInThread not_charged_to_query_or_user;
        String().swap(text);
        VectorWithMemoryTracking<Float32>().swap(embedding);
    }
};

struct AIFunctionResultWeight
{
    /// The key, the `shared_ptr` control block and the node of the hash table.
    static constexpr size_t AI_FUNCTION_RESULT_CACHE_OVERHEAD = 128;

    size_t operator()(const AIFunctionResult & result) const
    {
        return sizeof(AIFunctionResult) + result.text.capacity() + result.embedding.capacity() * sizeof(Float32)
            + AI_FUNCTION_RESULT_CACHE_OVERHEAD;
    }
};

/// Provider responses kept for all queries of the server, keyed by the hash of the request and of the user who sent it:
/// the function, the provider, endpoint, API version and API key, the model, the other parameters and the input. Only successful
/// responses are stored. A response older than the TTL is not used, and is removed when it is looked up.
class AIFunctionResultCache : public CacheBase<UInt128, AIFunctionResult, UInt128TrivialHash, AIFunctionResultWeight>
{
public:
    using Base = CacheBase<UInt128, AIFunctionResult, UInt128TrivialHash, AIFunctionResultWeight>;

    AIFunctionResultCache(size_t max_size_in_bytes, UInt64 ttl_seconds_)
        : Base(CurrentMetrics::AIFunctionResultCacheBytes, CurrentMetrics::AIFunctionResultCacheCells, max_size_in_bytes)
        , count_evictions(max_size_in_bytes != 0)
        , ttl_seconds(ttl_seconds_)
    {
    }

    /// Use `getIfFresh`.
    MappedPtr get(const Key & key) = delete;

    /// The cached response, or null when there is none or it is older than the TTL. An expired response is removed.
    MappedPtr getIfFresh(const Key & key)
    {
        auto result = Base::get(key);
        if (!result)
            return nullptr;

        const UInt64 ttl = ttl_seconds.load(std::memory_order_relaxed);
        const auto age = std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - result->created);
        if (ttl == 0 || static_cast<UInt64>(age.count()) < ttl)
            return result;

        /// Another thread can have replaced it with a fresh response, which stays.
        if (removeIfMatches(key, [&](const MappedPtr & resident) { return resident == result; }))
            ProfileEvents::increment(ProfileEvents::AIFunctionResultCacheEvictions);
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
    /// Called for each response the cache drops to stay within its size, not by `clear` or `remove`.
    void onEntryRemoval(size_t /*weight_loss*/, const MappedPtr & /*mapped_ptr*/) override
    {
        if (count_evictions.load(std::memory_order_relaxed))
            ProfileEvents::increment(ProfileEvents::AIFunctionResultCacheEvictions);
    }

    std::atomic<bool> count_evictions;
    std::atomic<UInt64> ttl_seconds;
};

using AIFunctionResultCachePtr = std::shared_ptr<AIFunctionResultCache>;

}
