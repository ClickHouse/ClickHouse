#include <Access/TokenAuthCache.h>

#include <Common/CurrentMetrics.h>

#include <memory>


namespace CurrentMetrics
{
    extern const Metric TokenCacheBytes;
    extern const Metric TokenCacheEntries;
}

namespace DB
{

namespace
{
    constexpr size_t TOKEN_CACHE_MAX_ENTRIES = 65536;
    constexpr size_t TOKEN_CACHE_MAX_SIZE_IN_BYTES = 128 * 1024 * 1024;
}

size_t TokenAuthCache::EntryWeight::operator()(const Entry & entry) const
{
    size_t weight = sizeof(Entry) + entry.user_name.size() + entry.processor_name.size();
    for (const auto & role : entry.external_roles)
        weight += role.size();
    return weight;
}

TokenAuthCache::TokenAuthCache()
    : cache(CurrentMetrics::TokenCacheBytes, CurrentMetrics::TokenCacheEntries,
            TOKEN_CACHE_MAX_SIZE_IN_BYTES, TOKEN_CACHE_MAX_ENTRIES)
{
}

std::optional<TokenAuthCache::Entry> TokenAuthCache::find(const String & token) const
{
    auto mapped = cache.get(token);
    if (!mapped)
        return std::nullopt;

    /// Ensure entry has not expired
    if (mapped->expires_at <= std::chrono::system_clock::now())
    {
        cache.remove(token);
        return std::nullopt;
    }

    return *mapped;
}

void TokenAuthCache::add(const String & token, Entry entry) const
{
    cache.set(token, std::make_shared<Entry>(std::move(entry)));
}

void TokenAuthCache::clear()
{
    cache.clear();
}

}
