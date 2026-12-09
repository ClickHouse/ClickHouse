#pragma once

#include <Common/CacheBase.h>
#include <base/types.h>

#include <chrono>
#include <optional>
#include <set>


namespace DB
{

/// Bounded cache of successfully-authenticated access tokens.
///
/// An entry is only valid until its `expires_at`.
class TokenAuthCache
{
public:
    struct Entry
    {
        String user_name;
        std::set<String> external_roles;
        String processor_name;
        std::chrono::system_clock::time_point expires_at;
    };

    TokenAuthCache();

    /// Returns the cached entry for `token` iff it is present AND not past its
    /// `expires_at`. A stale hit is removed and reported as a miss, so callers
    /// never observe an expired entry.
    std::optional<Entry> find(const String & token) const;

    /// Inserts or replaces the entry for `token`.
    void add(const String & token, Entry entry) const;

    void clear();

private:
    struct EntryWeight
    {
        size_t operator()(const Entry & entry) const;
    };

    using Cache = CacheBase<String, Entry, std::hash<String>, EntryWeight>;
    mutable Cache cache;
};

}
