#pragma once

#include <Common/ListWithMemoryTracking.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/ServerOwnedMemory.h>
#include <base/defines.h>
#include <boost/noncopyable.hpp>

#include <chrono>
#include <optional>


namespace DB
{

/// A cache whose entries expire when they have not been accessed for `expiration_time`. Not thread-safe.
/// Its memory is the server's: it is allocated and freed in a `ServerOwnedMemoryScope`.
template <typename Key, typename Value>
class ExpireAfterAccessCache : private boost::noncopyable
{
public:
    using Clock = std::chrono::steady_clock;

    explicit ExpireAfterAccessCache(Clock::duration expiration_time_) : expiration_time(expiration_time_) {}

    ~ExpireAfterAccessCache()
    {
        ServerOwnedMemoryScope scope;
        index.clear();
        entries.clear();
    }

    /// Returns the value and restarts its expiration time, or `std::nullopt` if there is no entry or it has expired.
    std::optional<Value> get(const Key & key)
    {
        auto it = index.find(key);
        if (it == index.end())
            return {};

        auto entry = it->second;
        const auto now = Clock::now();
        if (isExpired(*entry, now))
        {
            ServerOwnedMemoryScope scope;
            index.erase(it);
            entries.erase(entry);
            return {};
        }

        entry->last_access_time = now;
        entries.splice(entries.begin(), entries, entry);
        return entry->value;
    }

    /// Stores the value and restarts its expiration time. Also removes the expired entries.
    void set(const Key & key, const Value & value)
    {
        ServerOwnedMemoryScope scope;
        const auto now = Clock::now();
        removeExpired(now);

        if (auto it = index.find(key); it != index.end())
        {
            it->second->value = value;
            it->second->last_access_time = now;
            entries.splice(entries.begin(), entries, it->second);
            return;
        }

        /// Everything that can throw happens before `entries` and `index` get the new entry.
        Entries new_entry;
        new_entry.emplace_back(key, value, now);
        index.emplace(key, new_entry.begin());
        entries.splice(entries.begin(), new_entry);
    }

    void remove(const Key & key)
    {
        auto it = index.find(key);
        if (it == index.end())
            return;
        ServerOwnedMemoryScope scope;
        entries.erase(it->second);
        index.erase(it);
    }

    [[nodiscard]] size_t size() const
    {
        chassert(index.size() == entries.size());
        return index.size();
    }

private:
    struct Entry
    {
        Key key;
        Value value;
        Clock::time_point last_access_time;
    };

    /// The most recently accessed entry first, so the expired entries are at the end.
    using Entries = ListWithMemoryTracking<Entry>;

    [[nodiscard]] bool isExpired(const Entry & entry, Clock::time_point now) const
    {
        return now - entry.last_access_time >= expiration_time;
    }

    void removeExpired(Clock::time_point now)
    {
        while (!entries.empty() && isExpired(entries.back(), now))
        {
            index.erase(entries.back().key);
            entries.pop_back();
        }
    }

    const Clock::duration expiration_time;
    Entries entries;
    MapWithMemoryTracking<Key, typename Entries::iterator> index;
};

}
