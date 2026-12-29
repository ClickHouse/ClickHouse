#pragma once

#include <Common/Kerberos/Types.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <base/types.h>

#include <array>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>

namespace DB::Kerberos
{

/// The replay cache of acceptors (RFC 4120 3.2.3), in memory only, keyed by the SHA-256 of the authenticator ciphertext.
/// An entry lives until its authenticator time plus the clock skew. Nothing survives a restart, so authenticators
/// stamped at or before the start of the process are refused. Thread safe.
class GSSReplayCache
{
public:
    /// About 120 bytes per entry, so at most about 120 MiB, and 3333 authentications per second with a skew of 300.
    static constexpr size_t DEFAULT_MAX_ENTRIES = 1000000;

    /// Authenticators stamped at or before `start_time_` are refused. Tests pass an early time and a small bound.
    explicit GSSReplayCache(Time start_time_, size_t max_entries_ = DEFAULT_MAX_ENTRIES);

    /// The instance shared by all acceptors of the process. Its start time is the wall clock at the first call.
    static std::shared_ptr<GSSReplayCache> getProcessWide();

    /// Creates the process-wide instance at server start, so that its start time precedes every connection.
    static void initializeProcessWide();

    /// Throws if the authenticator is a replay, is stamped at or before the start time, could be a replay of an entry
    /// already removed, or the cache is full. `now` is the time the caller compared with the authenticator time.
    void record(std::string_view authenticator_ciphertext, Time authenticator_time, UInt32 clock_skew, Time now);

    Time getStartTime() const { return start_time; }

    size_t size() const;

private:
    struct Key
    {
        std::array<UInt64, 4> words{};
        bool operator==(const Key & other) const = default;
    };

    struct KeyHash
    {
        /// The words of a SHA-256 are uniform, and the input is authenticated ciphertext.
        size_t operator()(const Key & key) const { return key.words[0]; }
    };

    struct Expiry
    {
        /// The entry is removed when the time in seconds is later than this.
        Int64 expires = 0;
        Time authenticator_time;
        Key key;
    };

    /// Removes the entries that expired before `now`. Called with the mutex held.
    void removeExpired(Int64 now);

    const Time start_time;
    const size_t max_entries;
    mutable std::mutex mutex;
    UnorderedSetWithMemoryTracking<Key, KeyHash> entries;
    /// A min-heap by `expires` of the same entries.
    VectorWithMemoryTracking<Expiry> expiry_heap;
    /// The latest authenticator time of a removed entry. A replay of a removed entry has its time, so every
    /// authenticator stamped at or before this is refused.
    std::optional<Time> latest_removed_time;
};

}
