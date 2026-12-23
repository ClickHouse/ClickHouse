#pragma once

#include <Common/Kerberos/Types.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <base/types.h>

#include <array>
#include <memory>
#include <mutex>
#include <string_view>

namespace DB::Kerberos
{

/// The replay cache of acceptors (RFC 4120, section 3.2.3), in memory only.
/// An entry is the SHA-256 of the authenticator ciphertext, as MIT's `rcache2` uses: every authenticator has a fresh
/// random confounder, so two different authenticators never have the same ciphertext, and a replay always has.
/// The ciphertext is integrity protected, so a modified copy never gets this far.
/// An entry lives until its authenticator time plus the clock skew, after which the authenticator is refused anyway.
/// Thread safe.
class GSSReplayCache
{
public:
    static constexpr size_t DEFAULT_MAX_ENTRIES = 1000000;

    explicit GSSReplayCache(size_t max_entries_ = DEFAULT_MAX_ENTRIES);

    /// The instance shared by all acceptors of the process.
    static std::shared_ptr<GSSReplayCache> getProcessWide();

    /// Records the authenticator. Throws `Request is a replay` if it is already there,
    /// and refuses the authenticator (fail closed) if the cache is full of live entries.
    /// `authenticator_time` and `now` are seconds since the epoch.
    void record(std::string_view authenticator_ciphertext, Int64 authenticator_time, UInt32 clock_skew, Int64 now);

    size_t size() const;

private:
    struct Key
    {
        std::array<UInt64, 4> words;
        bool operator==(const Key & other) const = default;
    };

    struct KeyHash
    {
        size_t operator()(const Key & key) const { return key.words[0]; }
    };

    /// Removes the expired entries. Called with the mutex held.
    void removeExpired(Int64 now);

    const size_t max_entries;
    mutable std::mutex mutex;
    /// The value is the time after which the entry may be removed.
    UnorderedMapWithMemoryTracking<Key, Int64, KeyHash> entries;
    /// The size at which expired entries are removed next, to keep the cost of removal amortized constant.
    size_t next_cleanup_size = 1024;
};

}
