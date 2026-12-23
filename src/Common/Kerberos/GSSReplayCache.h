#pragma once

#include <Common/Kerberos/Types.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <base/types.h>

#include <array>
#include <limits>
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
/// Expired entries are removed in the order of their expiry, each at most once, so a call costs amortized O(log n),
/// also when the cache is full. In memory only: after a restart, and on another replica with the same keytab, an
/// authenticator seen before is accepted again within its clock skew window.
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
    /// Also refuses an authenticator whose entry would already have been removed by an earlier call with a later `now`,
    /// because a replay of it would no longer be found (a caller that checked the clock skew and then stalled).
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

    struct Expiry
    {
        /// The time after which the entry may be removed.
        Int64 expires;
        Key key;
    };

    /// Removes the entries that expired before `now`. Called with the mutex held.
    void removeExpired(Int64 now);

    const size_t max_entries;
    mutable std::mutex mutex;
    UnorderedSetWithMemoryTracking<Key, KeyHash> entries;
    /// A min-heap by `expires` of the same entries.
    VectorWithMemoryTracking<Expiry> expiry_heap;
    /// Every entry that expired before this time was removed.
    Int64 removed_before = std::numeric_limits<Int64>::min();
};

}
