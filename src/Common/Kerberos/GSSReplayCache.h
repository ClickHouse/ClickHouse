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

/// The replay cache of acceptors (RFC 4120, section 3.2.3), in the memory of the process only: no file is read or
/// written. An entry is the SHA-256 of the authenticator ciphertext: every authenticator has a fresh random confounder,
/// so two authenticators never have the same ciphertext, and a replay always has. The ciphertext was already decrypted
/// and its integrity checked, so a modified copy never gets this far.
///
/// An entry lives until its authenticator time plus the clock skew, after which the time check refuses the
/// authenticator anyway. Expired entries are removed in the order of their expiry, each once, so a call costs amortized
/// O(log n), also when the cache is full. When the cache is full of live entries, every new authenticator is refused.
///
/// Nothing survives a restart, so the cache refuses every authenticator stamped at or before the start of the process
/// (`getStartTime`): one captured and used before a restart or an upgrade is not accepted again after it. A client
/// whose clock is behind the server's by N seconds is then refused for the first N seconds after a start (at most the
/// clock skew). An authenticator stamped after the start but used by the previous process (a client clock ahead of the
/// server's) is not refused. Other processes, on this host or on other hosts, do not see the authenticators of this one.
///
/// Thread safe.
class GSSReplayCache
{
public:
    /// About 120 bytes per entry, so at most about 120 MiB, and 3333 authentications per second with a skew of 300.
    static constexpr size_t DEFAULT_MAX_ENTRIES = 1000000;

    /// Authenticators stamped at or before `start_time_` are refused. Tests pass an early time and a small bound.
    explicit GSSReplayCache(Time start_time_, size_t max_entries_ = DEFAULT_MAX_ENTRIES);

    /// The instance shared by all acceptors of the process. Its start time is the wall clock at the first call.
    static std::shared_ptr<GSSReplayCache> getProcessWide();

    /// Creates the process-wide instance, so that its start time is taken at the start of the server, before it accepts
    /// connections. Idempotent.
    static void initializeProcessWide();

    /// Records the authenticator. Refuses it (throws) if it is stamped at or before the start time, if it is already
    /// there (`Request is a replay`), if a replay of it could no longer be found because an entry as old was already
    /// removed (a caller that checked the clock skew with `now` and then stalled while others moved on), or if the
    /// cache is full of live entries. `now` is the time that the caller compared with the authenticator time.
    void record(std::string_view authenticator_ciphertext, Time authenticator_time, UInt32 clock_skew, Time now);

    Time getStartTime() const { return start_time; }

    size_t size() const;

private:
    struct Key
    {
        std::array<UInt64, 4> words;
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
        Int64 expires;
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
