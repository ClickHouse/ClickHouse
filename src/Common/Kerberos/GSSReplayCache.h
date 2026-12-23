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

/// The replay cache of acceptors (RFC 4120, section 3.2.3).
/// An entry is the SHA-256 of the authenticator ciphertext, as MIT's `rcache2` uses: every authenticator has a fresh
/// random confounder, so two different authenticators never have the same ciphertext, and a replay always has.
/// The ciphertext is integrity protected, so a modified copy never gets this far.
/// An entry lives until its authenticator time plus `MAX_CLOCK_SKEW`, whatever the configured clock skew is, and
/// acceptors refuse a clock skew above it, so an authenticator that can still be accepted always has its entry.
/// Expired entries are removed in the order of their expiry, each at most once, so a call costs amortized O(log n),
/// also when the cache is full.
///
/// The server keeps the entries in a file, so that they survive a restart. An entry is written and synced before
/// `record` returns, and a failure to write it refuses the authenticator. The file is a header and fixed size
/// records, appended one per authenticator and rewritten without the expired ones when those are at least half.
/// The file is opened on the first `record`, not at construction, and a file that cannot be read refuses every
/// authenticator until it is fixed or removed by the operator. Another replica with the same keytab has its own file:
/// a replay against it is not seen.
/// Thread safe.
class GSSReplayCache
{
public:
    static constexpr size_t DEFAULT_MAX_ENTRIES = 1000000;

    /// How long an entry is kept after its authenticator time, and the largest clock skew an acceptor accepts.
    /// Three times the default of MIT, so that a raised `clockskew` keeps working; a larger window makes the cache
    /// hold more entries, at most `DEFAULT_MAX_ENTRIES` (about 1100 authentications per second over the window).
    static constexpr UInt32 MAX_CLOCK_SKEW = 900;

    /// In memory only, for tests and tools without a server directory. The server uses the file of `getProcessWide`.
    explicit GSSReplayCache(size_t max_entries_ = DEFAULT_MAX_ENTRIES);

    /// Kept in the file `path_`, which is created if it does not exist, and locked against other processes.
    GSSReplayCache(String path_, size_t max_entries_);

    ~GSSReplayCache();

    GSSReplayCache(const GSSReplayCache &) = delete;
    GSSReplayCache & operator=(const GSSReplayCache &) = delete;

    /// Sets the file of the instance shared by all acceptors of the server. Called once at startup.
    static void initializeProcessWide(const String & path);

    /// The instance shared by all acceptors of the process. Throws if `initializeProcessWide` was not called,
    /// so that a program without a server directory never accepts authenticators with a cache that forgets them.
    static std::shared_ptr<GSSReplayCache> getProcessWide();

    /// Records the authenticator. Throws `Request is a replay` if it is already there,
    /// and refuses the authenticator (fail closed) if the cache is full of live entries or the entry cannot be stored.
    /// Also refuses an authenticator whose entry would already have been removed by an earlier call with a later `now`,
    /// because a replay of it would no longer be found (a caller that checked the clock skew and then stalled).
    /// `authenticator_time` and `now` are seconds since the epoch.
    void record(std::string_view authenticator_ciphertext, Int64 authenticator_time, Int64 now);

    size_t size() const;

    /// The number of records in the file, live or expired. Zero for a cache in memory or before the file is opened.
    size_t fileRecords() const;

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

    /// The methods below are called with the mutex held.

    /// Removes the entries that expired before `now`.
    void removeExpired(Int64 now);
    /// Adds an entry to `entries` and `expiry_heap`, growing the heap first.
    void insert(const Key & key, Int64 expires);
    /// Opens, locks and reads the file, creating it if it does not exist.
    void openFile(Int64 now);
    /// Writes the live entries to a new file that replaces the old one.
    void compactFile();
    /// Appends one record and syncs it.
    void appendRecord(const Key & key, Int64 authenticator_time);
    /// Forgets the file and the entries, so that the next call reads the file again.
    void closeFile();

    const String path;
    const size_t max_entries;
    mutable std::mutex mutex;
    UnorderedSetWithMemoryTracking<Key, KeyHash> entries;
    /// A min-heap by `expires` of the same entries.
    VectorWithMemoryTracking<Expiry> expiry_heap;
    /// Every entry that expired before this time was removed.
    Int64 removed_before = std::numeric_limits<Int64>::min();

    /// The open and locked file, -1 if it is not open (always for a cache in memory).
    int fd = -1;
    /// The number of records in the file after the header.
    size_t file_records = 0;
};

}
