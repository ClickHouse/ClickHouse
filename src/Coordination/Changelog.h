#pragma once

#include <libnuraft/ptr.hxx>
#include <Common/ThreadPool_fwd.h>
#include <Common/ConcurrentBoundedQueue.h>
#include <Common/SharedMutex.h>
#include <base/defines.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <exception>
#include <map>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <variant>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <filesystem>

namespace nuraft
{
    struct log_entry;
    struct buffer;
    struct raft_server;
}

namespace DB
{
    class ReadBuffer;
    class ReadBufferFromFileBase;
}

namespace Poco
{
    class Logger;
}

using LoggerPtr = std::shared_ptr<Poco::Logger>;

namespace DB
{

using Checksum = uint64_t;

using LogEntryPtr = nuraft::ptr<nuraft::log_entry>;
using LogEntries = std::vector<LogEntryPtr>;
using LogEntriesPtr = nuraft::ptr<LogEntries>;
using BufferPtr = nuraft::ptr<nuraft::buffer>;

struct KeeperLogInfo;
class KeeperContext;
using KeeperContextPtr = std::shared_ptr<KeeperContext>;
class IDisk;
using DiskPtr = std::shared_ptr<IDisk>;

enum class ChangelogVersion : uint8_t
{
    V0 = 0,
    V1 = 1, /// with 64 bit buffer header
    V2 = 2, /// with compression and duplicate records
};

static constexpr auto CURRENT_CHANGELOG_VERSION = ChangelogVersion::V2;

struct ChangelogRecordHeader
{
    ChangelogVersion version = CURRENT_CHANGELOG_VERSION;
    uint64_t index = 0; /// entry log number
    uint64_t term = 0;
    int32_t value_type{};
    uint64_t blob_size = 0;
};

/// Changelog record on disk
struct ChangelogRecord
{
    ChangelogRecordHeader header;
    nuraft::ptr<nuraft::buffer> blob;
};

/// The checksum that is stored before the record header. It is never 0 for a record with an all-zero header.
Checksum computeRecordChecksum(const ChangelogRecord & record);

struct ChangelogFileOperation;
using ChangelogFileOperationPtr = std::shared_ptr<ChangelogFileOperation>;

/// changelog_fromindex_toindex.bin
/// [fromindex, toindex] <- inclusive
struct ChangelogFileDescription
{
    std::string prefix;
    uint64_t from_log_index{};
    uint64_t to_log_index{};
    std::string extension;

    /// True when this file's records are `zstd`-compressed. Recorded positions are offsets into the
    /// *decompressed* stream, so plan-based/direct read paths reject such files instead of seeking
    /// the raw bytes and decoding garbage. Startup replay is unaffected: it always decompresses.
    bool is_compressed = false;

    DiskPtr disk;
    std::string path;

    /// Unknown-version move marker retained with an unselected startup recovery copy.
    std::optional<std::string> recovery_marker_path;

    /// Sources of background moves of this changelog that published the destination but could not
    /// remove the source, guarded by file_mutex. They are stale copies of the range that are retired
    /// with it.
    std::vector<std::pair<DiskPtr, std::string>> leftover_move_sources;

    /// True for a recovery copy made for the source of a move that published its destination but
    /// failed to remove the source. The failure may have happened after the file was unlinked, while
    /// synchronizing its parent directory, so the removal of this copy must tolerate a missing file.
    bool may_be_absent = false;

    /// Set for a retained recovery copy that was renamed to this path in the detached directory of
    /// its disk, until the parent directories of both paths are synchronized. The copy is no longer
    /// at `path`, but the rename is not durable yet: after a power loss the copy can reappear there,
    /// so the descriptor must not be forgotten before the synchronization is retried and succeeds.
    std::optional<std::string> unsynchronized_detached_path;

    bool broken_at_end = false;

    /// Set by the startup read if the file ends with zeros after its last record (a prefilled file after a crash): the end of
    /// that record. `Changelog::finalizeChangelogsAfterRead` cuts the zeros off and resets it.
    std::optional<uint64_t> zero_tail_valid_end;

    /// Guards disk/path/removed_from_disk. Readers take the shared lock and run concurrently;
    /// removal/move take the exclusive lock and wait for in-flight reads before mutating/deleting.
    DB::SharedMutex file_mutex;

    bool marked_as_deleted = false;

    /// Set under file_mutex just before disk->removeFile(). Unlike `marked_as_deleted` (scheduled but
    /// may still be on disk), this means the file is actually gone. Readers re-check this and return nullptr.
    bool removed_from_disk = false;

    /// Maximal index-consecutive, physically contiguous spans of current (non-superseded) records in
    /// this file. A rewrite leaves the old records on disk and starts a new run at the append
    /// position. Read-ahead planners use this to bound fill cursors to a single run.
    /// Mutated only under the exclusive changelog_lock, read under the shared lock. Fill tasks run
    /// without that lock and must never touch this. Not persisted; rebuilt by the init scan.
    struct ValidRuns
    {
        struct Run
        {
            size_t start_position = 0;  /// == logs_location[first_index].position
            uint64_t first_index = 0;
        };

        /// Sorted by first_index; run i covers [runs[i].first_index, runs[i+1].first_index), the last
        /// covers [runs.back().first_index, end_index). A run may over-claim compacted indices at its
        /// tail (compaction drops pending locations before they are folded in), but reads clip to
        /// retained_start, so those indices are never queried.
        std::vector<Run> runs;
        /// One-past the last located index recorded into this file. 0 = no runs.
        uint64_t end_index = 0;
        /// Physical one-past-end of the last recorded record (contiguity check for extension).
        size_t end_position = 0;

        void addLocatedRecord(uint64_t index, size_t position, size_t size_in_file);
        /// Keep only claims below index (run containing index-1 survives, truncated implicitly).
        void truncateAt(uint64_t index, size_t new_end_position);
        void clear();
    };

    ValidRuns valid_runs;

    std::deque<std::weak_ptr<ChangelogFileOperation>> file_operations;

    /// How many entries should be stored in this log
    uint64_t expectedEntriesCountInLog() const { return to_log_index - from_log_index + 1; }

    /// For pure reads of fields written only under withWriteLock. Never blocks concurrently with
    /// other withReadLock calls on the same file.
    template <typename TFunction>
    decltype(auto) withReadLock(TFunction && fn)
    {
        std::shared_lock lock(file_mutex);
        return fn();
    }

    /// For mutations of the file's identity or existence: removal, move, rotation.
    template <typename TFunction>
    decltype(auto) withWriteLock(TFunction && fn)
    {
        std::unique_lock lock(file_mutex);
        return fn();
    }

    std::string getPathSafe()
    {
        std::shared_lock lock(file_mutex);
        return path;
    }

    /// Waits for the background operations on this file and rethrows the first error of a move,
    /// including the error of a move whose operation already expired. A failed `writeAt` terminates
    /// Keeper, see `KeeperLogStore::write_at`.
    void waitAllAsyncOperations();

    /// Records the failure of a background move of this file. `file_operations` holds weak pointers,
    /// so the operation that failed can expire once the background thread proceeds to the next one,
    /// before `waitAllAsyncOperations` observes it. The error stays here until then, and it is not
    /// cleared afterwards: the unpublished copy that failed to be removed remains on the destination.
    void setMoveError(std::exception_ptr e);

    std::mutex move_error_mutex;
    std::exception_ptr move_error;
};

using ChangelogFileDescriptionPtr = std::shared_ptr<ChangelogFileDescription>;

struct KeeperChangelogStatus
{
    uint64_t from_log_index;
    uint64_t to_log_index;
    std::optional<uint64_t> last_entry_index;
    String path;
    DiskPtr disk;
    bool is_compressed;
    bool active;
    bool is_broken;
};

class ChangelogWriter;

struct LogFileSettings
{
    bool force_sync = true;
    bool compress_logs = true;
    uint64_t rotate_interval = 100000;
    uint64_t max_size = 0;
    uint64_t overallocate_size = 0;
    uint64_t latest_logs_cache_size_threshold = 0;
    uint64_t latest_logs_cache_entry_count_threshold = 0;
    /// 0 = automatically use the number of CPU cores (resolved by Changelog's constructor).
    uint64_t startup_read_max_streams = 0;
    uint64_t startup_read_buffer_size = 8 * 1024 * 1024;
    /// Prefill the next changelog file, see `ChangelogPrefiller` (the setting `changelog_prefill_next_file`).
    bool prefill_next_file = false;
    /// How long the start waits for the first prefilled file. Not a coordination setting: only tests change it.
    uint64_t prefill_startup_wait_ms = 10000;
};

struct FlushSettings
{
    uint64_t max_flush_batch_size = 1000;
    uint64_t min_time_between_fsyncs_ms = 0;
};

struct LogLocation
{
    ChangelogFileDescriptionPtr file_description;
    size_t position;
    size_t size_in_file;
};

/// Like `LogLocation`, but does not own the file reference, so a lookup copies no `shared_ptr`.
/// Valid until the next change of the `LogLocationIndex` it came from.
struct LogLocationView
{
    const ChangelogFileDescriptionPtr & file_description;
    size_t position;
    size_t size_in_file;
};

/// Locations of the log entries [firstIndex(), lastIndex()], with no gaps.
/// One 16-byte slot per entry, and one file reference per run of entries in the same file.
/// Not thread-safe: the caller holds changelog_lock.
class LogLocationIndex
{
public:
    [[nodiscard]] bool empty() const { return slots.empty(); }
    [[nodiscard]] size_t size() const { return slots.size(); }
    /// Precondition for firstIndex and lastIndex: !empty().
    [[nodiscard]] uint64_t firstIndex() const
    {
        chassert(!slots.empty());
        return first_index;
    }

    [[nodiscard]] uint64_t lastIndex() const
    {
        chassert(!slots.empty());
        return first_index + slots.size() - 1;
    }

    [[nodiscard]] bool contains(uint64_t index) const { return !slots.empty() && index >= first_index && index - first_index < slots.size(); }

    /// `index` must be lastIndex() + 1, or any index when the index is empty. Anything else throws LOGICAL_ERROR.
    void add(uint64_t index, const LogLocation & location);

    [[nodiscard]] std::optional<LogLocationView> find(uint64_t index) const;
    /// Throws LOGICAL_ERROR if `index` is not located.
    [[nodiscard]] LogLocationView at(uint64_t index) const;

    /// Drops [firstIndex(), index). Everything if index > lastIndex().
    void eraseBefore(uint64_t index);
    /// Drops (index, lastIndex()]. Everything if index < firstIndex().
    void eraseAfter(uint64_t index);
    void clear();

    /// Calls f(file) for every run that holds a located entry with index >= from, in index order.
    template <typename F>
    void forEachFile(uint64_t from, F && f) const
    {
        if (slots.empty() || from > lastIndex())
            return;
        for (size_t r = runOf(std::max(from, first_index)); r < runs.size(); ++r)
            f(runs[r].file);
    }

    /// Calls f(index, LogLocationView) for every located entry, in index order.
    template <typename F>
    void forEach(F && f) const
    {
        size_t r = 0;
        for (size_t i = 0; i < slots.size(); ++i)
        {
            const uint64_t index = first_index + i;
            while (r + 1 < runs.size() && runs[r + 1].first_index <= index)
                ++r;
            f(index, LogLocationView{runs[r].file, slots[i].position, slots[i].size_in_file});
        }
    }

private:
    struct Slot
    {
        size_t position;
        size_t size_in_file;
    };

    struct FileRun
    {
        /// Of the front run, it can be below first_index after eraseBefore.
        uint64_t first_index;
        ChangelogFileDescriptionPtr file;
    };

    /// Position in `runs` of the run that holds `index`. Precondition: contains(index).
    [[nodiscard]] size_t runOf(uint64_t index) const;

    uint64_t first_index = 0;
    std::deque<Slot> slots;
    std::vector<FileRun> runs;
};

/// Read plan built under changelog_lock and executed without it.
/// Holds shared_ptr refs to keep file descriptors alive across the lock release.
struct LogReadPlan
{
    /// File position descriptor shared by direct reads and read-ahead fill cursors.
    /// count > 0 always: exact record count for direct reads; bounds fill cursors to a single valid
    /// run's flushed records (safe on the active file).
    struct FileSpan
    {
        ChangelogFileDescriptionPtr file_description;
        size_t position = 0; /// byte offset of the first record in the file
        uint64_t first_index = 0; /// log index of the record at `position`
        size_t count = 0; /// number of consecutive records covered by this span
    };

    /// Speculative fill cursors. Present only when read-ahead is engaged.
    using ReadAheadWindow = std::deque<FileSpan>;

    using Item = std::variant<LogEntryPtr, FileSpan>;   /// LogEntryPtr = already in cache
    std::vector<Item> items;
    std::optional<ReadAheadWindow> read_ahead_window;   /// present ⇒ use serveReadAhead
    uint64_t start_index = 0;
    size_t requested_entry_count = 0; /// = end - start; a reservation hint, not a positional anchor
    bool logs_compacted = false;      /// true => log compacted below requested start; caller gets nullptr

    /// Snapshot of LogEntryStorage::truncation_epoch taken while building this plan. A mismatch
    /// against currentTruncationEpoch at execution time means a concurrent writeAt truncated and
    /// rewrote entries this plan references; the executor must discard rather than serve it.
    uint64_t epoch = 0;
};

using IndexToLogEntry = std::unordered_map<uint64_t, LogEntryPtr>;

/// Bytes charged to the latest logs cache for one entry: the entry's serialized buffer rounded up to
/// the allocator's size class, plus the fixed cost of the per-entry objects that keep it reachable.
/// This is what `latest_logs_cache_size_threshold` bounds, so the threshold means resident memory
/// rather than payload bytes; for small entries the two differ by several times.
size_t cachedLogEntryBytes(const LogEntryPtr & log_entry);

/// Settings for the decoded changelog read-ahead engine. One shared reader/fill implementation
/// (ReadAheadReader) backs two independent consumers: peer catch-up read-ahead, gated by `enabled`
/// and using window_bytes/max_peer_readers/eviction_timeout_ms/pool_threads; and commit read-ahead,
/// always enabled when `commit_window_bytes != 0`; its reader is created on demand and idle-evicted.
struct ReadAheadSettings
{
    /// Gates peer read-ahead only; commit read-ahead is controlled solely by commit_window_bytes.
    bool enabled = false;
    uint64_t window_bytes = 64 * 1024 * 1024; /// peer read-ahead per-reader byte budget
    uint64_t max_peer_readers = 8;
    uint64_t eviction_timeout_ms = 30000;
    uint64_t pool_threads = 0; /// 0 = derived from max_peer_readers
    uint64_t serve_wait_timeout_ms = 200; /// shared bound on the serve-side wait for peer and commit reads alike
    uint64_t chunk_size = 16; /// shared fill chunk size for peer and commit readers alike
    /// Maximum bytes of decoded entries buffered ahead of the commit thread. 0 disables commit
    /// read-ahead entirely, independent of `enabled`. Deliberately defaults to inert here (unlike
    /// the coordination setting's 16 MiB default) so tests building a log store directly opt in.
    uint64_t commit_window_bytes = 0;
};

/// If `pool_threads` is pinned below `max_peer_readers`, every pool thread can end up permanently
/// pinned to a per-reader fill task, starving further readers indefinitely. Throws BAD_ARGUMENTS.
void validateReadAheadSettings(const ReadAheadSettings & settings);

/// Decoded-entry read-ahead reader state, shared between the serve path and the fill task. One
/// instance backs either a follower's catch-up stream or, via LogEntryStorage::COMMIT_READER_ID,
/// the commit reader. Full definition in Changelog.cpp.
struct ReadAheadReader;

/**
  * Storage for storing and handling deserialized entries from disk.
  * It consists of an in-memory cache and two decoded read-ahead subsystems, relying on the fact
  * that entries are read sequentially in Raft (replication, committing) rather than randomly, so
  * an LRU/SLRU-style cache would not help.
  *
  * The latest logs cache holds the most recent logs in memory (unflushed tail plus a flushed
  * suffix), bounded by latest_logs_cache_entry_count_threshold and by
  * latest_logs_cache_size_threshold, which is charged in `cachedLogEntryBytes`, that is resident
  * bytes rather than payload bytes; once persisted, its location is recorded (logs_location) and the
  * entry may be evicted.
  *
  * Replication is served by per-peer read-ahead readers (peer_readers): each follower gets a
  * dedicated reader decoding entries ahead of the requested range.
  *
  * Committing is served by a single commit read-ahead reader (commit_reader), created on demand and
  * idle-evicted, built on the same machinery but exempt from peer capacity limits, with its window
  * sized by ReadAheadSettings::commit_window_bytes. Lookup order: in-memory hits -> commit reader
  * fast-path pop -> on miss, build a plan and bounded-wait for the reader -> blocking direct read.
  *
  * Both planners derive fill cursors from per-file valid-run metadata (ChangelogFileDescription::
  * valid_runs, appendRunCursors), bounding every cursor to a single run of current records. This
  * covers the active file's flushed prefix too.
  */
struct LogEntryStorage
{
    LogEntryStorage(const LogFileSettings & log_settings, ReadAheadSettings readahead_settings_, KeeperContextPtr keeper_context_);

    ~LogEntryStorage();

    void addEntry(uint64_t index, const LogEntryPtr & log_entry);
    void addEntryWithLocation(uint64_t index, const LogEntryPtr & log_entry, const LogLocation & log_location);
    /// clean all logs up to (but not including) index
    void cleanUpTo(uint64_t index);
    /// clean all logs after (but not including) index
    void cleanAfter(uint64_t index);
    bool contains(uint64_t index) const;
    LogEntryPtr getEntry(uint64_t index) const;
    void clear();
    LogEntryPtr getLatestConfigChange() const;
    uint64_t termAt(uint64_t index) const;

    using IndexWithLogLocation = std::pair<uint64_t, LogLocation>;

    void addLogLocations(std::vector<IndexWithLogLocation> && indices_with_log_locations);

    void refreshCache();

    /// Build a read plan for [start, end). Must be called under changelog_lock (shared). No disk I/O.
    /// retained_start is the first retained index (= Changelog::getStartIndex()).
    LogReadPlan getReadPlan(uint64_t start, uint64_t end, int64_t max_size_bytes, uint64_t retained_start) const;

    /// Execute a read plan without holding changelog_lock. Returns nullptr if the log was compacted
    /// below start or a file was removed from disk. read_deadline_ms=0 means no deadline; if exceeded,
    /// returns the prefix decoded so far.
    /// TSA: changelog_lock released by caller after plan build; file lifetime held by ChangelogFileDescriptionPtr
    /// refs in the plan.
    LogEntriesPtr executeReadPlan(const LogReadPlan & plan, uint64_t read_deadline_ms) const TSA_NO_THREAD_SAFETY_ANALYSIS;

    /// Build a read-ahead plan. Must be called under changelog_lock (shared).
    /// Returns a plan with read_ahead_window set if read-ahead is active, absent to fall back to executeReadPlan.
    LogReadPlan getReadAheadPlan(uint64_t start, uint64_t end, int64_t max_size_bytes, uint64_t retained_start) const;

    /// Serve a read-ahead request for reader_id. Must be called without changelog_lock.
    /// Returns nullptr on compaction or snapshot fallback.
    /// TSA: takes readers_mutex briefly then releases; fill/serve coordination under ReadAheadReader::fill_serve_mutex.
    LogEntriesPtr serveReadAhead(int32_t reader_id, const LogReadPlan & plan) TSA_NO_THREAD_SAFETY_ANALYSIS;

    bool isPeerReadAheadEnabled() const { return readahead_settings.enabled; }

    /// Current truncation-epoch snapshot (see LogReadPlan::epoch). Safe to call without changelog_lock.
    uint64_t currentTruncationEpoch() const { return truncation_epoch.load(); }

    /// In-memory hits only (no disk IO, no mutation). Caller holds changelog_lock (shared).
    LogEntryPtr getEntryFromMemory(uint64_t index) const;

    /// Commit read-ahead fast path: pop the commit reader's deque front if it equals index.
    LogEntryPtr tryPopCommitReadAhead(uint64_t index);

    /// Build a single-entry commit plan with bounded fill cursors. Under changelog_lock (shared).
    LogReadPlan getCommitReadPlan(uint64_t index, uint64_t retained_start) const;

    /// Serve a commit read: install cursors, bounded wait, blocking fallback read. Called without
    /// changelog_lock; returns nullptr only if the entry is genuinely gone.
    LogEntryPtr serveCommitEntry(uint64_t index, const LogReadPlan & plan) TSA_NO_THREAD_SAFETY_ANALYSIS;

    void getKeeperLogInfo(KeeperLogInfo & log_info) const;

    bool isConfigLog(uint64_t index) const;

    size_t empty() const;
    size_t size() const;
    size_t getFirstIndex() const;

    void shutdown();

    /// Test-only: verify valid-run metadata is consistent with logs_location. Must be called while
    /// the instance is quiescent.
    void checkValidRunsConsistency() const;

    /// Test-only: total bytes currently buffered in the given reader's deque (COMMIT_READER_ID for
    /// the commit reader), or 0 if no such reader exists.
    size_t getReaderDecodedBytesForTests(int32_t reader_id) const;

    /// Test-only: whether the commit reader currently exists.
    bool hasCommitReaderForTests() const;

    /// True when latest_logs_cache has no size or entry-count threshold (retains the whole live log, never evicts).
    bool isUnlimitedCacheMode() const { return latest_logs_cache.hasUnlimitedSpace(); }

    /// Sets both latest_logs_cache thresholds to 0. Must be called before any entry is added.
    void ignoreLatestLogsCacheLimits();

    void addLocation(uint64_t index, uint64_t term, int32_t value_type, const LogEntryPtr & log_entry, const LogLocation & log_location);

    void addEntryToLatestCache(uint64_t index, const LogEntryPtr & log_entry);

    void setLatestConfig(uint64_t index, LogEntryPtr log_entry);

private:
    void updateTermInfoWithNewEntry(uint64_t index, uint64_t term);

    struct InMemoryCache
    {
        explicit InMemoryCache(size_t size_threshold_, size_t count_threshold_);

        void addEntry(uint64_t index, LogEntryPtr log_entry);

        void updateStatsWithNewEntry(uint64_t index, size_t entry_bytes);

        void popOldestEntry();

        [[nodiscard]] bool containsEntry(uint64_t index) const;

        [[nodiscard]] LogEntryPtr getEntry(uint64_t index) const;

        void cleanUpTo(uint64_t index);
        void cleanAfter(uint64_t index);

        [[nodiscard]] bool empty() const;
        [[nodiscard]] size_t numberOfEntries() const;
        [[nodiscard]] bool hasSpaceAvailable(size_t entry_bytes) const;
        void clear();

        [[nodiscard]] bool hasUnlimitedSpace() const;

        /// Mapping log_id -> log_entry
        IndexToLogEntry cache;
        /// Sum of `cachedLogEntryBytes` over the cached entries, compared against `size_threshold`.
        size_t cache_size = 0;
        size_t min_index_in_cache = 0;
        size_t max_index_in_cache = 0;

        size_t size_threshold;
        size_t count_threshold;
    };

    InMemoryCache latest_logs_cache;

    LogEntryPtr latest_config;
    uint64_t latest_config_index = 0;

    mutable LogEntryPtr first_log_entry;
    mutable uint64_t first_log_index = 0;

    mutable std::mutex logs_location_mutex;
    std::vector<IndexWithLogLocation> unapplied_indices_with_log_locations;
    LogLocationIndex logs_location;

    /// store indices of logs that contain config changes
    std::unordered_set<uint64_t> logs_with_config_changes;

    struct LogTermInfo
    {
        uint64_t term = 0;
        uint64_t first_index = 0;
    };

    /// store first index of each term
    /// so we don't have to fetch log to return that information
    /// terms are monotonically increasing so first index is enough
    std::deque<LogTermInfo> log_term_infos;

    std::atomic<bool> is_shutdown{false};
    KeeperContextPtr keeper_context;
    LoggerPtr log;

    /// Append bounded fill cursors covering `file`'s valid runs over [from_index, end_limit).
    /// PRECONDITION: caller holds changelog_lock (shared); from_index is located and its location is in
    /// `file`. Returns the exclusive end of the emitted coverage (== from_index when nothing to emit).
    /// Bounded by `logs_location.lastIndex()`, never by latest_logs_cache: the cache window moves forward
    /// with appends, so a cached entry may be evicted before the fill reaches it and gets served from
    /// the already-decoded read-ahead instead of stalling on a replan.
    uint64_t appendRunCursors(
        LogReadPlan::ReadAheadWindow & window,
        const ChangelogFileDescriptionPtr & file,
        uint64_t from_index,
        uint64_t end_limit) const;

    /// Shared N+1 planning step: extend the window with the next file's cursors past `coverage_end`.
    /// PRECONDITION: `coverage_end` is located or above `logs_location.lastIndex()` (the caller guards 0, e.g. the
    /// peer site's `if (prev_file)` check); otherwise `logs_location.at` throws `LOGICAL_ERROR`.
    void appendNextFileCursors(LogReadPlan::ReadAheadWindow & window, uint64_t coverage_end) const;

    /// Mark a reader closed and remove it from the map. Fill task self-exits asynchronously.
    /// Taken by value, not by reference into the map, since erasing the entry below would dangle a reference.
    void retireReaderLocked(int32_t reader_id, std::shared_ptr<ReadAheadReader> reader) TSA_REQUIRES(readers_mutex);

    /// Close and discard all per-peer readers (and the commit reader). Called on writeAt to invalidate
    /// stale decoded content.
    void closeAllReaders(); ///< self-locking (acquires readers_mutex)

    /// Lazily create the read-ahead thread pool.
    void ensureReadAheadPoolLocked() TSA_REQUIRES(readers_mutex);

    /// Evict idle readers (peer readers and, once past eviction_timeout, the commit reader too).
    /// Gated by map capacity and a wall-clock interval to avoid scanning on every call.
    void evictIdleReadersLocked(std::chrono::steady_clock::time_point now) TSA_REQUIRES(readers_mutex);

    /// Self-locking wrapper for callers that don't already hold readers_mutex.
    void evictIdleReadersIfNeeded();

    /// Reap a terminal reader for reader_id (if any), enforce max_peer_readers, and create/schedule a new
    /// reader. Returns nullptr when at capacity (caller should fall back to direct read).
    std::shared_ptr<ReadAheadReader> acquireReaderLocked(int32_t reader_id, const LogReadPlan & plan, std::chrono::steady_clock::time_point now)
        TSA_REQUIRES(readers_mutex);

    /// Create a fresh reader and schedule its fill task. Returns nullptr if the pool is unavailable
    /// (post-shutdown). Shared by per-peer and commit-reader acquisition; does not touch the maps.
    std::shared_ptr<ReadAheadReader> makeReaderLocked(uint64_t start_index, size_t budget_bytes, std::chrono::steady_clock::time_point now)
        TSA_REQUIRES(readers_mutex);

    /// Install the new plan into an existing reader (rewind if non-sequential, push fill cursors).
    /// Caller holds reader.fill_serve_mutex.
    void installPlanLocked(ReadAheadReader & reader, const LogReadPlan & plan);

    /// Serve items from reader's deque, falling back to direct read for any tail that is not available.
    LogEntriesPtr drainReader(int32_t reader_id, const std::shared_ptr<ReadAheadReader> & reader, const LogReadPlan & plan);

    /// Background fill task for one read-ahead reader (peer or commit).
    void fillTask(std::shared_ptr<ReadAheadReader> reader) const;

    /// Bumped at the top of cleanAfter (writeAt truncation), before any mutation; not bumped by
    /// cleanUpTo (compaction), which is already fenced by removed_from_disk. See LogReadPlan::epoch.
    std::atomic<uint64_t> truncation_epoch{0};

    ReadAheadSettings readahead_settings;
    mutable std::mutex readers_mutex;
    std::unordered_map<int32_t, std::shared_ptr<ReadAheadReader>> peer_readers TSA_GUARDED_BY(readers_mutex);
    std::unique_ptr<ThreadPool> readahead_pool TSA_GUARDED_BY(readers_mutex);
    /// Written under readers_mutex; read via relaxed load by evictIdleReadersIfNeeded's fast-path gate.
    /// Stores the raw tick count since std::atomic<time_point> would need an internal lock.
    std::atomic<std::chrono::steady_clock::rep> last_eviction_scan_ticks{0};

    std::chrono::steady_clock::time_point lastEvictionScanTimePoint() const
    {
        return std::chrono::steady_clock::time_point(
            std::chrono::steady_clock::duration(last_eviction_scan_ticks.load(std::memory_order_relaxed)));
    }

    /// Sentinel reader id for the commit reader (logging + drainReader retire routing).
    static constexpr int32_t COMMIT_READER_ID = -2;
    /// Reader feeding the NuRaft commit loop; created on demand, idle-evicted, owned separately from
    /// peer_readers, exempt from max_peer_readers capacity.
    std::shared_ptr<ReadAheadReader> commit_reader TSA_GUARDED_BY(readers_mutex);

    std::shared_ptr<ReadAheadReader> acquireCommitReaderLocked(const LogReadPlan & plan, std::chrono::steady_clock::time_point now)
        TSA_REQUIRES(readers_mutex);
    void retireCommitReaderLocked() TSA_REQUIRES(readers_mutex);
};

/// Simplest changelog with files rotation.
/// No compression, no metadata, just entries with headers one by one.
/// Able to read broken files/entries and discard them. Not thread safe.
class Changelog
{
public:
    Changelog(
        LoggerPtr log_,
        LogFileSettings log_file_settings,
        FlushSettings flush_settings,
        ReadAheadSettings readahead_settings,
        KeeperContextPtr keeper_context_);

    Changelog(Changelog &&) = delete;

    /// Reads changelog files from disk (see computeStartToReadFrom for the start index), truncates
    /// broken entries, and removes files after them. Dispatches to the serial or parallel reader.
    /// With `load_last_commited_entry`, the entry at `last_commited_log_index` is also read when `logs_to_keep` is 0.
    void readChangelogAndInitWriter(uint64_t last_commited_log_index, uint64_t logs_to_keep, bool load_last_commited_entry = false);

    /// Add entry to log with index.
    void appendEntry(uint64_t index, const LogEntryPtr & log_entry);

    /// Write entry at index and truncate all subsequent entries.
    void writeAt(uint64_t index, const LogEntryPtr & log_entry);

    /// Remove log files with to_log_index <= up_to_log_index.
    void compact(uint64_t up_to_log_index);

    /// Remove all entries and log files; the next entry gets index last_log_index + 1.
    void discardAllEntries(uint64_t last_log_index);

    uint64_t getNextEntryIndex() const;

    uint64_t getStartIndex() const;

    /// Last entry in log, or fake entry with term 0 if log is empty
    LogEntryPtr getLastEntry() const;

    /// Get entry with latest config in logstore
    LogEntryPtr getLatestConfigChange() const;

    /// Must be called under changelog_lock.
    LogReadPlan getReadPlan(uint64_t start, uint64_t end, int64_t max_size_bytes = 0);
    /// Must be called without changelog_lock.
    LogEntriesPtr executeReadPlan(const LogReadPlan & plan, uint64_t read_deadline_ms = 0) TSA_NO_THREAD_SAFETY_ANALYSIS;

    /// Must be called under changelog_lock.
    LogReadPlan getReadAheadPlan(uint64_t start, uint64_t end, int64_t max_size_bytes) const;
    /// Must be called without changelog_lock.
    LogEntriesPtr serveReadAhead(int32_t reader_id, const LogReadPlan & plan) TSA_NO_THREAD_SAFETY_ANALYSIS;
    bool isPeerReadAheadEnabled() const;

    /// In-memory hits only (no disk IO, no mutation). Caller holds changelog_lock (shared).
    LogEntryPtr entryFromMemory(uint64_t index) const;
    /// Commit read-ahead fast path: pop the commit reader's deque front iff it equals index.
    LogEntryPtr tryPopCommitReadAhead(uint64_t index);
    /// Build a single-entry commit plan with bounded fill cursors. Under changelog_lock (shared).
    LogReadPlan getCommitReadPlan(uint64_t index) const;
    /// Serve a commit read: install cursors, bounded wait, blocking fallback read. Called without
    /// changelog_lock; returns nullptr only if the entry is genuinely gone.
    LogEntryPtr serveCommitEntry(uint64_t index, const LogReadPlan & plan) TSA_NO_THREAD_SAFETY_ANALYSIS;

    /// Current truncation-epoch snapshot (see LogReadPlan::epoch). Safe to call without changelog_lock.
    uint64_t currentTruncationEpoch() const;

    /// Return entry at position index
    LogEntryPtr entryAt(uint64_t index) const;

    /// Serialize entries into the buffer that `applyEntriesFromBuffer` reads
    static BufferPtr serializeEntriesToBuffer(const LogEntries & entries);

    /// Apply entries from buffer overriding existing entries
    void applyEntriesFromBuffer(uint64_t index, nuraft::buffer & buffer);

    bool isConfigLog(uint64_t index) const;
    uint64_t termAt(uint64_t index) const;

    /// Fsync latest log to disk and flush buffer
    bool flush();

    std::shared_ptr<bool> flushAsync();

    void shutdownWriteThreads();
    void shutdownAppendCompletionThread();
    void shutdown();

    uint64_t size() const;

    uint64_t lastDurableIndex() const
    {
        std::lock_guard lock{durable_idx_mutex};
        return last_durable_idx;
    }

    /// Wait until all appended logs are durable. Does not request a flush: a flush must be
    /// already requested (`flushAsync`), else it waits forever.
    void waitAllLogsDurable()
    {
        std::unique_lock lock{durable_idx_mutex};
        durable_idx_cv.wait(lock, [&] { return last_durable_idx == max_log_id.load(std::memory_order_relaxed); });
    }

    void setRaftServer(const nuraft::ptr<nuraft::raft_server> & raft_server_);

    bool isInitialized() const;

    void getKeeperLogInfo(KeeperLogInfo & log_info) const;

    /// Test-only: forwards to LogEntryStorage::checkValidRunsConsistency.
    void checkValidRunsConsistencyForTests() const { entry_storage.checkValidRunsConsistency(); }

    /// Test-only: forwards to LogEntryStorage::getReaderDecodedBytesForTests.
    size_t getReaderDecodedBytesForTests(int32_t reader_id) const { return entry_storage.getReaderDecodedBytesForTests(reader_id); }

    /// Test-only: forwards to LogEntryStorage::hasCommitReaderForTests.
    bool hasCommitReaderForTests() const { return entry_storage.hasCommitReaderForTests(); }

    /// Test-only: the changelog writer has a prefilled spare file for the next rotation.
    bool isPrefilledFileReadyForTests() const;

    /// Test-only: force the serial (non-parallel) startup read path regardless of compression state.
    void setForceSerialStartupReadForTesting(bool value) { force_serial_startup_read_for_test = value; }

    std::vector<KeeperChangelogStatus> getChangelogsStatus() const;

    static ChangelogFileDescriptionPtr getChangelogFileDescription(const std::filesystem::path & path);

    static void readChangelog(ChangelogFileDescriptionPtr changelog_description, LogEntryStorage & entry_storage);
    static void spliceChangelog(ChangelogFileDescriptionPtr source_changelog, ChangelogFileDescriptionPtr destination_changelog);
    static std::string formatChangelogPath(const std::string & name_prefix, uint64_t from_index, uint64_t to_index, const std::string & extension);

    /// Fsync log to disk
    ~Changelog();

private:
    /// Pack log_entry into changelog record
    static ChangelogRecord buildRecord(uint64_t index, const LogEntryPtr & log_entry);

    DiskPtr getDisk() const;
    DiskPtr getLatestLogDisk() const;

    /// Currently existing changelogs
    std::map<uint64_t, ChangelogFileDescriptionPtr> existing_changelogs;
    /// Same-range recovery copies retained at startup and removed with the registered range.
    std::unordered_map<uint64_t, std::vector<ChangelogFileDescriptionPtr>> retained_duplicate_changelogs;

    /// The state of `retained_duplicate_changelogs` at the last scan for the copies superseded by the
    /// writer, to skip the scan on appends that cannot find anything new.
    std::optional<uint64_t> retained_copies_checked_for_writer_start;
    size_t retained_copies_checked_count = 0;

    using ChangelogIter = decltype(existing_changelogs)::iterator;

    /// Detaches the changelogs in [begin, end) and forgets them. Throws if one cannot be detached: a
    /// changelog that stays at its path while forgotten is found again on restart.
    void removeExistingLogs(ChangelogIter begin, ChangelogIter end, bool remove_recovery_copies);

    /// Handles all changelogs with start index bigger than `remove_after_log_start_index`, the start index of the last file that the
    /// read used. These are files with no record at or after the start of the read, and files after a gap where the read stopped.
    /// An empty file is deleted, any other file (a torn record, zeros whose cut failed, records after the gap) is moved to `detached`
    /// for inspection. A file that stayed would be picked by `writeAt` (inside the range of the continued file) or reused by `rotate`.
    /// Startup keeps the recovery copies of the removed ranges until the writer appends, see
    /// `removeRetainedChangelogCopiesSupersededByWriter`.
    void removeAllLogsAfter(uint64_t remove_after_log_start_index);
    /// Remove all changelogs from disk with start index smaller than remove_before_log_start_index
    void removeAllLogFilesBefore(uint64_t remove_before_log_start_index);
    /// Remove all logs from disk
    void removeAllLogs(bool remove_recovery_copies);
    /// Init writer for existing log with some entries already written
    void initWriter(ChangelogFileDescriptionPtr description);

    /// Serial startup read: files streamed one by one, each record inserted via addEntryWithLocation.
    /// Fallback for compression, a single in-scope file, streams=0, or forced testing.
    void readChangelogAndInitWriterSerialLocked(uint64_t last_commited_log_index, uint64_t start_to_read_from, uint64_t reserved_logs_start)
        TSA_REQUIRES(writer_mutex);

    /// Parallel metadata read (all in-scope files concurrently) + serial stitch.
    void readChangelogAndInitWriterParallelLocked(
        uint64_t last_commited_log_index,
        uint64_t start_to_read_from,
        uint64_t reserved_logs_start,
        std::vector<ChangelogFileDescriptionPtr> in_scope_files) TSA_REQUIRES(writer_mutex);

    /// Outcome of reading the last in-scope changelog file, as needed by finalizeChangelogsAfterRead.
    /// A trimmed-down, header-visible stand-in for the serial/parallel readers' own (.cpp-local)
    /// per-file read result types.
    struct LastChangelogReadOutcome
    {
        uint64_t log_start_index = 0;
        uint64_t last_read_index = 0;
        bool error = false;
        bool compressed_log = false;
    };

    /// Cuts the file to `valid_end` bytes and makes the new size durable. Returns false, and leaves the file as it is,
    /// if the file is compressed or not on a local disk, or if anything fails.
    bool truncateZeroTail(ChangelogFileDescription & description, uint64_t valid_end);

    /// Shared tail of the serial and parallel startup reads: truncates the zero tails of the files, decides what to do
    /// with the on-disk log set based on what the read produced -- remove everything, continue writing into an
    /// incomplete last log, or start writing after a clean last log -- then makes sure every file (including the
    /// new writer's) lives on the correct disk.
    void finalizeChangelogsAfterRead(
        uint64_t last_commited_log_index,
        uint64_t remove_logs_before_index,
        std::optional<LastChangelogReadOutcome> last_log_read_outcome,
        bool last_log_is_not_complete) TSA_REQUIRES(writer_mutex);

    /// Thread for operations on changelog file, e.g. removing the file
    void backgroundChangelogOperationsThread();

    void modifyChangelogAsync(ChangelogFileOperationPtr changelog_operation);
    /// Queues asynchronous removal; returns the operation so callers can wait for completion.
    /// `registered` is set when `changelog` is a retained recovery copy of the range.
    ChangelogFileOperationPtr removeChangelogAsync(ChangelogFileDescriptionPtr changelog, ChangelogFileDescriptionPtr registered = nullptr);
    /// Queues removal of the registered changelog and all retained recovery copies for its range.
    std::vector<ChangelogFileOperationPtr> removeChangelogAndRecoveryCopiesAsync(
        uint64_t from_log_index, ChangelogFileDescriptionPtr changelog);
    /// Moves `description` to the latest log disk before appending to it, and retires every other copy
    /// of its range, including a move source that could not be removed. A recovery copy that startup
    /// retained at the destination of the move is detached before the move. Throws if a copy cannot
    /// be removed.
    void prepareChangelogForAppend(const ChangelogFileDescriptionPtr & description);
    /// Waits for removals of changelogs superseded by `writeAt` at `index`. Terminates if one failed:
    /// appending the rewrite while a superseded changelog may remain would make the changelog inconsistent.
    void waitSupersededChangelogRemovals(const std::vector<ChangelogFileOperationPtr> & removes, uint64_t index);
    /// Retires retained recovery copies synchronously: during startup cleanup, before `writeAt`
    /// rewrites the registered changelog of the range, and before the write thread appends to it. A rewritten changelog can be renamed by a later
    /// rotation, and a stale copy under the old name would compete with it on restart.
    /// The leftover source of a move is removed. A copy that startup inventoried is detached instead,
    /// see `detachChangelogFile`.
    void removeRetainedChangelogCopies(uint64_t from_log_index, ChangelogFileDescription & registered);
    /// Retires one recovery copy of the range of `registered`, whoever retires it (synchronously or in
    /// the background removal of a superseded or compacted range). The copy is skipped if it is the
    /// registered file itself. A file that Keeper wrote for the range, a leftover move source, is removed.
    /// A copy that startup inventoried is detached.
    void retireRetainedChangelogCopy(ChangelogFileDescription & copy, ChangelogFileDescription & registered);
    /// Moves a changelog file into the detached directory of its disk, where restart does not look for
    /// changelogs: a changelog that startup cleanup retires, or a recovery copy that startup inventoried.
    /// The contents of such a copy were never compared with the selected changelog, so it can hold
    /// entries that the selected one lacks, and is kept for manual recovery. Throws if the file stays
    /// at its path. If the rename succeeds but its synchronization fails, the description remembers it,
    /// and the next call only retries the synchronization.
    void detachChangelogFile(ChangelogFileDescription & copy);
    /// Makes the rename of a detached recovery copy durable and forgets that it was pending.
    static void synchronizeDetachedChangelogCopy(ChangelogFileDescription & copy);
    /// Detaches the recovery copy of the range that startup retained at `path` on `disk`, if any, and
    /// forgets it. Called before a move of the registered changelog of the range overwrites that
    /// location. Throws if the copy cannot be detached durably.
    void detachRetainedChangelogCopyAt(uint64_t from_log_index, const DiskPtr & disk, const std::string & path);
    /// Removes the retained recovery copies that the entries appended by the current writer supersede:
    /// those of its range and of every later range, and those of the ranges that startup detached,
    /// which are no longer registered in `existing_changelogs`. Called by the write thread before it
    /// appends. Throws if a copy cannot be removed.
    void removeRetainedChangelogCopiesSupersededByWriter();
    /// Whether a retained recovery copy of the range occupies `path` on `disk`. A move there would
    /// overwrite it, and it may be the only complete copy of the range: for example, when the
    /// selected copy has a torn tail.
    bool isOccupiedByRetainedCopy(uint64_t from_log_index, const DiskPtr & disk, const std::string & path) const;
    void moveChangelogAsync(ChangelogFileDescriptionPtr changelog, std::string new_path, DiskPtr new_disk);

    const String changelogs_detached_dir;
    const uint64_t rotate_interval;
    const bool compress_logs;
    const bool force_sync;
    const uint64_t startup_read_max_streams;
    const uint64_t startup_read_buffer_size;
    LoggerPtr log;

    mutable std::mutex writer_mutex;
    /// Current writer for changelog file
    std::unique_ptr<ChangelogWriter> current_writer;
    /// No live record at or after this index is on disk: set when the write thread fails to write an entry,
    /// cleared when one at or below it is written, raised past the compacted range by `compact`.
    std::optional<uint64_t> first_unwritten_index TSA_GUARDED_BY(writer_mutex);

    LogEntryStorage entry_storage;

    std::atomic<uint64_t> max_log_id{0};

    ConcurrentBoundedQueue<ChangelogFileOperationPtr> changelog_operation_queue{std::numeric_limits<size_t>::max()};
    std::unique_ptr<ThreadFromGlobalPool> background_changelog_operations_thread;

    struct AppendLog
    {
        uint64_t index{};
        nuraft::ptr<nuraft::log_entry> log_entry;
    };

    struct Flush
    {
        uint64_t index;
        std::shared_ptr<bool> failed;
        /// `durable_idx_epoch` when the flush was requested
        uint64_t epoch;
    };

    using WriteOperation = std::variant<AppendLog, Flush>;

    void writeThread();

    std::unique_ptr<ThreadFromGlobalPool> write_thread;
    ConcurrentBoundedQueue<WriteOperation> write_operations;

    /// Append log completion callback tries to acquire NuRaft's global lock
    /// Deadlock can occur if NuRaft waits for a append/flush to finish
    /// while the lock is taken
    /// For those reasons we call the completion callback in a different thread
    void appendCompletionThread();

    std::unique_ptr<ThreadFromGlobalPool> append_completion_thread;
    ConcurrentBoundedQueue<bool> append_completion_queue;

    // last_durable_index needs to be exposed through const getter so we make mutex mutable
    mutable std::mutex durable_idx_mutex;
    std::condition_variable durable_idx_cv;
    uint64_t last_durable_idx{0};
    /// Incremented where `writeAt` and `discardAllEntries` lower `last_durable_idx`: a flush requested before does not set it
    uint64_t durable_idx_epoch{0};

    nuraft::wptr<nuraft::raft_server> raft_server;

    KeeperContextPtr keeper_context;

    const FlushSettings flush_settings;

    bool initialized = false;

    /// Test-only: forces readChangelogAndInitWriter onto the serial path regardless of compression.
    bool force_serial_startup_read_for_test = false;
};

}
