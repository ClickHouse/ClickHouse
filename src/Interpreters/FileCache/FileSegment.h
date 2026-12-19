#pragma once

#include <algorithm>
#include <condition_variable>
#include <optional>
#include <boost/noncopyable.hpp>
#include <Interpreters/FileCache/FileCacheKey.h>
#include <Interpreters/FileCache/Guards.h>

#include <IO/WriteBufferFromFile.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>
#include <IO/OpenedFileCache.h>
#include <base/getThreadId.h>
#include <base/scope_guard.h>
#include <Common/Scheduler/ResourceLink.h>
#include <Interpreters/FileCache/IFileCachePriority.h>
#include <Interpreters/FileCache/FileSegmentInfo.h>
#include <Interpreters/FileCache/FileCache_fwd_internal.h>
#include <Interpreters/FileCache/FileCacheSegmentSizes.h>


namespace Poco { class Logger; }

namespace DB
{

class ReadBufferFromFileBase;
struct FileCacheReserveStat;
class FileSegmentEfficiency;

/// Whether an `errno` value means that the filesystem has no room for the data: it is full, or a quota is used up.
bool isNoSpaceLeftOnDevice(int err);

/// Reserve-ahead state of one reader/writer: the first reservation is exact, then the reserve-ahead
/// doubles up to `max_reserve_granularity` (the cache's `reserve_granularity`). Reset on a failed reservation.
struct FileCacheReserveAhead
{
    /// Returns the size to reserve, at least `size_to_reserve`, and grows the reserve-ahead.
    /// `segment_reserve_limit` is the room left in the segment, capped by the end of the read if known.
    size_t getReserveSize(size_t size_to_reserve, size_t segment_reserve_limit, size_t max_reserve_granularity)
    {
        const size_t result = std::max(size_to_reserve, std::min({granularity, max_reserve_granularity, segment_reserve_limit}));
        granularity = std::min(max_reserve_granularity, std::max(granularity, size_to_reserve) * 2);
        return result;
    }

    void reset() { granularity = 0; }

    size_t granularity = 0;
};


struct CreateFileSegmentSettings
{
    FileSegmentKind kind = FileSegmentKind::Regular;
    bool unbounded = false;
    /// Removed at its last release, unless it was written outside the temporary-cache mode or had a hit (`increasePriority`).
    bool temporary = false;

    CreateFileSegmentSettings() = default;

    explicit CreateFileSegmentSettings(FileSegmentKind kind_)
        : kind(kind_), unbounded(kind == FileSegmentKind::Ephemeral) {}
};

class FileSegment : private boost::noncopyable
{
friend struct LockedKey;
friend class FileCache; /// Because of reserved_size in tryReserve().

public:
    using Key = FileCacheKey;
    using RemoteFileReaderPtr = std::shared_ptr<ReadBufferFromFileBase>;
    using LocalCacheWriterPtr = std::shared_ptr<WriteBufferFromFile>;
    using Downloader = std::string;
    using DownloaderId = std::string;
    using Priority = IFileCachePriority;
    using State = FileSegmentState;
    using Info = FileSegmentInfo;
    using QueueEntryType = IFileCachePriority::QueueEntryType;
    using KeyType = FileSegmentKeyType;

    FileSegment(
        const Key & key_,
        size_t offset_,
        size_t size_,
        State download_state_,
        const CreateFileSegmentSettings & create_settings = {},
        bool background_download_enabled_ = false,
        FileCache * cache_ = nullptr,
        std::weak_ptr<KeyMetadata> key_metadata_ = std::weak_ptr<KeyMetadata>(),
        Priority::IteratorPtr queue_iterator_ = nullptr,
        bool size_in_filename_ = false);

    ~FileSegment();

    State state() const;

    static String stateToString(FileSegment::State state);

    /// Represents an interval [left, right] including both boundaries.
    struct Range
    {
        size_t left;
        size_t right;

        Range(size_t left_, size_t right_);

        bool operator==(const Range & other) const { return left == other.left && right == other.right; }

        bool operator<(const Range & other) const { return right < other.left; }

        [[nodiscard]] size_t size() const { return right - left + 1; }

        [[nodiscard]] bool contains(size_t point) const { return left <= point && point <= right; }

        [[nodiscard]] bool contains(const Range & other) const { return contains(other.left) && contains(other.right); }

        [[nodiscard]] String toString() const { return fmt::format("[{}, {}]", std::to_string(left), std::to_string(right)); }
    };

    static String getCallerId();

    String getInfoForLog() const;

    /**
     * ========== Methods to get file segment's constant state ==================
     */

    const Range & range() const { return segment_range; }

    const Key & key() const { return file_key; }

    size_t offset() const { return range().left; }

    FileSegmentKind getKind() const { return segment_kind; }

    bool isUnbound() const { return is_unbound; }

    /// See `CreateFileSegmentSettings::temporary`.
    bool isTemporary() const { return is_temporary.load(std::memory_order_relaxed); }

    /// Whether the segment's file on disk currently has its size encoded in the name
    /// (`<offset>_<size>`). True once a regular segment is fully downloaded (or was loaded
    /// from such a file on startup); false while still downloading or for legacy files.
    bool hasSizeInFileName() const { return size_in_filename; }

    String getPath() const;

    int getFlagsForLocalRead() const { return O_RDONLY | O_CLOEXEC; }

    /**
     * ========== Methods for _any_ file segment's owner ========================
     */

    /// When the caller is elected, the remote reader is switched to `io_scheduling` (the caller's links).
    String getOrSetDownloader(const IOSchedulingSettings & io_scheduling = {});

    bool isDownloader() const;

    DownloaderId getDownloader() const;

    State wait(size_t offset, size_t timeout_ms);

    bool isDownloaded() const;

    time_t getFinishedDownloadTime() const;

    size_t getHitsCount() const { return hits_count; }

    size_t getCurrentWriteOffset() const;

    size_t getDownloadedSize() const;

    size_t getReservedSize() const;

    /// Returns the size as it is accounted for in the priority queue and cache state.
    /// When `use_real_disk_size` is enabled for the cache, this is aligned to the filesystem
    /// block size; otherwise it equals the reserved size.
    size_t getDiskAccountedSize() const;

    /// Computes how many bytes the priority queue accounting changes when `raw_delta` extra
    /// bytes are reserved on top of the current reserved size. Equals `raw_delta` for caches
    /// without `use_real_disk_size`; otherwise it is the difference between aligned sizes.
    size_t computeDiskAccountedDelta(size_t raw_delta) const;

    /// Now detached status can be used in the following cases:
    /// 1. there is only 1 remaining file segment holder
    ///    && it does not need this segment anymore
    ///    && this file segment was in cache and needs to be removed
    /// 2. in read_from_cache_if_exists_otherwise_bypass_cache case to create NOOP file segments.
    /// 3. removeIfExists - method which removes file segments from cache even though
    ///    it might be used at the moment.

    /// If file segment is detached it means the following:
    /// 1. It is not present in FileCache, e.g. will not be visible to any cache user apart from
    /// those who acquired shared pointer to this file segment before it was detached.
    /// 2. Detached file segment can still be hold by some cache users, but it's state became
    /// immutable at the point it was detached, any non-const / stateful method will throw an
    /// exception.
    void detach(const FileSegmentGuard::Lock &, const LockedKey &);

    static FileSegmentInfo getInfo(const FileSegmentPtr & file_segment);

    bool isDetached() const;

    /// File segment has a completed state, if this state is final and
    /// is not going to be changed. Completed states: DOWNALODED, DETACHED.
    bool isCompleted(bool sync = false) const;

    void increasePriority();

    /// Marks `[offset, offset + size)` as served from the cache. Lock-free; the caller must hold this file segment.
    /// The cache counters take the read when a holder releases the file segment (see `complete`).
    void markRead(size_t offset, size_t size);

    bool wasServedFromCache() const { return efficiency.get() != nullptr; }

    /**
     * ========== Methods used by `cache` ========================
     */

    FileSegmentGuard::Lock lock() const;

    Priority::IteratorPtr getQueueIterator() const;

    void setQueueIterator(Priority::IteratorPtr iterator);

    void markDelayedRemovalAndResetQueueIterator();

    /// Restore a queue iterator after dynamic-resize eviction failed.
    /// The segment must have been marked by `markDelayedRemovalAndResetQueueIterator`.
    void restoreQueueIteratorAfterDelayedRemoval(Priority::IteratorPtr iterator);

    KeyMetadataPtr tryGetKeyMetadata() const;

    KeyMetadataPtr getKeyMetadata() const;

    bool assertCorrectness() const;

    size_t getSizeForBackgroundDownload() const;

    /**
     * ========== Methods that must do cv.notify() ==================
     */

    static void complete(
        FileSegmentPtr && file_segment,
        bool allow_background_download,
        bool force_shrink_to_downloaded_size,
        const IOSchedulingSettings & holder_io_scheduling = {});

    void completePartAndResetDownloader();

    /// Wake the `wait`ers after the downloader moves the write offset forward. Keep the downloader role
    /// and the state unchanged. Example waiter: a reader that streams a partially-downloaded prefix.
    void notifyDownloadProgress();

    void resetDownloader();

    /**
     * ========== Methods for _only_ file segment's `downloader` ==================
     */

    /// Try to reserve `size` bytes on top of getDownloadedSize(). Reserves ahead if `reserve_ahead` is
    /// set, but not past `reserve_hint` bytes from the current download offset.
    bool reserve(
        size_t size_to_reserve,
        size_t lock_wait_timeout_milliseconds,
        std::string & failure_reason,
        FileCacheReserveStat * reserve_stat = nullptr,
        std::optional<size_t> reserve_hint = std::nullopt,
        FileCacheReserveAhead * reserve_ahead = nullptr);

    /// Write data into reserved space.
    /// Clears the temporary mark, unless `keep_temporary`.
    void write(char * from, size_t size, size_t offset_in_file, bool keep_temporary = false);

    // Invariant: if state() != DOWNLOADING and remote file reader is present, the reader's
    // available() == 0, and getFileOffsetOfBufferEnd() == our getCurrentWriteOffset().
    //
    // The reader typically requires its internal_buffer to be assigned from the outside before
    // calling next().
    RemoteFileReaderPtr getRemoteFileReader();
    LocalCacheWriterPtr getLocalCacheWriter();

    /// Finalize and destroy the local cache writer, closing its file descriptor, while keeping the
    /// downloaded data and the state of the segment. A later `write` opens the file again.
    /// For a segment that stays `PARTIALLY_DOWNLOADED` while it is held (an `Ephemeral` one is
    /// unbounded), `complete` does not run, so otherwise the descriptor stays open until then.
    void releaseLocalCacheWriter();

    RemoteFileReaderPtr extractRemoteFileReader(const IOSchedulingSettings & io_scheduling = {});

    void resetRemoteFileReader();

    void setRemoteFileReader(RemoteFileReaderPtr remote_file_reader_);

    void setDownloadFailed();

    /// Mark that no more data will be written to this segment (e.g. the remote object turned out
    /// to be smaller than expected), without treating it as a failure.
    /// The segment will be shrunk to the actually downloaded size during completion.
    void setDownloadFinishedWithoutContinuation();

    bool isBackgroundDownloadEnabled() const { return background_download_enabled; }

private:
    struct DownloadState;

    String getDownloaderUnlocked(const FileSegmentGuard::Lock &) const;
    DownloadState & getOrCreateDownloadDataUnlocked(const FileSegmentGuard::Lock &);
    void resetDownloadDataUnlocked(const FileSegmentGuard::Lock &);

    /// The only way to change `reserved_size` after construction. The cache counters take the change at the next
    /// `accountReservedSize`.
    void addReservedSize(Int64 delta);
    /// Counts the change of `reserved_size` since the last call in `FileCacheSegmentSizes` and the efficiency counters.
    void accountReservedSize(const FileSegmentGuard::Lock &);
    /// Counts the reads that the efficiency counters do not have yet, after `accountReservedSize`.
    void accountReads(const FileSegmentGuard::Lock &);
    /// `accountReads` at the release of a holder. Takes the lock only if there are reads to count.
    void accountReadsAtRelease();

    void onLoadedIntoCache();
    /// Only the last holder removes a file segment, so nothing counts it after this.
    void onRemovedFromCache(const FileSegmentGuard::Lock &);
    /// Moves the file segment to the size class of its new range.
    void onRangeShrunk(size_t old_range_size, const FileSegmentGuard::Lock &);
    /// Also counts the reads that no holder released yet.
    std::optional<FileSegmentEfficiencyInfo> getEfficiencyInfo(const FileSegmentGuard::Lock &);

    /// In release builds returns a single shared logger; in debug builds a per-segment one.
    const LoggerPtr & getLog() const;
    bool isDownloaderUnlocked(const FileSegmentGuard::Lock & segment_lock) const;
    void resetDownloaderUnlocked(const FileSegmentGuard::Lock &);
    /// Takes the downloader role of a `PARTIALLY_DOWNLOADED` segment that has no downloader.
    /// Returns a guard which resets the role, or an empty guard if the role is not taken.
    /// Only the downloader reserves space, so no reservation runs while the guard holds the role.
    scope_guard tryTakeDownloaderOfPartiallyDownloaded();
    size_t getSizeForBackgroundDownloadUnlocked(const FileSegmentGuard::Lock &) const;

    void setDownloadState(State state, const FileSegmentGuard::Lock &);
    void resetDownloadingStateUnlocked(const FileSegmentGuard::Lock &);
    void setDetachedState(const FileSegmentGuard::Lock &);

    String getInfoForLogUnlocked(const FileSegmentGuard::Lock &) const;

    void setDownloadedUnlocked(const FileSegmentGuard::Lock &);
    void setDownloadFailedUnlocked(const FileSegmentGuard::Lock &);

    /// Rename a fully downloaded regular segment's file from `<offset>` to `<offset>_<size>`,
    /// so that startup metadata loading can read the size from the name instead of `stat`-ing
    /// each file. No-op for ephemeral segments or if the size is already encoded.
    void renameToIncludeSizeInNameUnlocked(const FileSegmentGuard::Lock &);
    void shrinkFileSegmentToDownloadedSize(const LockedKey &, const FileSegmentGuard::Lock &, bool force_shrink_to_downloaded_size);

    void assertNotDetached() const;
    void assertNotDetachedUnlocked(const FileSegmentGuard::Lock &) const;
    void assertIsDownloaderUnlocked(const std::string & operation, const FileSegmentGuard::Lock &) const;
    bool assertCorrectnessUnlocked(const FileSegmentGuard::Lock &) const;

    LockedKeyPtr lockKeyMetadata(bool assert_exists = true) const;

    String tryGetPath() const;

    void complete(
        const LockedKeyPtr & locked_key,
        bool allow_background_download,
        bool force_shrink_to_downloaded_size,
        const IOSchedulingSettings & holder_io_scheduling);

    /// The only writer of `DownloadState::reader_io_scheduling`; switches the reader to the new links.
    static void setReaderIOSchedulingUnlocked(DownloadState & download, const IOSchedulingSettings & io_scheduling);

    const Key file_key;
    Range segment_range;
    const FileSegmentKind segment_kind;
    /// Size of the segment is not known until it is downloaded and
    /// can be bigger than max_file_segment_size.
    /// is_unbound == true for temporary data in cache.
    const bool is_unbound;
    const bool background_download_enabled;
    /// See `CreateFileSegmentSettings::temporary`.
    std::atomic<bool> is_temporary;

    /// Whether the on-disk file is named `<offset>_<size>` (size encoded) rather than `<offset>`.
    /// Only ever transitions false -> true, under `segment_guard`, when the segment becomes
    /// fully downloaded; reads in `getPath` are lock-free and safe because of this.
    std::atomic<bool> size_in_filename;

    std::atomic<State> download_state;
    time_t download_finished_time = 0;

    /// downloaded_size should always be less or equal to reserved_size
    std::atomic<size_t> downloaded_size = 0;
    std::atomic<size_t> reserved_size = 0;

    /// State needed only while a segment is being downloaded. Created lazily when a downloader
    /// is assigned and freed once the segment reaches a terminal state (DOWNLOADED/DETACHED),
    /// so an already-cached file segment (the common case) does not pay for it.
    /// Created/reset under `segment_guard`.
    struct DownloadState
    {
        ~DownloadState();

        DownloaderId downloader_id; /// The one who prepares the download.
        RemoteFileReaderPtr remote_file_reader;
        /// The links `remote_file_reader` carries: empty, or those of a holder that has not finished `complete`.
        IOSchedulingSettings reader_io_scheduling;
        LocalCacheWriterPtr cache_writer;
        /// Only used for an assertion in assertCorrectnessUnlocked() in debug/sanitizer builds.
        mutable std::mutex write_mutex;
    };
    std::unique_ptr<DownloadState> download_data;

    mutable FileSegmentGuard segment_guard;
    std::weak_ptr<KeyMetadata> key_metadata;
    mutable Priority::IteratorPtr queue_iterator; /// Iterator is put here on first reservation attempt, if successful.
    FileCache * cache;
    std::condition_variable cv;
    /// Dedups concurrent increasePriority() calls; a pure try-lock, so an atomic flag is enough.
    std::atomic_flag increasing_priority;
    /// Guarded by `segment_guard`: whether the file segment is counted in `FileCacheSegmentSizes`, its size class
    /// there, and the `reserved_size` that it and the efficiency counters hold. `reserved_size` changes without the
    /// lock, so `accountReservedSize` counts the difference. The small fields fill the padding after `increasing_priority`.
    bool counted_in_segment_sizes = false;
    FileCacheSegmentSizes::Class size_class;
    size_t reserved_size_accounted = 0;

#ifdef DEBUG_OR_SANITIZER_BUILD
    /// Per-segment logger with a unique name; only in debug/sanitizer builds.
    /// In release all segments share one logger (see getLog()), so it is not stored per segment.
    LoggerPtr log;
#endif

    std::atomic<size_t> hits_count = 0; /// cache hits.

    /// Owns the `FileSegmentEfficiency` of the file segment, which the first cache hit creates without a lock.
    class EfficiencyOwner : private boost::noncopyable
    {
    public:
        ~EfficiencyOwner();
        FileSegmentEfficiency * get() const { return efficiency.load(std::memory_order_acquire); }
        FileSegmentEfficiency & getOrCreate(size_t range_size);

    private:
        std::atomic<FileSegmentEfficiency *> efficiency = nullptr;
    };
    /// Readers mark their reads in it without a lock; the rest of it is guarded by `segment_guard`.
    EfficiencyOwner efficiency;

    /// Guarded by `segment_guard`. Set while dynamic-resize eviction is pending.
    bool on_delayed_removal = false;
};


struct FileSegmentsHolder final : private boost::noncopyable
{
    FileSegmentsHolder() = default;

    explicit FileSegmentsHolder(FileSegments && file_segments_);

    ~FileSegmentsHolder();

    [[nodiscard]] bool empty() const { return file_segments.empty(); }

    [[nodiscard]] size_t size() const { return file_segments.size(); }

    [[nodiscard]] String toString(bool with_state = false) const;

    void completeAndPopFront(bool allow_background_download, bool force_shrink_to_downloaded_size) { completeAndPopFrontImpl(allow_background_download, force_shrink_to_downloaded_size); }

    FileSegment & front() { return *file_segments.front(); }
    [[nodiscard]] const FileSegment & front() const { return *file_segments.front(); }

    FileSegment & back() { return *file_segments.back(); }
    [[nodiscard]] const FileSegment & back() const { return *file_segments.back(); }

    FileSegment & add(FileSegmentPtr && file_segment);

    FileSegments::iterator begin() { return file_segments.begin(); }
    FileSegments::iterator end() { return file_segments.end(); }

    [[nodiscard]] FileSegments::const_iterator begin() const { return file_segments.begin(); }
    [[nodiscard]] FileSegments::const_iterator end() const { return file_segments.end(); }
    [[nodiscard]] FileSegmentPtr getSingleFileSegment() const;

    void reset();

    /// Move the first segment into its own new holder and return it, leaving the rest in this one.
    /// The hold gauge is unchanged (ownership transfers); the returned holder completes its segment
    /// on destruction. Used by the ReaderExecutor cache to hand one segment to each reader/writer.
    std::shared_ptr<FileSegmentsHolder> popHolder();

    void setIOSchedulingSettings(const IOSchedulingSettings & io_scheduling_) { io_scheduling = io_scheduling_; }

private:
    FileSegments file_segments{};
    /// The links of the reads done through these segments, passed to `FileSegment::complete`.
    IOSchedulingSettings io_scheduling;

    FileSegments::iterator completeAndPopFrontImpl(bool allow_background_download, bool force_shrink_to_downloaded_size);
};

using FileSegmentsHolderPtr = std::unique_ptr<FileSegmentsHolder>;
using FileSegmentsHolderSharedPtr = std::shared_ptr<FileSegmentsHolder>;

String toString(const FileSegments & file_segments, bool with_state = false);

}
