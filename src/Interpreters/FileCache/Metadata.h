#pragma once


#include <boost/noncopyable.hpp>
#include <base/isSharedPtrUnique.h>
#include <Interpreters/FileCache/Guards.h>
#include <Interpreters/FileCache/IFileCachePriority.h>
#include <Interpreters/FileCache/FileCacheKey.h>
#include <Interpreters/FileCache/FileSegment.h>
#include <Interpreters/FileCache/FileCache_fwd_internal.h>
#include <Interpreters/FileCache/ShardedMap.h>
#include <Common/SharedMutex.h>
#include <Common/ThreadPool_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <functional>

#include <map>
#include <memory>
#include <optional>

namespace DB
{

class CleanupQueue;
struct CleanupTask;
using CleanupQueuePtr = std::shared_ptr<CleanupQueue>;
class DownloadQueue;
using DownloadQueuePtr = std::shared_ptr<DownloadQueue>;

using FileSegmentsHolderPtr = std::unique_ptr<FileSegmentsHolder>;
class CacheMetadata;

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

struct FileSegmentMetadata : private boost::noncopyable
{
    using Priority = IFileCachePriority;

    explicit FileSegmentMetadata(FileSegmentPtr && file_segment_);

    [[nodiscard]] bool releasable() const { return isSharedPtrUnique(file_segment); }

    [[nodiscard]] size_t size() const;

    [[nodiscard]] bool isEvictingOrRemoved(const LockedKey & lock) const { return isRemoved(lock) || isEvicting(lock); }

    /// Whether queue entry is removed/evicted.
    [[nodiscard]] bool isRemoved(const LockedKey &) const { return removed; }

    /// Whether queue entry is in evicting state.
    [[nodiscard]] bool isEvicting(const LockedKey &) const
    {
        auto iterator = getQueueIterator();
        if (!iterator)
            return false;
        const auto entry_state = iterator->getEntry()->getState();
        return entry_state == Priority::Entry::State::Evicting;
    }

    void setRemovedFlag(const LockedKey &, bool value = true)
    {
        removed = value;
        chassert(!getQueueIterator());
    }

    void setEvictingFlag(const LockedKey & lock) const
    {
        auto iterator = getQueueIterator();
        if (!iterator)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Iterator is not set");
        iterator->getEntry()->setEvictingFlag(lock);
    }

    void resetEvictingFlag() const
    {
        auto iterator = getQueueIterator();
        if (!iterator)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Iterator is not set");

        const auto & entry = iterator->getEntry();
        chassert(size() == entry->size);
        entry->resetFlag(Priority::Entry::State::Evicting);
    }

    [[nodiscard]] Priority::IteratorPtr getQueueIterator() const { return file_segment->getQueueIterator(); }

    FileSegmentPtr file_segment;

private:
    /// If removed=true, then iterator is invalid.
    bool removed = false;
};

using FileSegmentMetadataPtr = std::shared_ptr<FileSegmentMetadata>;


struct KeyMetadata : private std::map<size_t, FileSegmentMetadataPtr>,
                     private boost::noncopyable,
                     public std::enable_shared_from_this<KeyMetadata>
{
    friend class CacheMetadata;
    friend struct LockedKey;

    using Key = FileCacheKey;
    using iterator = iterator;
    using OriginInfo = FileCacheOriginInfo;
    using OriginInfoPtr = std::shared_ptr<const OriginInfo>;
    using UserID = OriginInfo::UserID;

    KeyMetadata(
        const Key & key_,
        OriginInfoPtr origin_,
        const CacheMetadata * cache_metadata_,
        bool created_base_directory_ = false);

    enum class KeyState : uint8_t
    {
        ACTIVE,
        QUEUED_FOR_REMOVAL,
        REMOVED,
    };

    const Key key;
    /// Shared across all keys with the same origin, since OriginInfo is immutable
    /// and distinct origins are very few. See CacheMetadata::getOrCreateSharedOrigin.
    const OriginInfoPtr origin;

    LockedKeyPtr lock();

    /// Will only fail if key is not in ACTIVE state, e.g. QUEUED_FOR_REMOVAL or REMOVED.
    LockedKeyPtr tryLock();

    /// Never waits for the key mutex: sets `key_mutex_is_taken` and returns nullptr if another thread holds it.
    /// Also returns nullptr if the key is not in ACTIVE state.
    LockedKeyPtr tryLockNoWait(bool & key_mutex_is_taken);

    [[nodiscard]] std::error_code createBaseDirectory();

    std::string getPath() const;

    std::string getFileSegmentPath(const FileSegment & file_segment) const;

    /// Build the path for a segment file directly from its components.
    /// When `size` is set, the size is encoded into the file name (`<offset>_<size>`),
    /// which lets startup metadata loading avoid a `stat` per file.
    std::string getFileSegmentPath(size_t offset, FileSegmentKind segment_kind, std::optional<size_t> size) const;

    /// Deletes the file and drops its `OpenedFileCache` entries. Does not throw: a failure is logged.
    void removeFileOfFileSegment(const FileSegment & file_segment, bool can_be_broken) const;

    bool checkAccess(const UserID & user_id_) const;

    void assertAccess(const UserID & user_id_) const;

    /// This method is used for loadMetadata() on server startup,
    /// where we know there is no concurrency on Key and we do not want therefore taking a KeyGuard::Lock,
    /// therefore we use this Unlocked version. This method should not be used anywhere else.
    template< class... Args >
    auto emplaceUnlocked(Args &&... args) { return emplace(std::forward<Args>(args)...); }
    size_t sizeUnlocked() const { return size(); }

    size_t alignFileSize(size_t file_size) const;
    bool useRealDiskSize() const;

    KeyState getState();

private:
    const CacheMetadata * cache_metadata;

    KeyState key_state = KeyState::ACTIVE;
    KeyGuard guard;

    std::atomic<bool> created_base_directory = false;

    LockedKeyPtr lockNoStateCheck();
    LoggerPtr logger() const;
    bool addToDownloadQueue(FileSegmentPtr file_segment);
    void addToCleanupQueue();
};

using KeyMetadataPtr = std::shared_ptr<KeyMetadata>;


class CacheMetadata : private boost::noncopyable
{
    friend struct KeyMetadata;

public:
    using Key = FileCacheKey;
    using LockedKeyFunc = std::function<void(LockedKey &)>;
    using OriginInfo = FileCacheOriginInfo;
    using UserID = OriginInfo::UserID;

    explicit CacheMetadata(
        const std::string & path_,
        size_t background_download_queue_size_limit_,
        size_t background_download_threads_,
        bool write_cache_per_user_directory_,
        bool use_real_disk_size_,
        size_t background_cleanup_threads_,
        size_t background_cleanup_elements_per_thread_);

    virtual ~CacheMetadata();

    /// Starts the permanent background threads. The cleanup thread does not remove keys until `startCleanup`
    /// is called, because the metadata may still be loading.
    void startup();

    /// Lets the cleanup thread started by `startup` remove the keys submitted for removal. Called when the
    /// metadata is loaded.
    void startCleanup();

    /// Stop and join the permanent background threads started by `startup`, keeping the
    /// queues usable, so that a retried `startup` (the caller of `FileCache::initialize`
    /// may retry it after an exception) starts from a clean state instead of replacing
    /// still-joinable threads, which would abort the process.
    void stopThreads();

    bool isEmpty() const;

    const String & getBaseDirectory() const { return path; }

    String getKeyPath(const Key & key, const OriginInfo & origin) const;

    String getFileSegmentPath(
        const Key & key,
        size_t offset,
        FileSegmentKind segment_kind,
        const OriginInfo & origin,
        std::optional<size_t> size = std::nullopt) const;

    /// Holds the lock of a key during the whole call of `func` for it, but not the metadata bucket lock.
    /// To read all file segments without blocking their users, use `getIterator`.
    void forEachLockedKey(LockedKeyFunc && func, const UserID & user_id);

    class Iterator;
    using IteratorPtr = std::unique_ptr<Iterator>;
    IteratorPtr getIterator(const UserID & user_id);

    enum class KeyNotFoundPolicy : uint8_t
    {
        THROW,
        THROW_LOGICAL,
        CREATE_EMPTY,
        RETURN_NULL,
    };

    KeyMetadataPtr getKeyMetadata(
        const Key & key,
        KeyNotFoundPolicy key_not_found_policy,
        const OriginInfo & origin,
        bool is_initial_load = false);

    LockedKeyPtr lockKeyMetadata(
        const Key & key,
        KeyNotFoundPolicy key_not_found_policy,
        const OriginInfo & origin,
        bool is_initial_load = false);

    void removeKey(const Key & key, bool if_exists, const UserID & user_id);

    /// Hands a key directory that the initial load found empty to the cleanup thread.
    void addEmptyKeyDirectoryFromStartup(const std::string & key_prefix_directory, const Key & key);
    /// Forgets the directories handed over by an initial load which failed.
    void dropEmptyKeyDirectoriesFromStartup();

    /// Returns true if the client was fully purged; false if any key kept
    /// non-releasable (held) segments and survived — retry on a later sweep.
    /// If `pool` is given, metadata buckets are processed in parallel on it
    /// (the calling thread participates as well).
    bool removeAllKeys(const UserID & user_id, ThreadPool * pool = nullptr);

    /// Removes file segments whose files are missing or have an unexpected size, and returns them.
    std::vector<FileSegmentInfo> sync();

    void shutdown();

    bool setBackgroundDownloadThreads(size_t threads_num);
    size_t getBackgroundDownloadThreads() const { return download_threads.size(); }

    bool setBackgroundDownloadQueueSizeLimit(size_t size);

    bool isBackgroundDownloadEnabled();

    size_t alignFileSize(size_t file_size) const;

    bool useRealDiskSize() const;

    void fillStatVFS();

    void setClientAccessCallback(std::function<void(const UserID &)> callback) { on_client_access = std::move(callback); }

private:
    static constexpr size_t buckets_num = 1024;

    const std::string path;
    const CleanupQueuePtr cleanup_queue;
    const DownloadQueuePtr download_queue;
    const bool write_cache_per_user_directory;
    /// Filesystem block size of `path` populated by `fillStatVFS` at startup.
    /// Used to align file sizes when `use_real_disk_size` is enabled.
    std::atomic<size_t> fs_block_size{0};
    const bool use_real_disk_size;
    std::function<void(const UserID &)> on_client_access;

    LoggerPtr log;
    mutable SharedMutex key_prefix_directory_mutex;

    using OriginInfoPtr = KeyMetadata::OriginInfoPtr;

    struct MetadataBucket : public std::unordered_map<FileCacheKey, KeyMetadataPtr>
    {
        CacheMetadataGuard::Lock lock() const;

        /// The keys which `user_id` can access, copied so that the caller handles them without the bucket lock.
        /// A returned key may be removed in the meantime, so check its state after locking it.
        VectorWithMemoryTracking<KeyMetadataPtr> getAccessibleKeys(const UserID & user_id) const;

    private:
        mutable CacheMetadataGuard guard;
    };
    using MetadataBuckets = std::vector<MetadataBucket>;
    MetadataBuckets metadata_buckets{buckets_num};

    /// Return a deduplicated immutable origin, shared by all keys with the same OriginPoolKey.
    /// The pool is sharded by a hash of the origin's identity (i.e. by client), not by the
    /// cache key, so each distinct origin is stored exactly once instead of being duplicated
    /// across the (much more numerous) key buckets.
    OriginInfoPtr getOrCreateSharedOrigin(const OriginInfo & origin);

    /// Drop every shared origin owned by this client from the dedup pool. Called once all of the
    /// client's keys are removed (see removeAllKeys), so the pool does not leak entries for clients
    /// that come and go, in particular under idle-client TTL eviction.
    void removeSharedOrigins(const UserID & user_id);

    mutable FileCacheUtils::ShardedMap<OriginPoolKey, OriginInfoPtr> origins;

    struct DownloadThread
    {
        std::unique_ptr<ThreadFromGlobalPool> thread;
        bool stop_flag{false};
    };

    std::atomic<size_t> download_threads_num;
    std::vector<std::shared_ptr<DownloadThread>> download_threads;
    const size_t max_cleanup_threads;
    const size_t cleanup_elements_per_thread;
    std::unique_ptr<ThreadFromGlobalPool> cleanup_thread;

    static String getFileNameForFileSegment(size_t offset, FileSegmentKind segment_kind, std::optional<size_t> size = std::nullopt);

    /// Visits the file segments of one key in batches, so that the key lock can be released in between.
    class FileSegmentsVisitor
    {
    public:
        /// Calls `func` for each file segment of the next batch. `func` may remove its file segment.
        template <typename Func>
        void visitNextBatch(LockedKey & locked_key, Func && func);

        [[nodiscard]] bool isFinished() const { return !next_offset.has_value(); }

    private:
        static constexpr size_t max_batch_size = 100;
        /// Empty when no file segments are left.
        std::optional<size_t> next_offset = 0;
    };

    MetadataBucket & getMetadataBucket(const Key & key);
    void downloadImpl(FileSegment & file_segment, std::optional<Memory<>> & memory) const;

    /// Removes the file segments which are not in use, and the key if none is left.
    /// Returns false if some file segments are left.
    bool tryRemoveKey(const KeyMetadataPtr & key_metadata);
    /// Same, but an emptied key is only marked for removal: the caller must remove it.
    bool removeReleasableFileSegments(const KeyMetadataPtr & key_metadata);

    /// Deletes the key directory without the metadata bucket lock, which is taken only to erase the key.
    void removeKeyIfQueuedForRemoval(const KeyMetadataPtr & key_metadata);
    void removeKeyDirectory(LockedKey & locked_key);

    void removeBrokenFileSegments(const KeyMetadataPtr & key_metadata, std::vector<FileSegmentInfo> & broken);

    /// Does nothing when the key exists again: the directory then belongs to that key.
    void removeEmptyKeyDirectoryFromStartup(const std::string & key_prefix_directory, const Key & key);

    void downloadThreadFunc(const bool & stop_flag);

    /// Removes emptied keys from metadata and their directories from disk, with the files which metadata
    /// does not know, and the empty key directories which the initial load found. `removeKey` and
    /// `removeAllKeys` remove a key at once unless a file segment is held or is being evicted.
    void cleanupThreadFunc();
    /// Runs cleanup tasks until none is left; started by `cleanupThreadFunc` when they pile up.
    void runCleanupUntilEmpty();
    void runCleanupTask(const CleanupTask & task);
};

/// Walks the infos of file segments. They are copied in batches, so no lock is held between or during the calls of `func`.
class CacheMetadata::Iterator
{
public:
    Iterator(const UserID & user_id_, const MetadataBuckets & metadata_buckets_);

    using OnFileSegmentFunc = std::function<void(const FileSegmentInfo &)>;
    /// Calls `func` for the next file segments, all of one key. Returns false when no file segments are left.
    bool nextBatch(const OnFileSegmentFunc & func);

private:
    void readBatchOfNextKey();

    const UserID user_id;
    const MetadataBuckets & metadata_buckets;
    size_t next_bucket = 0;

    /// Keys of the last read bucket, and the position to continue from.
    VectorWithMemoryTracking<KeyMetadataPtr> keys;
    size_t next_key = 0;
    FileSegmentsVisitor visitor;

    VectorWithMemoryTracking<FileSegmentInfo> batch;
};

/**
 * `LockedKey` is an object which makes sure that as long as it exists the following is true:
 * 1. the key cannot be removed from cache
 *    (Why: this LockedKey locks key metadata mutex in ctor, unlocks it in dtor, and so
 *    when key is going to be deleted, key mutex is also locked.
 *    Why it cannot be the other way round? E.g. that ctor of LockedKey locks the key
 *    right after it was deleted? This case it taken into consideration in createLockedKey())
 * 2. the key cannot be modified, e.g. new offsets cannot be added to key; already existing
 *    offsets cannot be deleted from the key
 * And also provides some methods which allow the owner of this LockedKey object to do such
 * modification of the key (adding/deleting offsets) and deleting the key from cache.
 */
struct LockedKey : private boost::noncopyable
{
    using Key = FileCacheKey;

    explicit LockedKey(std::shared_ptr<KeyMetadata> key_metadata_);

    /// Takes over an already acquired lock of the key mutex.
    LockedKey(std::shared_ptr<KeyMetadata> key_metadata_, KeyGuard::Lock && lock_);

    ~LockedKey();

    [[nodiscard]] const Key & getKey() const { return key_metadata->key; }

    [[nodiscard]] auto begin() const { return key_metadata->begin(); }
    [[nodiscard]] auto rbegin() const { return key_metadata->rbegin(); }

    [[nodiscard]] auto end() const { return key_metadata->end(); }
    [[nodiscard]] auto rend() const { return key_metadata->rend(); }

    [[nodiscard]] bool empty() const { return key_metadata->empty(); }
    auto lower_bound(size_t size) const { return key_metadata->lower_bound(size); } /// NOLINT
    template< class... Args >
    auto emplace(Args &&... args) { return key_metadata->emplace(std::forward<Args>(args)...); }

    [[nodiscard]] std::shared_ptr<const FileSegmentMetadata> getByOffset(size_t offset) const;
    std::shared_ptr<FileSegmentMetadata> getByOffset(size_t offset);

    [[nodiscard]] std::shared_ptr<const FileSegmentMetadata> tryGetByOffset(size_t offset) const;
    std::shared_ptr<FileSegmentMetadata> tryGetByOffset(size_t offset);

    [[nodiscard]] KeyMetadata::KeyState getKeyState() const { return key_metadata->key_state; }

    [[nodiscard]] std::shared_ptr<const KeyMetadata> getKeyMetadata() const { return key_metadata; }
    std::shared_ptr<KeyMetadata> getKeyMetadata() { return key_metadata; }

    KeyMetadata::iterator removeFileSegment(
        size_t offset,
        const FileSegmentGuard::Lock &,
        bool can_be_broken = false,
        bool invalidate_queue_entry = true);

    KeyMetadata::iterator removeFileSegment(
        size_t offset,
        bool can_be_broken = false,
        bool invalidate_queue_entry = true);

    KeyMetadata::iterator removeFileSegmentIfExists(
        size_t offset,
        bool can_be_broken = false,
        bool invalidate_queue_entry = true);

    /// Removes a file segment whose file its evictor has deleted already.
    void detachAndEraseFileSegment(const FileSegment & file_segment);

    bool addToDownloadQueue(size_t offset, const FileSegmentGuard::Lock &);

    [[nodiscard]] bool isLastOwnerOfFileSegment(size_t offset) const;

    [[nodiscard]] std::optional<FileSegment::Range> hasIntersectingRange(const FileSegment::Range & range) const;

    void removeFromCleanupQueue();

    /// Does not add the key to the cleanup queue: the caller removes the empty key itself.
    void markForRemoval();

    void markAsRemoved();

    /// Removes the file segment if its file is missing or has an unexpected size, and returns its info.
    /// Does nothing if the file segment is in use, is being evicted or has no data.
    std::optional<FileSegmentInfo> removeFileSegmentIfBroken(size_t offset);

    [[nodiscard]] std::string toString() const;

private:
    KeyMetadata::iterator removeFileSegmentImpl(
        KeyMetadata::iterator it,
        const FileSegmentGuard::Lock &,
        bool can_be_broken = false,
        bool invalidate_queue_entry = true);

    void detachFileSegment(FileSegment & file_segment, const FileSegmentGuard::Lock &) const;

    const std::shared_ptr<KeyMetadata> key_metadata;
    KeyGuard::Lock lock; /// `lock` must be destructed before `key_metadata`.
};

}
