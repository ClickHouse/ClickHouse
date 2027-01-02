#include <Interpreters/FileCache/Metadata.h>
#include <Interpreters/FileCache/FileCache.h>
#include <Interpreters/FileCache/FileSegment.h>
#include <Interpreters/Context.h>
#include <Common/ProfileEvents.h>
#include <Common/filesystemHelpers.h>
#include <Interpreters/FileCache/FileCacheUtils.h>
#include <Common/logger_useful.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ErrnoException.h>
#include <Common/FailPoint.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ThreadPool.h>
#include <Common/threadPoolCallbackRunner.h>
#include <filesystem>
#include <unordered_set>
#include <unistd.h>
#include <Interpreters/FileCache/FileSegmentInfo.h>

namespace fs = std::filesystem;

namespace CurrentMetrics
{
    extern const Metric FilesystemCacheDownloadQueueElements;
    extern const Metric FilesystemCacheDelayedCleanupElements;
    extern const Metric FilesystemCacheKeys;
}

namespace ProfileEvents
{
    extern const Event FilesystemCacheLockOriginPoolMicroseconds;
    extern const Event FilesystemCacheCreatedKeyDirectories;
    extern const Event FilesystemCacheRemoveFileMicroseconds;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int FILECACHE_ACCESS_DENIED;
    extern const int CANNOT_UNLINK;
}

namespace FailPoints
{
    extern const char file_cache_pause_key_removal_after_deleting_directory[];
    extern const char file_cache_pause_cleanup_of_emptied_key[];
}

namespace
{

/// What is needed to check the size of a file without the key lock.
struct FileToCheck
{
    size_t offset;
    std::string path;
    size_t expected_size;
};

}

FileSegmentMetadata::FileSegmentMetadata(FileSegmentPtr && file_segment_)
    : file_segment(std::move(file_segment_))
{
    switch (file_segment->state())
    {
        case FileSegment::State::DOWNLOADED:
        {
            chassert(file_segment->getQueueIterator());
            break;
        }
        case FileSegment::State::EMPTY:
        case FileSegment::State::DOWNLOADING:
        {
            break;
        }
        default:
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Can create file segment with either EMPTY, DOWNLOADED, DOWNLOADING state, got: {}",
                FileSegment::stateToString(file_segment->state()));
    }
}

size_t FileSegmentMetadata::size() const
{
    auto metadata = file_segment->tryGetKeyMetadata();
    if (metadata && metadata->useRealDiskSize())
        return metadata->alignFileSize(file_segment->getReservedSize());
    return file_segment->getReservedSize();
}


KeyMetadata::KeyMetadata(
    const Key & key_,
    OriginInfoPtr origin_,
    const CacheMetadata * cache_metadata_,
    bool created_base_directory_)
    : key(key_)
    , origin(std::move(origin_))
    , cache_metadata(cache_metadata_)
    , created_base_directory(created_base_directory_)
{
    chassert(origin);

    if (*origin == FileCache::getInternalOrigin())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot create key metadata with internal user id");

    if (!origin->weight.has_value())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot create key metadata without user weight");

    chassert(!created_base_directory || fs::exists(getPath()));
}

bool KeyMetadata::checkAccess(const UserID & user_id_) const
{
    return user_id_ == origin->user_id || user_id_ == FileCache::getInternalOrigin().user_id;
}

void KeyMetadata::assertAccess(const UserID & user_id_) const
{
    if (!checkAccess(user_id_))
    {
        throw Exception(ErrorCodes::FILECACHE_ACCESS_DENIED,
                        "Metadata for key {} belongs to another user",
                        key.toString());
    }
}

CacheMetadata::OriginInfoPtr CacheMetadata::getOrCreateSharedOrigin(const OriginInfo & origin)
{
    OriginPoolKey pool_key{origin.user_id, origin.weight, origin.segment_type};
    return origins.withShard(pool_key, [&](auto & map) -> OriginInfoPtr
    {
        auto it = map.find(pool_key);
        if (it == map.end())
            it = map.emplace(pool_key, std::make_shared<const OriginInfo>(origin)).first;
        return it->second;
    });
}

void CacheMetadata::removeSharedOrigins(const UserID & user_id)
{
    /// A single client can own several pool keys (distinct weight / segment_type), which the
    /// pool spreads across shards by the full key's hash, so scan every shard.
    origins.forEachShard([&](auto & map)
    {
        for (auto it = map.begin(); it != map.end();)
        {
            if (it->first.user_id == user_id)
                it = map.erase(it);
            else
                ++it;
        }
    });
}

LockedKeyPtr KeyMetadata::lock()
{
    auto locked = tryLock();
    if (locked)
        return locked;

    throw Exception(
        ErrorCodes::LOGICAL_ERROR,
        "Cannot lock key {} (state: {})", key, magic_enum::enum_name(key_state));
}

LockedKeyPtr KeyMetadata::tryLock()
{
    auto locked = lockNoStateCheck();
    if (key_state == KeyMetadata::KeyState::ACTIVE)
        return locked;

    return nullptr;
}

LockedKeyPtr KeyMetadata::tryLockNoWait(bool & key_mutex_is_taken)
{
    auto key_lock = guard.tryLock();
    key_mutex_is_taken = !key_lock.owns_lock();
    if (key_mutex_is_taken || key_state != KeyMetadata::KeyState::ACTIVE)
        return nullptr;

    return std::make_unique<LockedKey>(shared_from_this(), std::move(key_lock));
}

LockedKeyPtr KeyMetadata::lockNoStateCheck()
{
    return std::make_unique<LockedKey>(shared_from_this());
}

KeyMetadata::KeyState KeyMetadata::getState()
{
    auto locked = lockNoStateCheck();
    return key_state;
}

std::error_code KeyMetadata::createBaseDirectory()
{
    if (created_base_directory.load())
        return {};

    std::shared_lock lock(cache_metadata->key_prefix_directory_mutex);

    if (created_base_directory.load(std::memory_order_relaxed))
        return {};

    std::error_code ec;
    fs::create_directories(getPath(), ec);

    if (!ec)
    {
        created_base_directory.store(true);
        ProfileEvents::increment(ProfileEvents::FilesystemCacheCreatedKeyDirectories);
    }
    else if (ec != std::errc::no_space_on_device && ec != std::errc::too_many_files_open)
        LOG_TRACE(cache_metadata->log, "Failed to create base directory for key {}, {}", key, ec.message());


    return ec;
}

std::string KeyMetadata::getPath() const
{
    return cache_metadata->getKeyPath(key, *origin);
}

std::string KeyMetadata::getFileSegmentPath(const FileSegment & file_segment) const
{
    /// A fully downloaded regular segment carries its size in the file name; until then
    /// (while downloading) the file is named just by its offset. `hasSizeInFileName` tells
    /// which of the two names the file currently has on disk.
    std::optional<size_t> size;
    if (file_segment.hasSizeInFileName())
        size = file_segment.range().size();
    return cache_metadata->getFileSegmentPath(key, file_segment.offset(), file_segment.getKind(), *origin, size);
}

std::string KeyMetadata::getFileSegmentPath(size_t offset, FileSegmentKind segment_kind, std::optional<size_t> size) const
{
    return cache_metadata->getFileSegmentPath(key, offset, segment_kind, *origin, size);
}

namespace
{

/// Returns 0 or the `errno` of the failed `unlink`.
int unlinkWithTimer(const std::string & path)
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::FilesystemCacheRemoveFileMicroseconds);
    return 0 == ::unlink(path.c_str()) ? 0 : errno;
}

void removeFileOfFileSegmentImpl(const std::string & path, const FileSegment & file_segment, bool can_be_broken, const LoggerPtr & log)
{
    if (file_segment.getDownloadedSize() == 0)
    {
        chassert(!fs::exists(path));
        return;
    }

    const int unlink_errno = unlinkWithTimer(path);
    if (unlink_errno == 0)
    {
        /// Readers open the file with these flags, with or without `O_DIRECT`:
        /// drop both entries, so that nothing reads from the descriptor of a deleted file.
        const int flags_for_local_read = file_segment.getFlagsForLocalRead();
        OpenedFileCache::instance().remove(path, flags_for_local_read);
        OpenedFileCache::instance().remove(path, flags_for_local_read | O_DIRECT);

        LOG_TEST(log, "Removed file segment at path: {}", path);
    }
    else if (unlink_errno != ENOENT && unlink_errno != ENOTDIR)
    {
        ErrnoException::throwFromPathWithErrno(ErrorCodes::CANNOT_UNLINK, path, unlink_errno, "Cannot remove file {}", path);
    }
    else if (!can_be_broken)
    {
#ifdef DEBUG_OR_SANITIZER_BUILD
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected path {} to exist", path);
#else
        LOG_WARNING(log, "Expected path {} to exist", path);
#endif
    }
}

}

void KeyMetadata::removeFileOfFileSegment(const FileSegment & file_segment, bool can_be_broken) const
{
    try
    {
        removeFileOfFileSegmentImpl(getFileSegmentPath(file_segment), file_segment, can_be_broken, logger());
    }
    catch (...)
    {
        tryLogCurrentException(logger());
        chassert(false);
    }
}

LoggerPtr KeyMetadata::logger() const
{
    return cache_metadata->log;
}

size_t KeyMetadata::alignFileSize(size_t file_size) const
{
    return cache_metadata->alignFileSize(file_size);
}

bool KeyMetadata::useRealDiskSize() const
{
    return cache_metadata->useRealDiskSize();
}

CacheMetadata::CacheMetadata(
    const std::string & path_,
    size_t background_download_queue_size_limit_,
    size_t background_download_threads_,
    bool write_cache_per_user_directory_,
    bool use_real_disk_size_)
    : path(path_)
    , cleanup_queue(std::make_shared<CleanupQueue>())
    , download_queue(std::make_shared<DownloadQueue>(background_download_queue_size_limit_))
    , write_cache_per_user_directory(write_cache_per_user_directory_)
    , use_real_disk_size(use_real_disk_size_)
    , log(getLogger("CacheMetadata"))
    , origins(ProfileEvents::FilesystemCacheLockOriginPoolMicroseconds)
    , download_threads_num(background_download_threads_)
{

}

CacheMetadata::~CacheMetadata() = default;

size_t CacheMetadata::alignFileSize(size_t file_size) const
{
    const size_t block_size = fs_block_size.load(std::memory_order_acquire);
    if (block_size == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Filesystem block size is not initialized for cache path {}", path);
    return FileCacheUtils::roundUpToMultiple(file_size, block_size);
}

bool CacheMetadata::useRealDiskSize() const
{
    return use_real_disk_size;
}

void CacheMetadata::fillStatVFS()
{
    const auto stat = getStatVFS(path);
    /// Use `f_frsize` (the fundamental filesystem block/fragment size), not `f_bsize` (the preferred I/O
    /// block size), because on-disk space is accounted in `f_frsize` units (`f_blocks`, `f_bfree`, `f_bavail`
    /// are all counted in `f_frsize`), and `FileCacheSettings` already computes total space via `f_frsize`.
    /// Fall back to `f_bsize` when `f_frsize` is reported as zero.
    const size_t block_size = stat.f_frsize != 0 ? stat.f_frsize : stat.f_bsize;
    fs_block_size.store(block_size, std::memory_order_release);
}

String CacheMetadata::getFileNameForFileSegment(size_t offset, FileSegmentKind segment_kind, std::optional<size_t> size)
{
    switch (segment_kind)
    {
        case FileSegmentKind::Ephemeral:
            /// Temporary (ephemeral) segments are removed on startup, so there is no point
            /// in encoding their size; keep the historic "_temporary" marker instead.
            return std::to_string(offset) + "_temporary";
        case FileSegmentKind::Regular:
            /// `<offset>_<size>` once the segment is fully downloaded, just `<offset>` while
            /// it is still being written (final size not yet known).
            if (size.has_value())
                return std::to_string(offset) + "_" + std::to_string(*size);
            return std::to_string(offset);
    }
}

String CacheMetadata::getFileSegmentPath(
    const Key & key,
    size_t offset,
    FileSegmentKind segment_kind,
    const OriginInfo & origin,
    std::optional<size_t> size) const
{
    return fs::path(getKeyPath(key, origin)) / getFileNameForFileSegment(offset, segment_kind, size);
}

String CacheMetadata::getKeyPath(const Key & key, const OriginInfo & origin) const
{
    const auto key_str = key.toString();
    const auto key_type_prefix = getKeyTypePrefix(origin.segment_type);
    if (write_cache_per_user_directory)
    {
        /// The id is a single path component: every carrier of a non-internal id rejects a NUL and
        /// a '/' up front via `DistributedCache::getClientIDRejectionReason`.
        chassert(!origin.user_id.contains('\0') && !origin.user_id.contains('/'));
        return fs::path(path) / key_type_prefix / fmt::format("{}.{}", origin.user_id, origin.weight.value()) / key_str.substr(0, 3) / key_str;
    }

    return fs::path(path) / key_type_prefix / key_str.substr(0, 3) / key_str;
}

CacheMetadataGuard::Lock CacheMetadata::MetadataBucket::lock() const
{
    return guard.lock();
}

VectorWithMemoryTracking<KeyMetadataPtr> CacheMetadata::MetadataBucket::getAccessibleKeys(const UserID & user_id) const
{
    VectorWithMemoryTracking<KeyMetadataPtr> keys;
    auto bucket_lock = lock();
    keys.reserve(size());
    for (const auto & [_, key_metadata] : *this)
    {
        if (key_metadata->checkAccess(user_id))
            keys.push_back(key_metadata);
    }
    return keys;
}

CacheMetadata::MetadataBucket & CacheMetadata::getMetadataBucket(const Key & key)
{
    const auto bucket = static_cast<size_t>(key.key % buckets_num);
    return metadata_buckets[bucket];
}

LockedKeyPtr CacheMetadata::lockKeyMetadata(
    const FileCacheKey & key,
    KeyNotFoundPolicy key_not_found_policy,
    const OriginInfo & origin,
    bool is_initial_load)
{
    auto key_metadata = getKeyMetadata(key, key_not_found_policy, origin, is_initial_load);
    if (!key_metadata)
        return nullptr;

    {
        auto locked_metadata = key_metadata->lockNoStateCheck();
        const auto key_state = locked_metadata->getKeyState();

        if (key_state == KeyMetadata::KeyState::ACTIVE)
            return locked_metadata;

        if (key_not_found_policy == KeyNotFoundPolicy::THROW)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "No such key `{}` in cache", key);
        if (key_not_found_policy == KeyNotFoundPolicy::THROW_LOGICAL)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "No such key `{}` in cache", key);

        if (key_not_found_policy == KeyNotFoundPolicy::RETURN_NULL)
            return nullptr;

        if (key_state == KeyMetadata::KeyState::REMOVING)
        {
            locked_metadata->removeFromCleanupQueue();
            LOG_DEBUG(log, "Removal of key {} is cancelled", key);
            return locked_metadata;
        }

        chassert(key_state == KeyMetadata::KeyState::REMOVED);
        chassert(key_not_found_policy == KeyNotFoundPolicy::CREATE_EMPTY);
    }

    /// Now we are at the case when the key was removed (key_state == KeyMetadata::KeyState::REMOVED)
    /// but we need to return empty key (key_not_found_policy == KeyNotFoundPolicy::CREATE_EMPTY)
    /// Retry
    return lockKeyMetadata(key, key_not_found_policy, origin);
}

KeyMetadataPtr CacheMetadata::getKeyMetadata(
    const Key & key,
    KeyNotFoundPolicy key_not_found_policy,
    const OriginInfo & origin,
    bool is_initial_load)
{
    KeyMetadataPtr result;
    {
        auto & bucket = getMetadataBucket(key);
        auto lock = bucket.lock();

        auto it = bucket.find(key);
        if (it == bucket.end())
        {
            if (key_not_found_policy == KeyNotFoundPolicy::THROW)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "No such key `{}` in cache", key);
            if (key_not_found_policy == KeyNotFoundPolicy::THROW_LOGICAL)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "No such key `{}` in cache", key);
            if (key_not_found_policy == KeyNotFoundPolicy::RETURN_NULL)
                return nullptr;

            it = bucket.emplace(
                key, std::make_shared<KeyMetadata>(key, getOrCreateSharedOrigin(origin), this, is_initial_load)).first;

            CurrentMetrics::add(CurrentMetrics::FilesystemCacheKeys);
        }

        it->second->assertAccess(origin.user_id);
        result = it->second;
    }

    /// Refresh idle-client TTL after releasing the bucket lock: prevents
    /// lock-order inversion with the eviction task. Skip internal/common ids
    /// and probe-only lookups (result == nullptr). The startup load is not a client
    /// access, so it must not pass for one (the TTL counts from the load regardless).
    if (result && on_client_access && !is_initial_load)
    {
        const auto & user_id = origin.user_id;
        if (!user_id.empty()
            && user_id != FileCache::getInternalOrigin().user_id
            && user_id != FileCache::getCommonOrigin().user_id)
        {
            on_client_access(user_id);
        }
    }

    return result;
}

bool CacheMetadata::isEmpty() const
{
    for (const auto & bucket : metadata_buckets)
        if (!bucket.empty())
            return false;
    return true;
}

void CacheMetadata::forEachLockedKey(LockedKeyFunc && func, const KeyMetadata::UserID & user_id)
{
    for (const auto & bucket : metadata_buckets)
    {
        for (const auto & key_metadata : bucket.getAccessibleKeys(user_id))
        {
            if (auto locked_key = key_metadata->tryLock())
                func(*locked_key);
        }
    }
}

template <typename Func>
void CacheMetadata::FileSegmentsVisitor::visitNextBatch(LockedKey & locked_key, Func && func)
{
    chassert(!isFinished());

    auto it = locked_key.lower_bound(*next_offset);
    for (size_t visited = 0; visited < max_batch_size && it != locked_key.end(); ++visited)
    {
        /// Copied, because `func` may erase the element.
        const FileSegmentMetadataPtr file_segment_metadata = it->second;
        ++it;
        func(*file_segment_metadata);
    }

    if (it == locked_key.end())
        next_offset.reset();
    else
        next_offset = it->first;
}

CacheMetadata::Iterator::Iterator(const UserID & user_id_, const MetadataBuckets & metadata_buckets_)
    : user_id(user_id_)
    , metadata_buckets(metadata_buckets_)
{
}

bool CacheMetadata::Iterator::nextBatch(const OnFileSegmentFunc & func)
{
    batch.clear();
    while (batch.empty())
    {
        if (next_key < keys.size())
        {
            readBatchOfNextKey();
            continue;
        }

        if (next_bucket == metadata_buckets.size())
            return false;
        keys = metadata_buckets[next_bucket].getAccessibleKeys(user_id);
        ++next_bucket;
        next_key = 0;
    }

    for (const auto & info : batch)
        func(info);
    return true;
}

void CacheMetadata::Iterator::readBatchOfNextKey()
{
    auto locked_key = keys[next_key]->tryLock();
    if (locked_key)
    {
        visitor.visitNextBatch(*locked_key, [&](const FileSegmentMetadata & file_segment_metadata)
        {
            batch.push_back(FileSegment::getInfo(file_segment_metadata.file_segment));
        });
    }

    if (!locked_key || visitor.isFinished())
    {
        ++next_key;
        visitor = {};
    }
}

CacheMetadata::IteratorPtr CacheMetadata::getIterator(const UserID & user_id)
{
    return std::make_unique<Iterator>(user_id, metadata_buckets);
}

bool CacheMetadata::removeAllKeys(const UserID & user_id, ThreadPool * pool)
{
    std::atomic<bool> fully_removed = true;

    auto process_bucket = [&](const MetadataBucket & bucket)
    {
        for (const auto & key_metadata : bucket.getAccessibleKeys(user_id))
        {
            if (!tryRemoveKey(key_metadata))
                fully_removed = false;
        }
    };

    if (pool)
    {
        std::atomic<size_t> next_bucket_index = 0;
        auto worker = [&]
        {
            for (size_t i = next_bucket_index.fetch_add(1, std::memory_order_relaxed);
                 i < metadata_buckets.size();
                 i = next_bucket_index.fetch_add(1, std::memory_order_relaxed))
            {
                process_bucket(metadata_buckets[i]);
            }
        };

        ThreadPoolCallbackRunnerLocal<void> runner(*pool, ThreadName::FILESYSTEM_CACHE_DROP);
        /// The calling thread participates, so schedule one fewer worker.
        const size_t extra_workers = std::min(pool->getMaxThreads(), metadata_buckets.size()) - 1;
        for (size_t i = 0; i < extra_workers; ++i)
            runner.enqueueAndKeepTrack(worker);
        worker();
        runner.waitForAllToFinishAndRethrowFirstError();
    }
    else
    {
        for (auto & bucket : metadata_buckets)
            process_bucket(bucket);
    }

    /// With all of this client's keys gone, the origins deduplicated for it in the pool are no
    /// longer referenced by any key, so drop them too; otherwise the pool grows without bound as
    /// clients come and go (e.g. idle-client TTL eviction). Skip when some segment is still held:
    /// its key (and thus its shared origin) survives, and a re-access would re-create the entry.
    if (fully_removed)
        removeSharedOrigins(user_id);

    return fully_removed;
}

void CacheMetadata::removeKey(const Key & key, bool if_exists, const UserID & user_id)
{
    KeyMetadataPtr key_metadata;
    {
        auto & bucket = getMetadataBucket(key);
        auto lock = bucket.lock();
        if (auto it = bucket.find(key); it != bucket.end())
            key_metadata = it->second;
    }

    if (!key_metadata)
    {
        if (if_exists)
            return;
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "No such key: {}", key);
    }

    key_metadata->assertAccess(user_id);
    const auto state = key_metadata->getState();
    if (state != KeyMetadata::KeyState::ACTIVE)
    {
        if (if_exists)
            return;
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "No such key: {} (state: {})", key, magic_enum::enum_name(state));
    }

    tryRemoveKey(key_metadata);
}

bool CacheMetadata::tryRemoveKey(const KeyMetadataPtr & key_metadata)
{
    if (!removeReleasableFileSegments(key_metadata))
        return false;
    removeKeyIfQueuedForRemoval(key_metadata);
    return true;
}

bool CacheMetadata::removeReleasableFileSegments(const KeyMetadataPtr & key_metadata)
{
    FileSegmentsVisitor visitor;
    while (!visitor.isFinished())
    {
        LockedKey locked_key(key_metadata);
        /// Only an active key has file segments.
        if (locked_key.getKeyState() != KeyMetadata::KeyState::ACTIVE)
            return true;

        visitor.visitNextBatch(locked_key, [&](const FileSegmentMetadata & file_segment_metadata)
        {
            /// The size of an evicting file segment is already counted as released by its evictor.
            if (!file_segment_metadata.releasable() || file_segment_metadata.isEvictingOrRemoved(locked_key))
                return;

            const auto & file_segment = *file_segment_metadata.file_segment;
            locked_key.removeFileSegment(file_segment.offset(), file_segment.lock());
        });

        if (locked_key.empty())
        {
            locked_key.markForRemoval();
            return true;
        }
    }
    return false;
}

void CacheMetadata::removeKeyIfQueuedForRemoval(const KeyMetadataPtr & key_metadata)
{
    {
        LockedKey locked_key(key_metadata);
        if (locked_key.getKeyState() != KeyMetadata::KeyState::REMOVING)
            return;
        removeKeyDirectory(locked_key);
    }

    FailPointInjection::pauseFailPoint(FailPoints::file_cache_pause_key_removal_after_deleting_directory);

    auto & bucket = getMetadataBucket(key_metadata->key);
    auto lock = bucket.lock();

    LockedKey locked_key(key_metadata);
    /// The key could be used again while it was not locked. If it was also emptied again,
    /// then it can have a new directory, and it was queued for removal once more.
    if (locked_key.getKeyState() != KeyMetadata::KeyState::REMOVING || key_metadata->created_base_directory)
        return;

    if (!locked_key.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot remove non-empty key: {}", key_metadata->key);

    locked_key.markAsRemoved();
    bucket.erase(key_metadata->key);
    CurrentMetrics::sub(CurrentMetrics::FilesystemCacheKeys);

    LOG_TEST(log, "Key {} is removed from metadata", key_metadata->key);
}

void CacheMetadata::removeKeyDirectory(LockedKey & locked_key)
{
    const auto & key = locked_key.getKey();

    if (!locked_key.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot remove the directory of non-empty key: {}", key);

    /// Nobody creates the directory concurrently: this is done for a file segment, and the locked key has none.
    /// Reset even if the removal fails, creating an existing directory is not an error.
    locked_key.getKeyMetadata()->created_base_directory = false;

    const fs::path key_directory = getKeyPath(key, *locked_key.getKeyMetadata()->origin);
    const fs::path key_prefix_directory = key_directory.parent_path();

    try
    {
        if (fs::exists(key_directory))
        {
            fs::remove_all(key_directory);
            LOG_TEST(log, "Directory ({}) for key {} removed", key_directory.string(), key);
        }
    }
    catch (...)
    {
        LOG_ERROR(log, "Error while removing key {}: {}", key, getCurrentExceptionMessage(true));
        chassert(false);
        return;
    }

    try
    {
        std::unique_lock mutex(key_prefix_directory_mutex);
        if (fs::exists(key_prefix_directory) && fs::is_empty(key_prefix_directory))
        {
            fs::remove(key_prefix_directory);
            LOG_TEST(log, "Prefix directory ({}) for key {} removed", key_prefix_directory.string(), key);

            /// Also drop the per-user-id directory once empty. Safe under the
            /// same mutex: createBaseDirectory takes it as a shared_lock, so
            /// no other thread can recreate this directory while we hold the
            /// unique_lock here.
            if (write_cache_per_user_directory)
            {
                const fs::path user_directory = key_prefix_directory.parent_path();
                if (fs::exists(user_directory) && fs::is_empty(user_directory))
                {
                    fs::remove(user_directory);
                    LOG_TEST(log, "User directory ({}) for key {} removed", user_directory.string(), key);
                }
            }
        }
    }
    catch (...)
    {
        LOG_ERROR(log, "Error while removing key {}: {}", key, getCurrentExceptionMessage(true));
        chassert(false);
    }
}

class CleanupQueue
{
    friend class CacheMetadata;
public:
    void add(const FileCacheKey & key)
    {
        bool inserted = false;
        {
            std::lock_guard lock(mutex);
            if (cancelled)
                return;
            inserted = keys.insert(key).second;
        }
        if (inserted)
        {
            CurrentMetrics::add(CurrentMetrics::FilesystemCacheDelayedCleanupElements);
            cv.notify_one();
        }
    }

    void cancel()
    {
        {
            std::lock_guard lock(mutex);
            cancelled = true;
        }
        cv.notify_all();
    }

private:
    std::unordered_set<FileCacheKey> keys;
    mutable std::mutex mutex;
    std::condition_variable cv;
    bool cancelled = false;
};

void CacheMetadata::cleanupThreadFunc()
{
    while (true)
    {
        Key key;
        {
            std::unique_lock lock(cleanup_queue->mutex);
            if (cleanup_queue->cancelled)
                return;

            auto & keys = cleanup_queue->keys;
            if (keys.empty())
            {
                cleanup_queue->cv.wait(lock, [&](){ return cleanup_queue->cancelled || !keys.empty(); });
                if (cleanup_queue->cancelled)
                    return;
            }

            auto it = keys.begin();
            key = *it;
            keys.erase(it);
        }

        CurrentMetrics::sub(CurrentMetrics::FilesystemCacheDelayedCleanupElements);

        try
        {
            FailPointInjection::pauseFailPoint(FailPoints::file_cache_pause_cleanup_of_emptied_key);
            if (auto key_metadata = getKeyMetadata(key, KeyNotFoundPolicy::RETURN_NULL, FileCache::getInternalOrigin()))
                removeKeyIfQueuedForRemoval(key_metadata);
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }
}

class DownloadQueue
{
friend class CacheMetadata;
public:
    explicit DownloadQueue(size_t queue_size_limit_) : queue_size_limit(queue_size_limit_) {}

    bool add(FileSegmentPtr file_segment)
    {
        {
            std::lock_guard lock(mutex);
            if (cancelled || (queue_size_limit && queue.size() >= queue_size_limit))
                return false;
            queue.push(DownloadInfo{file_segment->key(), file_segment->offset(), file_segment});
        }

        CurrentMetrics::add(CurrentMetrics::FilesystemCacheDownloadQueueElements);
        cv.notify_one();
        return true;
    }

    bool setQueueLimit(size_t size) { return queue_size_limit.exchange(size) != size; }

private:
    void cancel()
    {
        {
            std::lock_guard lock(mutex);
            cancelled = true;
        }
        cv.notify_all();
    }

    std::atomic<size_t> queue_size_limit;
    mutable std::mutex mutex;
    std::condition_variable cv;
    bool cancelled = false;

    struct DownloadInfo
    {
        DownloadInfo(
            const CacheMetadata::Key & key_,
            const size_t & offset_,
            const std::weak_ptr<FileSegment> & file_segment_)
            : key(key_), offset(offset_), file_segment(file_segment_) {}

        CacheMetadata::Key key;
        size_t offset;
        /// We keep weak pointer to file segment
        /// instead of just getting it from file_segment_metadata,
        /// because file segment at key:offset count be removed and added back to metadata
        /// before we actually started background download.
        std::weak_ptr<FileSegment> file_segment;
    };

    std::queue<DownloadInfo> queue;
};

void CacheMetadata::downloadThreadFunc(const bool & stop_flag)
{
    std::optional<Memory<>> memory;
    while (true)
    {
        Key key;
        size_t offset = 0;
        std::weak_ptr<FileSegment> file_segment_weak;

        {
            std::unique_lock lock(download_queue->mutex);
            if (download_queue->cancelled || stop_flag)
                return;

            if (download_queue->queue.empty())
            {
                download_queue->cv.wait(lock, [&](){ return download_queue->cancelled || !download_queue->queue.empty() || stop_flag; });
                if (download_queue->cancelled || stop_flag)
                    return;
            }

            auto entry = download_queue->queue.front();
            key = entry.key;
            offset = entry.offset;
            file_segment_weak = entry.file_segment;

            download_queue->queue.pop();
        }

        CurrentMetrics::sub(CurrentMetrics::FilesystemCacheDownloadQueueElements);

        try
        {
            FileSegmentsHolderPtr holder;
            try
            {
                {
                    auto locked_key = lockKeyMetadata(key, KeyNotFoundPolicy::RETURN_NULL, FileCache::getInternalOrigin());
                    if (!locked_key)
                        continue;

                    auto file_segment_metadata = locked_key->tryGetByOffset(offset);
                    if (!file_segment_metadata || file_segment_metadata->isEvictingOrRemoved(*locked_key))
                        continue;

                    auto file_segment = file_segment_weak.lock();

                    if (!file_segment
                        || file_segment != file_segment_metadata->file_segment
                        || file_segment->state() != FileSegment::State::PARTIALLY_DOWNLOADED)
                        continue;

                    holder = std::make_unique<FileSegmentsHolder>(FileSegments{file_segment});
                }

                auto & file_segment = holder->front();

                if (file_segment.getOrSetDownloader() != FileSegment::getCallerId())
                    continue;

                chassert(file_segment.getDownloadedSize() != file_segment.range().size());
                chassert(file_segment.assertCorrectness());

                downloadImpl(file_segment, memory);
                holder->completeAndPopFront(/*allow_background_download=*/false, /*force_shrink_to_downloaded_size=*/false);
            }
            catch (...)
            {
                if (holder)
                {
                    auto & file_segment = holder->front();
                    file_segment.setDownloadFailed();

                    LOG_ERROR(
                        log, "Error during background download of {}:{} ({}): {}",
                        file_segment.key(), file_segment.offset(),
                        file_segment.getInfoForLog(), getCurrentExceptionMessage(true));
                }
                else
                {
                    tryLogCurrentException(__PRETTY_FUNCTION__);
                    chassert(false);
                }
            }
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
            chassert(false);
        }
    }
}

bool CacheMetadata::setBackgroundDownloadQueueSizeLimit(size_t size)
{
    return download_queue->setQueueLimit(size);
}

void CacheMetadata::downloadImpl(FileSegment & file_segment, std::optional<Memory<>> & memory) const
{
    LOG_TEST(
        log, "Downloading {} bytes for file segment {}",
        file_segment.range().size() - file_segment.getDownloadedSize(), file_segment.getInfoForLog());

    size_t size_to_download = file_segment.getSizeForBackgroundDownload();
    if (!size_to_download)
        return;

    auto buf = file_segment.getRemoteFileReader();
    if (!buf)
    {
        LOG_TEST(log, "No reader in {}:{} (state: {}, range: {}, downloaded size: {})",
                 file_segment.key(), file_segment.offset(), file_segment.state(),
                 file_segment.range().toString(), file_segment.getDownloadedSize());
        return;
    }

    chassert(buf->internalBuffer().empty(),
             fmt::format("Memory buffer for buffer must have been reset before "
             "being put into background download ({})", file_segment.getInfoForLog()));

    if (!memory)
        memory.emplace(std::min(size_t(DBMS_DEFAULT_BUFFER_SIZE), size_to_download));
    buf->set(memory->data(), std::min(size_to_download, memory->size()));

    const auto reserve_space_lock_wait_timeout_milliseconds =
        Context::getGlobalContextInstance()->getReadSettings().filesystem_cache_settings.reserve_space_wait_lock_timeout_milliseconds;

    size_t offset = file_segment.getCurrentWriteOffset();
    if (offset != static_cast<size_t>(buf->getPosition()))
        buf->seek(offset, SEEK_SET);

    FileCacheReserveAhead reserve_ahead;
    while (size_to_download && !buf->eof())
    {
        const auto available = buf->available();
        chassert(available);

        const auto size = std::min(available, size_to_download);
        size_to_download -= size;

        std::string failure_reason;
        /// Don't reserve ahead past this background pass.
        const size_t reserve_hint = size + size_to_download;
        if (!file_segment.reserve(
                size, reserve_space_lock_wait_timeout_milliseconds, failure_reason,
                /* reserve_stat */nullptr, reserve_hint, &reserve_ahead))
        {
            LOG_TEST(
                log, "Failed to reserve space during background download "
                "for {}:{} (downloaded size: {}/{})",
                file_segment.key(), file_segment.offset(),
                file_segment.getDownloadedSize(), file_segment.range().size());
            break;
        }

        try
        {
            file_segment.write(buf->position(), size, offset);
            offset += size;
            buf->position() += size;
        }
        catch (ErrnoException & e)
        {
            int code = e.getErrno();
            if (code == /* No space left on device */28 || code == /* Quota exceeded */122)
            {
                LOG_INFO(log, "Insert into cache is skipped due to insufficient disk space. ({})", e.displayText());
                break;
            }
            throw;
        }
    }

    /// Reset buffer to avoid
    /// Logical error: 'remote_fs_segment_reader->getFileOffsetOfBufferEnd() == file_segment.getCurrentWriteOffset()'
    file_segment.resetRemoteFileReader();
    file_segment.completePartAndResetDownloader();

    LOG_TEST(log, "Downloaded file segment: {}", file_segment.getInfoForLog());
}

void CacheMetadata::startup()
{
    download_threads.reserve(download_threads_num);
    for (size_t i = 0; i < download_threads_num; ++i)
    {
        download_threads.emplace_back(std::make_shared<DownloadThread>());
        download_threads.back()->thread = std::make_unique<ThreadFromGlobalPool>(
            [this, thread = download_threads.back()] { downloadThreadFunc(thread->stop_flag); });
    }
    cleanup_thread = std::make_unique<ThreadFromGlobalPool>([this]{ cleanupThreadFunc(); });
}

void CacheMetadata::shutdown()
{
    download_queue->cancel();
    cleanup_queue->cancel();

    for (auto & download_thread : download_threads)
    {
        if (download_thread->thread && download_thread->thread->joinable())
            download_thread->thread->join();
    }
    if (cleanup_thread && cleanup_thread->joinable())
        cleanup_thread->join();
}

bool CacheMetadata::isBackgroundDownloadEnabled()
{
    return download_threads_num;
}

bool CacheMetadata::setBackgroundDownloadThreads(size_t threads_num)
{
    if (threads_num == download_threads_num)
        return false;

    SCOPE_EXIT({ download_threads_num = download_threads.size(); });

    if (threads_num > download_threads_num)
    {
        size_t add_threads = threads_num - download_threads_num;
        for (size_t i = 0; i < add_threads; ++i)
        {
            download_threads.emplace_back(std::make_shared<DownloadThread>());
            try
            {
                download_threads.back()->thread = std::make_unique<ThreadFromGlobalPool>(
                    [this, thread = download_threads.back()] { downloadThreadFunc(thread->stop_flag); });
            }
            catch (...)
            {
                download_threads.pop_back();
                throw;
            }
        }
    }
    else if (threads_num < download_threads_num)
    {
        size_t remove_threads = download_threads_num - threads_num;

        {
            std::lock_guard lock(download_queue->mutex);
            for (size_t i = 0; i < remove_threads; ++i)
                download_threads[download_threads.size() - 1 - i]->stop_flag = true;
        }

        download_queue->cv.notify_all();

        for (size_t i = 0; i < remove_threads; ++i)
        {
            chassert(download_threads.back()->stop_flag);

            auto & thread = download_threads.back()->thread;
            if (thread && thread->joinable())
                thread->join();

            download_threads.pop_back();
        }
    }
    return true;
}

bool KeyMetadata::addToDownloadQueue(FileSegmentPtr file_segment)
{
    return cache_metadata->download_queue->add(file_segment);
}

void KeyMetadata::addToCleanupQueue()
{
    cache_metadata->cleanup_queue->add(key);
}

LockedKey::LockedKey(std::shared_ptr<KeyMetadata> key_metadata_)
    : key_metadata(key_metadata_)
    , lock(key_metadata->guard.lock())
{
}

LockedKey::LockedKey(std::shared_ptr<KeyMetadata> key_metadata_, KeyGuard::Lock && lock_)
    : key_metadata(key_metadata_)
    , lock(std::move(lock_))
{
    chassert(lock.owns_lock());
}

LockedKey::~LockedKey()
{
    if (!key_metadata->empty() || getKeyState() != KeyMetadata::KeyState::ACTIVE)
        return;

    /// If state if ACTIVE and key turns out empty - we submit it for delayed removal.
    /// Because we do not want to always lock all cache metadata lock, when we remove files segments.
    /// but sometimes we do - we remove the empty key without delay - then key state
    /// will be REMOVED here and we will return in the check above.
    /// See comment near cleanupThreadFunc() for more details.

    key_metadata->key_state = KeyMetadata::KeyState::REMOVING;
    LOG_TEST(key_metadata->logger(), "Submitting key {} for removal", getKey());
    key_metadata->addToCleanupQueue();
}

void LockedKey::removeFromCleanupQueue()
{
    if (key_metadata->key_state != KeyMetadata::KeyState::REMOVING)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot remove non-removing");

    /// Just mark key_state as "not to be removed", the cleanup thread will check it and skip the key.
    key_metadata->key_state = KeyMetadata::KeyState::ACTIVE;
}

void LockedKey::markForRemoval()
{
    chassert(key_metadata->empty());
    key_metadata->key_state = KeyMetadata::KeyState::REMOVING;
}

void LockedKey::markAsRemoved()
{
    key_metadata->key_state = KeyMetadata::KeyState::REMOVED;
}

bool LockedKey::isLastOwnerOfFileSegment(size_t offset) const
{
    const auto file_segment_metadata = getByOffset(offset);
    return file_segment_metadata->file_segment.use_count() == 2;
}

KeyMetadata::iterator LockedKey::removeFileSegmentIfExists(size_t offset, bool can_be_broken, bool invalidate_queue_entry)
{
    auto it = key_metadata->find(offset);
    if (it == key_metadata->end())
        return {};

    /// A segment still in use (e.g. being downloaded or read) must not be detached out from
    /// under its holder; only releasable segments can be dropped unless removal is forced.
    if (!can_be_broken && !it->second->releasable())
        return {};

    /// An evicting or removed file segment is left to its evictor.
    if (it->second->isEvictingOrRemoved(*this))
        return {};

    auto file_segment = it->second->file_segment;
    return removeFileSegmentImpl(it, file_segment->lock(), can_be_broken, invalidate_queue_entry);
}

KeyMetadata::iterator LockedKey::removeFileSegment(size_t offset, bool can_be_broken, bool invalidate_queue_entry)
{
    auto it = key_metadata->find(offset);
    if (it == key_metadata->end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "There is no offset {}", offset);

    /// A segment still in use (e.g. being downloaded or read) must not be detached out from
    /// under its holder; only releasable segments can be dropped unless removal is forced.
    if (!can_be_broken && !it->second->releasable())
        return {};

    if (it->second->isEvictingOrRemoved(*this))
        return {};

    auto file_segment = it->second->file_segment;
    return removeFileSegmentImpl(it, file_segment->lock(), can_be_broken, invalidate_queue_entry);
}

KeyMetadata::iterator LockedKey::removeFileSegment(
    size_t offset,
    const FileSegmentGuard::Lock & segment_lock,
    bool can_be_broken,
    bool invalidate_queue_entry)
{
    auto it = key_metadata->find(offset);
    if (it == key_metadata->end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "There is no offset {} in key {}", offset, getKey());

    return removeFileSegmentImpl(it, segment_lock, can_be_broken, invalidate_queue_entry);
}

KeyMetadata::iterator LockedKey::removeFileSegmentImpl(
    KeyMetadata::iterator it,
    const FileSegmentGuard::Lock & segment_lock,
    bool can_be_broken,
    bool invalidate_queue_entry)
{
    auto file_segment = it->second->file_segment;

    LOG_TEST(
        key_metadata->logger(), "Remove from cache. Key: {}, offset: {}, size: {}",
        getKey(), file_segment->offset(), file_segment->reserved_size.load());

    chassert(can_be_broken || file_segment->assertCorrectnessUnlocked(segment_lock));

    if (file_segment->queue_iterator && invalidate_queue_entry)
        file_segment->queue_iterator->invalidate();

    detachFileSegment(*file_segment, segment_lock);
    key_metadata->removeFileOfFileSegment(*file_segment, can_be_broken);

    return key_metadata->erase(it);
}

void LockedKey::detachFileSegment(FileSegment & file_segment, const FileSegmentGuard::Lock & segment_lock) const
{
    try
    {
        file_segment.detach(segment_lock, *this);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
        chassert(false);
        /// Do not rethrow, the caller must still erase the file segment.
    }
}

void LockedKey::detachAndEraseFileSegment(const FileSegment & file_segment)
{
    auto it = key_metadata->find(file_segment.offset());
    if (it == key_metadata->end() || it->second->file_segment.get() != &file_segment)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Key {} does not hold this file segment at offset {}", getKey(), file_segment.offset());

    detachFileSegment(*it->second->file_segment, file_segment.lock());
    key_metadata->erase(it);
}

bool LockedKey::addToDownloadQueue(size_t offset, const FileSegmentGuard::Lock &)
{
    auto it = key_metadata->find(offset);
    if (it == key_metadata->end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "There is not offset {}", offset);
    return key_metadata->addToDownloadQueue(it->second->file_segment);
}

std::optional<FileSegment::Range> LockedKey::hasIntersectingRange(const FileSegment::Range & range) const
{
    if (key_metadata->empty())
        return {};

    auto it = key_metadata->lower_bound(range.left);
    if (it != key_metadata->end()) /// has next range
    {
        auto next_range = it->second->file_segment->range();
        if (!(range < next_range))
            return next_range;

        if (it == key_metadata->begin())
            return {};
    }

    auto prev_range = std::prev(it)->second->file_segment->range();
    if (!(prev_range < range))
        return prev_range;

    return {};
}

std::shared_ptr<const FileSegmentMetadata> LockedKey::getByOffset(size_t offset) const
{
    auto it = key_metadata->find(offset);
    if (it == key_metadata->end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "There is not offset {}", offset);
    return it->second;
}

std::shared_ptr<FileSegmentMetadata> LockedKey::getByOffset(size_t offset)
{
    auto it = key_metadata->find(offset);
    if (it == key_metadata->end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "There is not offset {}", offset);
    return it->second;
}

std::shared_ptr<const FileSegmentMetadata> LockedKey::tryGetByOffset(size_t offset) const
{
    auto it = key_metadata->find(offset);
    if (it == key_metadata->end())
        return nullptr;
    return it->second;
}

std::shared_ptr<FileSegmentMetadata> LockedKey::tryGetByOffset(size_t offset)
{
    auto it = key_metadata->find(offset);
    if (it == key_metadata->end())
        return nullptr;
    return it->second;
}

std::string LockedKey::toString() const
{
    std::string result;
    for (auto it = key_metadata->begin(); it != key_metadata->end(); ++it)
    {
        if (it != key_metadata->begin())
            result += ", ";
        result += std::to_string(it->first);
    }
    return result;
}

std::optional<FileSegmentInfo> LockedKey::removeFileSegmentIfBroken(size_t offset)
{
    const auto file_segment_metadata = tryGetByOffset(offset);
    if (!file_segment_metadata || !file_segment_metadata->releasable() || file_segment_metadata->isEvictingOrRemoved(*this))
        return {};

    const auto file_segment = file_segment_metadata->file_segment;
    if (file_segment->isDetached())
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "File segment has unexpected state: DETACHED ({})", file_segment->getInfoForLog());
    }

    const size_t expected_size = file_segment->getDownloadedSize();
    if (expected_size == 0)
        return {};

    const auto actual_size = tryGetSizeFromFilePath(key_metadata->getFileSegmentPath(*file_segment));
    if (actual_size == expected_size)
        return {};

    if (!actual_size)
    {
        LOG_WARNING(
            key_metadata->logger(),
            "File segment has DOWNLOADED state, but file does not exist ({})",
            file_segment->getInfoForLog());
    }
    else
    {
        LOG_WARNING(
            key_metadata->logger(),
            "File segment has unexpected size. Having {}, expected {} ({})",
            *actual_size, expected_size, file_segment->getInfoForLog());
    }

    auto info = FileSegment::getInfo(file_segment);
    removeFileSegment(offset, file_segment->lock(), /* can_be_broken */true);
    return info;
}

std::vector<FileSegmentInfo> CacheMetadata::sync()
{
    std::vector<FileSegmentInfo> broken;
    for (const auto & bucket : metadata_buckets)
    {
        for (const auto & key_metadata : bucket.getAccessibleKeys(FileCache::getInternalOrigin().user_id))
            removeBrokenFileSegments(key_metadata, broken);
    }
    return broken;
}

void CacheMetadata::removeBrokenFileSegments(const KeyMetadataPtr & key_metadata, std::vector<FileSegmentInfo> & broken)
{
    VectorWithMemoryTracking<FileToCheck> files;
    FileSegmentsVisitor visitor;
    while (!visitor.isFinished())
    {
        files.clear();
        {
            auto locked_key = key_metadata->tryLock();
            if (!locked_key)
                return;

            visitor.visitNextBatch(*locked_key, [&](const FileSegmentMetadata & file_segment_metadata)
            {
                const auto & file_segment = *file_segment_metadata.file_segment;
                if (const size_t downloaded_size = file_segment.getDownloadedSize())
                    files.emplace_back(file_segment.offset(), key_metadata->getFileSegmentPath(file_segment), downloaded_size);
            });
        }

        std::erase_if(files, [](const auto & file) { return tryGetSizeFromFilePath(file.path) == file.expected_size; });
        if (files.empty())
            continue;

        /// The file segments could change while the key was not locked, so the suspicious ones are checked again.
        auto locked_key = key_metadata->tryLock();
        if (!locked_key)
            return;

        for (const auto & file : files)
        {
            if (auto info = locked_key->removeFileSegmentIfBroken(file.offset))
                broken.push_back(std::move(*info));
        }
    }
}

}
