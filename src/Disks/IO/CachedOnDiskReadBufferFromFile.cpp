#include <Disks/IO/CachedOnDiskReadBufferFromFile.h>
#include <algorithm>
#include <chrono>
#include <optional>

#include <Disks/IO/createReadBufferFromFileBase.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Cached/CachedObjectStorage.h>
#include <Interpreters/FileCache/FileCache.h>
#include <IO/BoundedReadBuffer.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadBufferFromS3.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <IO/IReadBufferMetadataProvider.h>
#include <Interpreters/Context.h>
#include <Common/Hex.h>
#include <base/scope_guard.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/assert_cast.h>
#include <Common/getRandomASCIIString.h>
#include <Common/logger_useful.h>
#include <Common/ErrnoException.h>
#include <base/arithmeticOverflow.h>


namespace ProfileEvents
{
extern const Event CachedReadBufferWaitReadBufferMicroseconds;
extern const Event CachedReadBufferReadFromSourceMicroseconds;
extern const Event CachedReadBufferPredownloadedFromSourceMicroseconds;
extern const Event CachedReadBufferReadFromCacheMicroseconds;
extern const Event CachedReadBufferCacheWriteMicroseconds;
extern const Event CachedReadBufferReadFromSourceBytes;
extern const Event CachedReadBufferPredownloadedFromSourceBytes;
extern const Event CachedReadBufferReadFromCacheBytes;
extern const Event CachedReadBufferCacheWriteBytes;
extern const Event CachedReadBufferCacheWriteStopped;
extern const Event CachedReadBufferCreateBufferMicroseconds;

extern const Event CachedReadBufferReadFromCacheHits;
extern const Event CachedReadBufferReadFromCacheMisses;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_SEEK_THROUGH_FILE;
    extern const int LOGICAL_ERROR;
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int UNKNOWN_FILE_SIZE;
    extern const int CACHE_CANNOT_WRITE_TO_CACHE_DISK;
    extern const int TEMPORARY_DATA_NOT_IN_CACHE;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int FILE_DOESNT_EXIST;
}

namespace
{

/// For `temp_cache_only` reads: a miss is a clean, retriable error, never a remote-FS bypass.
[[noreturn]] void throwTemporaryDataNotInCache(size_t offset, size_t end_offset, const FileCacheKey & key)
{
    throw Exception(
        ErrorCodes::TEMPORARY_DATA_NOT_IN_CACHE,
        "Temporary data is no longer present in the cache "
        "(cache-only read of [{}, {}) for key {}): the data was removed "
        "(eviction, expiry, writer failure or server restart). "
        "The query has to be retried",
        offset, end_offset, key);
}

}

CachedOnDiskReadBufferFromFile::ReadInfo::ReadInfo(
    const FileCacheKey & cache_key_,
    const std::string & source_file_path_,
    ImplementationBufferCreator impl_creator_,
    bool use_external_buffer_,
    const FilesystemCacheSettings & cache_settings_,
    size_t local_fs_buffer_size_,
    size_t read_until_position_,
    ThrottlerPtr local_throttler_)
    : cache_key(cache_key_)
    , source_file_path(source_file_path_)
    , implementation_buffer_creator(std::move(impl_creator_))
    , use_external_buffer(use_external_buffer_)
    , cache_settings(cache_settings_)
    , local_fs_buffer_size(local_fs_buffer_size_)
    , local_throttler(std::move(local_throttler_))
    , read_until_position(read_until_position_)
{
}

void CachedOnDiskReadBufferFromFile::ReadInfo::reset()
{
    remote_file_reader.reset();
    cache_file_reader.reset();
    file_segments = {};
}

CachedOnDiskReadBufferFromFile::CachedOnDiskReadBufferFromFile(
    const String & source_file_path_,
    const FileCache::Key & cache_key_,
    FileCachePtr cache_,
    const FileCacheOriginInfo & origin_,
    ImplementationBufferCreator implementation_buffer_creator_,
    const FilesystemCacheSettings & cache_settings_,
    size_t remote_fs_buffer_size_,
    size_t local_fs_buffer_size_,
    const String & query_id_,
    size_t file_size_,
    bool allow_seeks_after_first_read_,
    bool use_external_buffer_,
    std::optional<size_t> read_until_position_,
    std::shared_ptr<FilesystemCacheLog> cache_log_,
    ThrottlerPtr local_throttler_,
    const IOSchedulingSettings & io_scheduling_)
    : ReadBufferFromFileBase(
        /* buf_size */use_external_buffer_ ? 0 : remote_fs_buffer_size_,
        /* existing_memory */nullptr,
        /* alignment */0,
        /* file_size */file_size_ ? std::optional<size_t>(file_size_) : std::nullopt)
#ifdef DEBUG_OR_SANITIZER_BUILD
    , log(getLogger(fmt::format("CachedOnDiskReadBufferFromFile({})", cache_key_)))
#else
    , log(getLogger("CachedOnDiskReadBufferFromFile"))
#endif
    , cache(cache_)
    , query_id(query_id_)
    , origin(origin_)
    , current_buffer_id(getRandomASCIIString(8))
    , allow_seeks_after_first_read(allow_seeks_after_first_read_)
    , use_external_buffer(use_external_buffer_)
    , cache_log(cache_settings_.enable_log ? cache_log_ : nullptr)
    , skip_cache_on_disk_failure(cache_->skipCacheOnDiskFailure())
    , info(
        cache_key_,
        source_file_path_,
        std::move(implementation_buffer_creator_),
        use_external_buffer_,
        cache_settings_,
        local_fs_buffer_size_,
        read_until_position_.value_or(file_size_),
        std::move(local_throttler_))
{
    info.io_scheduling = io_scheduling_;

    LOG_TEST(
        log, "Cache key: {}, source file path: {}, boundary alignment: {}, "
        "external buffer: {}, allow seeks after first read: {}, file size: {}",
        cache_key_.toString(), source_file_path_,
        cache_settings_.boundary_alignment.has_value() ? DB::toString(cache_settings_.boundary_alignment.value()) : "None",
        use_external_buffer_, allow_seeks_after_first_read, file_size_);
}

std::optional<size_t> CachedOnDiskReadBufferFromFile::tryGetFileSize()
{
    std::lock_guard lock(file_size_mutex);
    if (file_size.has_value())
        return file_size;

    file_size = info.implementation_buffer_creator()->tryGetFileSize();
    return file_size;
}

size_t CachedOnDiskReadBufferFromFile::getFileSize()
{
    const auto object_size = tryGetFileSize();
    if (!object_size.has_value())
        throw Exception(ErrorCodes::UNKNOWN_FILE_SIZE, "Cannot get file size for object {}", info.source_file_path);
    return object_size.value();
}

std::optional<Field> CachedOnDiskReadBufferFromFile::getMetadata(const String & name) const
{
    if (state && state->buf)
    {
        if (auto * provider = dynamic_cast<IReadBufferMetadataProvider *>(state->buf.get()))
            return provider->getMetadata(name);
    }
    if (info.remote_file_reader)
    {
        if (auto * provider = dynamic_cast<IReadBufferMetadataProvider *>(info.remote_file_reader.get()))
            return provider->getMetadata(name);
    }
    return std::nullopt;
}

void CachedOnDiskReadBufferFromFile::appendFilesystemCacheLog(
    const FileSegment & file_segment, CachedOnDiskReadBufferFromFile::ReadType type)
{
    if (!cache_log)
        return;

    const auto range = file_segment.range();
    cache_log->add([&](FilesystemCacheLogElement & element)
    {
        element = FilesystemCacheLogElement
        {
            .event_time = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now()),
            .query_id = query_id,
            .source_file_path = info.source_file_path,
            .file_segment_range = { range.left, range.right },
            .requested_range = { first_offset, info.read_until_position },
            .file_segment_key = file_segment.key().toString(),
            .file_segment_offset = file_segment.offset(),
            .file_segment_size = range.size(),
            .read_from_cache_attempted = true,
            .read_buffer_id = current_buffer_id,
            .user_id = origin.user_id,
        };

        switch (type)
        {
            case CachedOnDiskReadBufferFromFile::ReadType::NONE:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Read type cannot be None");
            case CachedOnDiskReadBufferFromFile::ReadType::CACHED:
                element.cache_type = FilesystemCacheLogElement::CacheType::READ_FROM_CACHE;
                break;
            case CachedOnDiskReadBufferFromFile::ReadType::REMOTE_FS_READ_BYPASS_CACHE:
                element.cache_type = FilesystemCacheLogElement::CacheType::READ_FROM_FS_BYPASSING_CACHE;
                break;
            case CachedOnDiskReadBufferFromFile::ReadType::REMOTE_FS_READ_AND_PUT_IN_CACHE:
                element.cache_type = FilesystemCacheLogElement::CacheType::READ_FROM_FS_AND_DOWNLOADED_TO_CACHE;
                break;
        }
    });
}

bool CachedOnDiskReadBufferFromFile::nextFileSegmentsBatch()
{
    chassert(!info.file_segments || info.file_segments->empty());
    size_t size = getRemainingSizeToRead();
    if (!size)
        return false;

    if (info.cache_settings.temp_cache_only)
    {
        info.file_segments = cache->getDownloadedContiguousOrEmpty(
            info.cache_key, file_offset_of_buffer_end, size, origin.user_id);

        /// Throw, not `return false`: an empty batch is LOGICAL_ERROR in initialize()
        /// and silent EOF in the mid-read refills.
        if (info.file_segments->empty())
            throwTemporaryDataNotInCache(file_offset_of_buffer_end, file_offset_of_buffer_end + size, info.cache_key);

        return true;
    }

    if (info.cache_settings.read_if_exists_otherwise_bypass)
    {
        info.file_segments = cache->get(
            info.cache_key,
            file_offset_of_buffer_end,
            size,
            info.cache_settings.segments_batch_size,
            origin.user_id);
    }
    else
    {
        const auto object_size = getFileSize();
        CreateFileSegmentSettings create_settings(FileSegmentKind::Regular);

        info.file_segments = cache->getOrSet(
            info.cache_key,
            file_offset_of_buffer_end,
            size,
            object_size,
            create_settings,
            info.cache_settings.segments_batch_size,
            origin,
            info.cache_settings.boundary_alignment,
            /*split_into_cells=*/false,
            info.read_bounds);
        info.file_segments->setIOSchedulingSettings(info.io_scheduling);
    }

    return !info.file_segments->empty();
}

void CachedOnDiskReadBufferFromFile::initialize()
{
    if (initialized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Caching buffer already initialized");

    state.reset();

    /**
     * Segments in returned list are ordered in ascending order and represent a full contiguous
     * interval (no holes). Each segment in returned list has state: DOWNLOADED, DOWNLOADING or EMPTY.
     */
    if (!nextFileSegmentsBatch())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "List of file segments cannot be empty");

    chassert(!info.file_segments->empty());

    LOG_TEST(
        log,
        "Having {} file segments to read: {}, current read range: [{}, {})",
        info.file_segments->size(), info.file_segments->toString(), file_offset_of_buffer_end, info.read_until_position);

    initialized = true;
}

namespace
{

using ReadType = CachedOnDiskReadBufferFromFile::ReadType;
using ReadInfo = CachedOnDiskReadBufferFromFile::ReadInfo;

/// Format the remote object's last modification time for diagnostics, alongside its size: a recent
/// timestamp confirms the object was overwritten between listing and reading. Returns "None" when the
/// metadata is unavailable (e.g. a non-remote buffer).
String formatRemoteFileLastModified(const std::optional<RemoteFileMetadata> & metadata)
{
    if (!metadata.has_value())
        return "None";

    WriteBufferFromOwnString out;
    writeDateTimeText(metadata->last_modification_time, out);
    return fmt::format("{} (unix time {})", out.str(), metadata->last_modification_time);
}

std::shared_ptr<ReadBufferFromFileBase> getCacheReadBuffer(
    const FileSegment & file_segment,
    ReadInfo & info)
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::CachedReadBufferCreateBufferMicroseconds);

    auto path = file_segment.getPath();
    if (info.cache_file_reader)
    {
        /// A fully downloaded regular segment's file is renamed from `<offset>` to `<offset>_<size>`
        /// (see `FileSegment::renameToIncludeSizeInNameUnlocked`), so a reader opened while the segment
        /// was still downloading carries the old name. Reopen it under the current name in that case;
        /// the caller (`prepareReadFromFileSegmentState`) seeks the returned buffer, so this is safe.
        /// The already opened descriptor stays valid across the rename, so reusing it is also fine.
        if (info.cache_file_reader->getFileName() == path)
            return info.cache_file_reader;

        info.cache_file_reader.reset();
    }

    /// This reads a local filesystem cache file. We build `ReadSettings` from defaults
    /// and propagate only the fields that apply to cache file reads:
    ///   - `local_fs_method = pread`: cache file reads always use pread for predictable
    ///     synchronous behavior, regardless of the caller's preferred remote method
    ///   - `local_fs_buffer_size`: 0 when the wrapper provides memory via `set()`
    ///     (external buffer mode), otherwise the size the wrapper requested
    ///   - `local_throttler`: propagated so bandwidth limits apply to cache file reads too
    ///
    /// We deliberately do NOT propagate from the caller's `ReadSettings`:
    ///   - `direct_io_threshold`, `mmap_threshold`/`mmap_cache`: cache files are hot
    ///     (the same segments are read many times across queries). The kernel page cache
    ///     keeps recently-read pages in RAM, so subsequent reads avoid disk I/O.
    ///     O_DIRECT/mmap would bypass the kernel page cache, forcing disk reads on every
    ///     access — counterproductive for cache files. Use the narrow defaults below
    ///     so cache file reads never inherit these flags from the caller's settings.
    ///   - `priority`, `enable_filesystem_read_prefetches_log`: only used by the async
    ///     local readers (`io_uring`, `pread_fake_async`, `pread_threadpool`). We force
    ///     pread, so these are irrelevant.
    ///   - `remote_fs_*`, `page_cache*`, prefetch-related fields: target the remote read
    ///     path or pipeline stages above us; do not apply to local cache file I/O.
    ReadSettings local_read_settings;
    local_read_settings.local_fs_settings.method = LocalFSReadMethod::pread;
    local_read_settings.local_fs_settings.buffer_size = info.use_external_buffer ? 0 : info.local_fs_buffer_size;
    local_read_settings.local_throttler = info.local_throttler;

    auto open_cache_file = [&](const String & path_to_open)
    {
        return createReadBufferFromFileBase(
            path_to_open, local_read_settings, std::nullopt, std::nullopt, file_segment.getFlagsForLocalRead());
    };

    try
    {
        info.cache_file_reader = open_cache_file(path);
    }
    catch (const Exception & e)
    {
        /// A fully downloaded regular segment is renamed from `<offset>` to `<offset>_<size>`
        /// (`FileSegment::renameToIncludeSizeInNameUnlocked`) while we may still be reading it —
        /// reads are allowed before the segment is fully downloaded. `getPath` is lock-free, so the
        /// name computed above can become stale if the rename happens right before we open the file,
        /// and the open then fails because the file has already moved to its new name. That race can
        /// surface only as `FILE_DOESNT_EXIST` (the old name is gone); any other error is unrelated to
        /// the rename, so propagate it immediately.
        if (e.code() != ErrorCodes::FILE_DOESNT_EXIST)
            throw;

        /// Recompute the path while holding the segment lock — the rename runs under the same lock, so
        /// this serializes against it and observes the final name — and retry once. If the path is
        /// unchanged, the missing file is not explained by a rename, so propagate it.
        String current_path;
        {
            auto segment_lock = file_segment.lock();
            current_path = file_segment.getPath();
        }
        if (current_path == path)
            throw;

        path = current_path;
        info.cache_file_reader = open_cache_file(path);
    }

    /// A fully downloaded regular segment encodes its size in the file name (`<offset>_<size>`), and
    /// startup metadata loading trusts that size without a `stat` (see `FileCache::loadMetadataForKey`).
    /// If such a file was truncated outside ClickHouse, the segment is restored as fully `DOWNLOADED`
    /// but the on-disk file is shorter than recorded. Detect that here -- the file is already open, so
    /// reading its size needs no extra `stat` -- and treat it as a possible inconsistency rather than a
    /// `LOGICAL_ERROR` (a corrupted cache must not surface as a server-bug-class exception). Bypass the
    /// broken segment by returning `nullptr` so the caller re-fetches the data from the source. This
    /// covers the empty-file case (`cache_file_size == 0 < downloaded_size`) as well.
    ///
    /// We deliberately do *not* remove the broken segment from this read path. Removal
    /// (`LockedKey::removeFileSegmentImpl`) invalidates the segment's priority-queue entry
    /// (`queue_iterator->invalidate()`) while holding only the key and segment locks, not the cache
    /// priority lock. A concurrent `FileSegment::increasePriority` -> `SLRUFileCachePriority::tryIncreasePriority`
    /// marks the same entry `Moving` under the key lock, releases the key lock to do the protected-queue
    /// work, then invalidates the old entry under the priority lock. If a read-path removal invalidates the
    /// entry inside that window, `tryIncreasePriority` double-invalidates it and aborts with a
    /// `LOGICAL_ERROR` (`Entry::setInvalidatedFlag`). As `EvictionCandidates` documents, priority-queue
    /// entries may only be invalidated under the cache priority lock, which this read path does not hold.
    /// Leaving the segment in place also closes the concurrent-reader windows around detachment: every read
    /// of the truncated file re-detects the short size and bypasses, so no reader is left with a stale
    /// descriptor. The corrupted entry lingers (reads keep bypassing) until a path that already holds the
    /// cache lock -- eviction, `CacheMetadata::sync`, or metadata reload -- removes it; external truncation is
    /// rare, so the small accounting drift until then is acceptable.
    ///
    /// The recovery is gated on `hasSizeInFileName`: it applies only to a segment whose size was trusted
    /// from the file name without a `stat`. Such a segment is renamed to `<offset>_<size>` only once it is
    /// fully downloaded, after which the file is immutable at `downloaded_size` bytes -- so a shorter
    /// on-disk file can only mean an external truncation. A segment *without* the size suffix can legitimately
    /// be shorter than `downloaded_size` under normal operation and must not trip this recovery: a legacy
    /// `<offset>` file had its size `stat`-ed at load (so a mismatch is not the trusted-size case), and an
    /// in-progress download is renamed only on completion, so while `DOWNLOADING` its file is momentarily
    /// shorter than the already-advanced `downloaded_size`. Without this gate the check fires spuriously on
    /// such segments during ordinary reads (observed as `... is shorter than its recorded size ... truncated
    /// outside ClickHouse` warnings on plain `<offset>` cache files). `hasSizeInFileName` is a lock-free
    /// atomic read and stays valid after a detach.
    ///
    /// Among size-in-filename segments, `downloaded_size` is final for a `DOWNLOADED` one and for a
    /// `DETACHED` one (`downloaded_size` is not reset on detach).
    ///
    /// The on-disk size is measured *after* observing this final state, not before. A reader can reach
    /// here for a segment that is still `DOWNLOADING`, reading its already-written prefix (see
    /// `createReadFromFileSegmentState`: a `DOWNLOADING` segment routes to `ReadType::CACHED` when the
    /// requested offset is within the downloaded prefix). If the size were sampled first and the state
    /// observed afterwards, a concurrent download completing in between -- `setDownloadedUnlocked` writes
    /// the final bytes, renames to `<offset>_<size>`, then publishes `DOWNLOADED` -- would leave us
    /// comparing a stale, partial length against the now-final `downloaded_size` and reporting a spurious
    /// truncation (observed as `... is shorter than its recorded size ...` warnings during ordinary reads
    /// that repopulate the cache). Because we observe the final state first, and a size-in-filename
    /// `DOWNLOADED`/`DETACHED` segment's file is immutable at `downloaded_size` bytes, the size read next
    /// is the final one -- a shorter value can then only mean an external truncation. (The open descriptor
    /// survives the rename, so re-reading its size sees the completed file.)
    const auto download_state = file_segment.state();
    const bool trust_size_from_filename
        = file_segment.hasSizeInFileName()
        && (download_state == FileSegment::State::DOWNLOADED
            || download_state == FileSegment::State::DETACHED);

    const size_t cache_file_size = getFileSizeFromReadBuffer(*info.cache_file_reader);

    if (trust_size_from_filename
        && cache_file_size < file_segment.getDownloadedSize())
    {
        LOG_WARNING(
            getLogger("CachedOnDiskReadBufferFromFile"),
            "Cache file {} is shorter than its recorded size ({} < {}); it was likely truncated outside "
            "ClickHouse. Bypassing the cache; the data will be re-fetched from the source",
            path, cache_file_size, file_segment.getDownloadedSize());

        /// Returning `nullptr` tells the caller to bypass the cache and read from the source -- the same
        /// outcome as the `DETACHED` state -- rather than failing the read. Throwing `CANNOT_READ_ALL_DATA`
        /// here would be misinterpreted as a broken part during `MergeTree` part loading (when the truncated
        /// file happens to back a mark/metadata file), and the part would be wrongly detached instead of
        /// self-healing.
        info.cache_file_reader.reset();
        return nullptr;
    }

    if (cache_file_size == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Attempt to read from an empty cache file: {}", path);

    return info.cache_file_reader;
}

std::shared_ptr<ReadBufferFromFileBase> getRemoteReadBuffer(
    FileSegment & file_segment,
    size_t offset,
    ReadType read_type,
    ReadInfo & info)
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::CachedReadBufferCreateBufferMicroseconds);

    /// The source may be another cache, whose segments must stay within the same bounds. A reused reader gets the bounds
    /// of the current read.
    auto set_read_bounds = [&](ReadBufferFromFileBase & reader)
    {
        if (info.read_bounds)
            reader.setReadBounds(info.read_bounds->left, info.read_bounds->right + 1);
    };

    auto create_remote_read_buffer = [&]() -> std::unique_ptr<ReadBufferFromFileBase>
    {
        auto impl = info.implementation_buffer_creator();
        impl->setIOSchedulingSettings(info.io_scheduling);
        set_read_bounds(*impl);
        if (impl->supportsRightBoundedReads())
            return impl;
        return std::make_unique<BoundedReadBuffer>(std::move(impl));
    };

    switch (read_type)
    {
        case ReadType::REMOTE_FS_READ_AND_PUT_IN_CACHE:
        {
            /**
            * Each downloader is elected to download at most buffer_size bytes and then any other can
            * continue. The one who continues download should reuse download buffer.
            *
            * TODO: Also implementation (s3, hdfs, web) buffer might be passed through file segments.
            * E.g. consider for query1 and query2 we need intersecting ranges like this:
            *
            *     [___________]         -- read_range_1 for query1
            *        [_______________]  -- read_range_2 for query2
            *     ^___________^______^
            *     | segment1  | segment2
            *
            * So query2 can reuse implementation buffer, which downloaded segment1.
            * Implementation buffer from segment1 is passed to segment2 once segment1 is loaded.
            */

            auto remote_fs_segment_reader = file_segment.getRemoteFileReader();

            if (remote_fs_segment_reader
                && remote_fs_segment_reader->getFileOffsetOfBufferEnd() != file_segment.getCurrentWriteOffset())
            {
                /// The previous downloader left the reader past the segment's write offset
                /// (it buffered more than was written to the cache). Continuing from it would
                /// splice bytes from a wrong file offset into the segment, so start over with
                /// a fresh reader positioned exactly at the write offset.
                file_segment.resetRemoteFileReader();
                remote_fs_segment_reader.reset();
            }

            if (!remote_fs_segment_reader)
            {
                remote_fs_segment_reader = create_remote_read_buffer();
                file_segment.setRemoteFileReader(remote_fs_segment_reader);
            }
            else
            {
                chassert(remote_fs_segment_reader->getFileOffsetOfBufferEnd() == file_segment.getCurrentWriteOffset());
                set_read_bounds(*remote_fs_segment_reader);
            }

            return remote_fs_segment_reader;
        }
        case ReadType::REMOTE_FS_READ_BYPASS_CACHE:
        {
            if (info.remote_file_reader && offset == info.remote_file_reader->getFileOffsetOfBufferEnd())
            {
                set_read_bounds(*info.remote_file_reader);
                return info.remote_file_reader;
            }

            /// Result buffer is owned only by current buffer -- not shareable like in the case above.
            /// We cannot directly check info.remote_file_reader because of a possible race with background downloader.
            auto reader = file_segment.extractRemoteFileReader(info.io_scheduling);
            if (reader && offset == reader->getFileOffsetOfBufferEnd())
            {
                info.remote_file_reader = reader;
                set_read_bounds(*reader);
            }
            else
            {
                info.remote_file_reader = create_remote_read_buffer();
            }

            return info.remote_file_reader;
        }
        default:
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Cannot use remote filesystem reader with read type: {}",
                toString(read_type));
    }
}

}

bool CachedOnDiskReadBufferFromFile::canStartFromCache(size_t current_offset, const FileSegment & file_segment)
{
    ///                      segment{k} state: DOWNLOADING
    /// cache:           [______|___________
    ///                         ^
    ///                         current_write_offset (in progress)
    /// requested_range:    [__________]
    ///                     ^
    ///                     current_offset
    size_t current_write_offset = file_segment.getCurrentWriteOffset();
    return current_write_offset > current_offset;
}

String CachedOnDiskReadBufferFromFile::toString(ReadType type)
{
    return String(magic_enum::enum_name(type));
}

CachedOnDiskReadBufferFromFile::ReadFromFileSegmentStatePtr
CachedOnDiskReadBufferFromFile::createReadFromFileSegmentState(
    FileSegment & file_segment,
    size_t offset,
    ReadInfo & info_,
    LoggerPtr log)
{
    auto create = [&](ReadType type, size_t bytes_to_predownload = 0)
    {
        std::shared_ptr<ReadBufferFromFileBase> buf;
        switch (type)
        {
            case ReadType::CACHED:
            {
                buf = getCacheReadBuffer(file_segment, info_);
                if (!buf)
                {
                    /// `getCacheReadBuffer` found the cache file truncated outside ClickHouse and asks us to
                    /// bypass the cache. The broken segment is intentionally left in place (see the detailed
                    /// comment in `getCacheReadBuffer`: removing it from this read path would invalidate its
                    /// priority-queue entry without holding the cache priority lock). Read from the source
                    /// instead, producing the same read outcome as the `DETACHED` branch, so a truncated cache
                    /// file is transparently re-fetched rather than failing the read.
                    type = ReadType::REMOTE_FS_READ_BYPASS_CACHE;
                    buf = getRemoteReadBuffer(file_segment, offset, type, info_);
                }
                break;
            }
            case ReadType::REMOTE_FS_READ_AND_PUT_IN_CACHE:
            case ReadType::REMOTE_FS_READ_BYPASS_CACHE:
            {
                buf = getRemoteReadBuffer(file_segment, offset, type, info_);
                break;
            }
            case ReadType::NONE:
                UNREACHABLE();
        }
        return std::make_unique<ReadFromFileSegmentState>(buf, type, bytes_to_predownload);
    };

    auto download_state = file_segment.state();
    if (info_.cache_settings.temp_cache_only)
    {
        /// Unreachable (the helper returns only readable segments, kept alive by the holder);
        /// turns any regression into the clear error instead of a remote read that cannot exist.
        if (download_state == FileSegment::State::DETACHED || !canStartFromCache(offset, file_segment))
        {
            chassert(false);
            throwTemporaryDataNotInCache(offset, file_segment.range().right + 1, file_segment.key());
        }

        return create(ReadType::CACHED);
    }

    if (info_.cache_settings.read_if_exists_otherwise_bypass)
    {
        if (download_state == FileSegment::State::DOWNLOADED)
            return create(ReadType::CACHED);

        LOG_TEST(
            log, "Bypassing cache because "
            "`read_from_filesystem_cache_if_exists_otherwise_bypass_cache` option is used");

        return create(ReadType::REMOTE_FS_READ_BYPASS_CACHE);
    }

    while (true)
    {
        switch (download_state)
        {
            case FileSegment::State::DETACHED:
            {
                LOG_TEST(log, "Bypassing cache because file segment state is `DETACHED`");

                return create(ReadType::REMOTE_FS_READ_BYPASS_CACHE);
            }
            case FileSegment::State::DOWNLOADING:
            {
                if (canStartFromCache(offset, file_segment))
                {
                    ///                      segment{k} state: DOWNLOADING
                    /// cache:           [______|___________
                    ///                         ^
                    ///                         current_write_offset (in progress)
                    /// requested_range:    [__________]
                    ///                     ^
                    ///                     offset
                    return create(ReadType::CACHED);
                }

                {
                    /// Park the CPU lease while waiting for a concurrent download
                    CPULeaseParkGuard cpu_park;
                    download_state = file_segment.wait(
                        offset, info_.cache_settings.wait_for_concurrent_download_timeout_milliseconds);
                }

                if (download_state == FileSegment::State::DOWNLOADING && !canStartFromCache(offset, file_segment))
                {
                    LOG_TEST(
                        log, "Bypassing cache because waiting for a concurrent download did not succeed within the timeout. "
                        "File segment info: {}", file_segment.getInfoForLog());

                    return create(ReadType::REMOTE_FS_READ_BYPASS_CACHE);
                }

                continue;
            }
            case FileSegment::State::DOWNLOADED:
            {
                return create(ReadType::CACHED);
            }
            case FileSegment::State::EMPTY:
            case FileSegment::State::PARTIALLY_DOWNLOADED:
            {
                if (canStartFromCache(offset, file_segment))
                {
                    ///                      segment{k} state: PARTIALLY_DOWNLOADED
                    /// cache:           [______|___________
                    ///                         ^
                    ///                         current_write_offset (in progress)
                    /// requested_range:    [__________]
                    ///                     ^
                    ///                     offset
                    return create(ReadType::CACHED);
                }

                auto downloader_id = file_segment.getOrSetDownloader(info_.io_scheduling);
                if (downloader_id == FileSegment::getCallerId())
                {
                    if (canStartFromCache(offset, file_segment))
                    {
                        ///                      segment{k}
                        /// cache:           [______|___________
                        ///                         ^
                        ///                         current_write_offset
                        /// requested_range:    [__________]
                        ///                     ^
                        ///                     offset

                        file_segment.resetDownloader();
                        return create(ReadType::CACHED);
                    }

                    auto current_write_offset = file_segment.getCurrentWriteOffset();
                    size_t bytes_to_predownload = 0;
                    if (current_write_offset < offset)
                    {
                        ///                   segment{1}
                        /// cache:         [_____|___________
                        ///                      ^
                        ///                      current_write_offset
                        /// requested_range:          [__________]
                        ///                           ^
                        ///                           offset

                        LOG_TEST(log, "Predownload. File segment info: {}", file_segment.getInfoForLog());
                        chassert(offset > current_write_offset);

                        bytes_to_predownload = offset - current_write_offset;
                        chassert(bytes_to_predownload < file_segment.range().size());
                    }

                    return create(ReadType::REMOTE_FS_READ_AND_PUT_IN_CACHE, bytes_to_predownload);
                }

                download_state = file_segment.state();
                continue;
            }
            case FileSegment::State::PARTIALLY_DOWNLOADED_NO_CONTINUATION:
            {
                if (canStartFromCache(offset, file_segment))
                    return create(ReadType::CACHED);

                LOG_TRACE(
                    log,
                    "Bypassing cache because file segment state is "
                    "`PARTIALLY_DOWNLOADED_NO_CONTINUATION` and downloaded part already used");

                return create(ReadType::REMOTE_FS_READ_BYPASS_CACHE);
            }
        }
    }
}

CachedOnDiskReadBufferFromFile::ReadFromFileSegmentStatePtr
CachedOnDiskReadBufferFromFile::prepareReadFromFileSegmentState(
    FileSegment & file_segment,
    size_t offset,
    ReadInfo & info,
    size_t file_size_,
    LoggerPtr log)
{
    const auto range = file_segment.range();

    chassert(
        !file_segment.isDownloader(),
        fmt::format("!isDownloader() failed in prepareReadFromFileSegmentState: {}",
                    getInfoForLog(nullptr, info, offset)));
    chassert(offset >= range.left && offset <= range.right);

    ReadFromFileSegmentStatePtr state;
    {
        Stopwatch watch(CLOCK_MONOTONIC);

        state = createReadFromFileSegmentState(file_segment, offset, info, log);

        watch.stop();

        const auto elapsed = watch.elapsedMicroseconds();
        ProfileEvents::increment(ProfileEvents::CachedReadBufferWaitReadBufferMicroseconds, elapsed);
    }

    LOG_TEST(log, "Current read type: {}, read offset: {}/{}, impl file offset: {}, file segment: {}",
             toString(state->read_type),
             offset,
             file_size_,
             state->buf->getFileOffsetOfBufferEnd(),
             file_segment.getInfoForLog());

    [[maybe_unused]] auto download_current_segment = state->read_type == ReadType::REMOTE_FS_READ_AND_PUT_IN_CACHE;
    chassert(download_current_segment == file_segment.isDownloader());

    /// We set position to the end of file segment end,
    /// and not to read_until_position, because in case of concurrent queries
    /// which read the same file segment from different offsets
    /// (same different threads of the same query), it will allow read buffer to be reused,
    /// reducing number of s3 requests. This does apply however only to case when
    /// those different threads hold the file segment at the same time, making its ref count > 2.
    ///
    /// We add min with getFileSize here, because only in case of DistributedCache
    /// we do not resize file segment when write-through cache buffer is destructed,
    /// because we do not know at that moment if all data was fully sent or we just disconnected (this is in TODO to fix).
    /// So here we can have file segment size bigger than actual object size.
    state->buf->setReadUntilPosition(std::min(range.right + 1, file_size_)); /// [..., range.right]

    switch (state->read_type)
    {
        case ReadType::NONE:
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Read type not set");
        }
        case ReadType::CACHED:
        {
#ifdef DEBUG_OR_SANITIZER_BUILD
            size_t file_size = getFileSizeFromReadBuffer(*state->buf);
            if (file_size == 0 || range.left + file_size <= offset)
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Unexpected state of cache file. Cache file size: {}, cache file offset: {}, "
                    "expected file size to be non-zero and file downloaded size to exceed "
                    "current file read offset (expected: {} > {})",
                    file_size,
                    range.left,
                    range.left + file_size,
                    offset);
#endif

            size_t seek_offset = offset - range.left;

            if (offset < range.left)
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Invariant failed. Expected {} > {} (current offset > file segment's start offset)",
                    offset,
                    range.left);

            state->buf->seek(seek_offset, SEEK_SET);
            break;
        }
        case ReadType::REMOTE_FS_READ_BYPASS_CACHE:
        {
            state->buf->seek(offset, SEEK_SET);
            break;
        }
        case ReadType::REMOTE_FS_READ_AND_PUT_IN_CACHE:
        {
            chassert(file_segment.isDownloader());

            if (state->bytes_to_predownload)
            {
                const size_t current_write_offset = file_segment.getCurrentWriteOffset();
                state->buf->seek(current_write_offset, SEEK_SET);
            }
            else
            {
                state->buf->seek(offset, SEEK_SET);

                chassert(state->buf->getFileOffsetOfBufferEnd() == offset);
            }

            const auto current_write_offset = file_segment.getCurrentWriteOffset();
            if (current_write_offset != static_cast<size_t>(state->buf->getPosition()))
            {
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Buffer's offsets mismatch. Cached buffer offset: {}, current_write_offset: {}, "
                    "implementation buffer position: {}, implementation buffer end position: {}, file segment info: {}",
                    offset,
                    current_write_offset,
                    state->buf->getPosition(),
                    state->buf->getFileOffsetOfBufferEnd(),
                    file_segment.getInfoForLog());
            }

            break;
        }
    }

    chassert(!state->buf->hasPendingData());
    return state;
}

bool CachedOnDiskReadBufferFromFile::completeFileSegmentAndGetNext()
{
    auto * current_file_segment = &info.file_segments->front();
    auto completed_range = current_file_segment->range();

    /// Snapshot the read type for the cache log, then drop the current read state (and thus our
    /// reference to the current segment's remote reader) before doing any potentially-throwing work.
    /// Downloader ownership of this segment has already been released in `nextImplStep`, so another
    /// thread may pick up the reusable remote reader as the next downloader and start mutating it. If
    /// we keep `state->buf` pointing at that reader and something below throws — for example
    /// `appendFilesystemCacheLog` hitting `bad_alloc` in `SystemLog::add`, or preparing the next
    /// segment — the diagnostics in `nextImplStep`'s SCOPE_EXIT (`getInfoForLog`) would read the
    /// reader concurrently with the new downloader — a data race.
    const auto completed_read_type = state->read_type;
    state.reset();

    if (cache_log)
        appendFilesystemCacheLog(*current_file_segment, completed_read_type);

    chassert(file_offset_of_buffer_end > completed_range.right);
    info.cache_file_reader.reset();
    info.remote_file_reader.reset();

    info.file_segments->completeAndPopFront(
        info.cache_settings.allow_background_download,
        /*force_shrink_to_downloaded_size=*/false);

    if (info.file_segments->empty() && !nextFileSegmentsBatch())
        return false;

    current_file_segment = &info.file_segments->front();
    current_file_segment->increasePriority();

    state = prepareReadFromFileSegmentState(*current_file_segment, file_offset_of_buffer_end, info, getFileSize(), log);

    LOG_TEST(
        log, "New segment range: {}, old range: {}",
        current_file_segment->range().toString(), completed_range.toString());

    return true;
}

CachedOnDiskReadBufferFromFile::~CachedOnDiskReadBufferFromFile()
{
    if (cache_log && info.file_segments && !info.file_segments->empty() && state)
    {
        appendFilesystemCacheLog(info.file_segments->front(), state->read_type);
    }

    state.reset();

    if (info.file_segments && !info.file_segments->empty() && !info.file_segments->front().isCompleted())
    {
        info.file_segments->completeAndPopFront(
            info.cache_settings.allow_background_download,
            /*force_shrink_to_downloaded_size=*/false);

        info.file_segments = {};
    }
}

bool CachedOnDiskReadBufferFromFile::predownloadForFileSegment(
    FileSegment & file_segment,
    size_t offset,
    ReadFromFileSegmentState & state,
    ReadInfo & info,
    bool skip_cache_on_disk_failure,
    LoggerPtr log)
{
    OpenTelemetry::SpanHolder span("CachedOnDiskReadBufferFromFile::predownload");
    span.addAttribute("clickhouse.key", file_segment.key().toString());
    span.addAttribute("clickhouse.size", state.bytes_to_predownload);

    if (state.bytes_to_predownload)
    {
        /// Consider this case. Some user needed segment [a, b] and downloaded it partially.
        /// But before he called complete(state) or his holder called complete(),
        /// some other user, who needed segment [a', b'], a < a' < b', started waiting on [a, b] to be
        /// downloaded because it intersects with the range he needs.
        /// But then first downloader fails and second must continue. In this case we need to
        /// download from offset a'' < a', but return buffer from offset a'.
        LOG_TEST(log, "Bytes to predownload: {}, caller_id: {}, buffer size: {}",
                 state.bytes_to_predownload, FileSegment::getCallerId(), state.buf->internalBuffer().size());

        size_t current_write_offset = file_segment.getCurrentWriteOffset();

        chassert(static_cast<size_t>(state.buf->getPosition()) == current_write_offset);
        chassert(state.buf->getFileOffsetOfBufferEnd() == current_write_offset);
        chassert(current_write_offset == offset - state.bytes_to_predownload);

        char * initial_buffer = state.buf->internalBuffer().begin();
        size_t initial_buffer_size = state.buf->internalBuffer().size();
        chassert(initial_buffer && initial_buffer_size);

        char *  predownload_buffer = nullptr;
        size_t predownload_buffer_size = 0;
        if (initial_buffer_size < DBMS_DEFAULT_BUFFER_SIZE)
        {
            state.predownload_memory.resize(std::min<size_t>(state.bytes_to_predownload, DBMS_DEFAULT_BUFFER_SIZE));
            predownload_buffer = state.predownload_memory.data();
            predownload_buffer_size = state.predownload_memory.size();
        }
        else
        {
            predownload_buffer = initial_buffer;
            predownload_buffer_size = initial_buffer_size;
        }

        chassert(initial_buffer);
        chassert(predownload_buffer && predownload_buffer_size);

        SCOPE_EXIT({
            state.buf->set(initial_buffer, initial_buffer_size);
        });

        while (true)
        {
            bool has_more_data = false;
            if (state.bytes_to_predownload)
            {
                Stopwatch watch(CLOCK_MONOTONIC);

                predownload_buffer_size = std::min(predownload_buffer_size, state.bytes_to_predownload);
                state.buf->set(predownload_buffer, predownload_buffer_size);
                has_more_data = !state.buf->eof();

                watch.stop();
                auto elapsed = watch.elapsedMicroseconds();
                ProfileEvents::increment(ProfileEvents::CachedReadBufferPredownloadedFromSourceMicroseconds, elapsed);
            }

            if (!state.bytes_to_predownload || !has_more_data)
            {
                if (state.bytes_to_predownload)
                {
                    /// We failed to predownload all the bytes that were needed, so this downloader
                    /// will not continue. Release the segment (transition it to
                    /// PARTIALLY_DOWNLOADED_NO_CONTINUATION) before throwing, so that other readers
                    /// waiting on this segment can take over instead of waiting for a download that
                    /// will never finish. This mirrors the EOF handling in readFromFileSegment.
                    if (file_segment.isDownloader())
                    {
                        /// Withdraw the reader from the file segment before releasing the segment
                        /// (only the downloader may do it). `setDownloadFinishedWithoutContinuation`
                        /// publishes `PARTIALLY_DOWNLOADED_NO_CONTINUATION` and wakes up the waiters,
                        /// and from that moment another thread could take the still-registered
                        /// reader (`FileSegment::extractRemoteFileReader`, or the background
                        /// download) and start mutating it, while this frame still reads `state.buf`
                        /// in the diagnostics below (`eof` may even call `next`) and restores its
                        /// internal buffer in the `SCOPE_EXIT` above — a data race. After the
                        /// withdrawal we own the reader exclusively.
                        file_segment.resetRemoteFileReader();
                        file_segment.setDownloadFinishedWithoutContinuation();
                    }

                    /// The remote object may have been overwritten with shorter content
                    /// between listing and reading. Check the actual remote file metadata (size and
                    /// last modification time, fetched in a single request) to distinguish that from
                    /// a genuine logic error.
                    const auto remote_metadata = state.buf->getRemoteFileMetadata();
                    /// The object size known at buffer creation time (from listing). Logged alongside
                    /// the actual size so a truncation is immediately visible in diagnostics.
                    const auto expected_object_size = state.buf->tryGetFileSize();
                    if (remote_metadata.has_value()
                        && remote_metadata->size == file_segment.getCurrentWriteOffset())
                    {
                        /// We reached the real end of the (now shorter) object while
                        /// predownloading, before reaching the bytes the reader actually
                        /// needs: those lie beyond the truncated object, because
                        /// offset == current_write_offset + bytes_to_predownload > remote_metadata->size.
                        ///
                        /// There is no valid data to return for `offset`. We must NOT treat
                        /// this as EOF (return a short/zero read): the caller would then
                        /// consume buffer bytes that were never written -- a
                        /// use-of-uninitialized-value under MSan, and silent garbage in
                        /// release. Fail with a regular CANNOT_READ_ALL_DATA instead of a
                        /// LOGICAL_ERROR: it does not alert as a server bug and is retryable
                        /// while the object is being concurrently replaced.
                        throw Exception(
                            ErrorCodes::CANNOT_READ_ALL_DATA,
                            "Remote object was truncated between listing and reading: "
                            "actual object size {}, expected object size {}, last modified {}, "
                            "but need to read until offset {}. Current file segment: {}",
                            remote_metadata->size,
                            expected_object_size ? std::to_string(*expected_object_size) : "None",
                            formatRemoteFileLastModified(remote_metadata),
                            offset,
                            file_segment.getInfoForLog());
                    }

                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Failed to predownload remaining {} bytes. Current file segment: {}, "
                        "current download offset: {}, expected: {}, eof: {}, "
                        "internal buffer size: {}, remote object size: {}, "
                        "expected object size: {}, remote object last modified: {}",
                        state.bytes_to_predownload,
                        file_segment.range().toString(),
                        file_segment.getCurrentWriteOffset(),
                        offset,
                        state.buf->eof(),
                        state.buf->internalBuffer().size(),
                        remote_metadata ? std::to_string(remote_metadata->size) : "None",
                        expected_object_size ? std::to_string(*expected_object_size) : "None",
                        formatRemoteFileLastModified(remote_metadata));
                }

                chassert(!state.buf->hasPendingData());
                auto result = state.buf->hasPendingData();
                if (result)
                {
                    const auto write_offset = file_segment.getCurrentWriteOffset();
                    if (write_offset != static_cast<size_t>(state.buf->getPosition())
                        || write_offset != offset)
                    {
                        throw Exception(
                            ErrorCodes::LOGICAL_ERROR,
                            "Buffer's offsets mismatch after predownloading; download offset: {}, "
                            "cached buffer offset: {}, implementation buffer offset: {}, "
                            "file segment info: {}",
                            write_offset,
                            offset,
                            state.buf->getPosition(),
                            file_segment.getInfoForLog());
                    }
                }

                break;
            }

            size_t size = state.buf->buffer().size();
            chassert(size == state.buf->available());
            chassert(size <= state.bytes_to_predownload);

            ProfileEvents::increment(ProfileEvents::CachedReadBufferPredownloadedFromSourceBytes, size);
            ProfileEvents::increment(ProfileEvents::CachedReadBufferReadFromSourceBytes, size);

            std::string failure_reason;
            /// Bytes left to read from the download offset (read_until_position is exclusive).
            const size_t reserve_hint = info.read_until_position - file_segment.getCurrentWriteOffset();
            bool continue_predownload = file_segment.reserve(
                size,
                info.cache_settings.reserve_space_wait_lock_timeout_milliseconds,
                failure_reason,
                /* reserve_stat */nullptr,
                reserve_hint,
                &info.reserve_ahead);

            if (continue_predownload)
            {
                LOG_TEST(log, "Left to predownload: {}, buffer size: {}", state.bytes_to_predownload, size);

                chassert(file_segment.getCurrentWriteOffset() == static_cast<size_t>(state.buf->getPosition()));

                continue_predownload = writeCache(
                    state.buf->buffer().begin(),
                    size,
                    current_write_offset,
                    file_segment,
                    skip_cache_on_disk_failure,
                    log);

                if (continue_predownload)
                {
                    current_write_offset += size;
                    state.buf->position() += size;
                    chassert(state.bytes_to_predownload >= size);
                    state.bytes_to_predownload -= size;
                }
                else
                {
                    LOG_TEST(log, "Bypassing cache because writeCache (in predownload) method failed");
                }
            }

            if (!continue_predownload)
            {
                /// We were predownloading:
                ///                   segment{1}
                /// cache:         [_____|___________
                ///                      ^
                ///                      current_write_offset
                /// requested_range:          [__________]
                ///                           ^
                ///                           file_offset_of_buffer_end
                /// But space reservation failed.
                /// So get working and internal buffer from predownload buffer, get new download buffer,
                /// return buffer back, seek to actual position.
                /// We could reuse predownload buffer and just seek to needed position, but for now
                /// seek is only allowed once for ReadBufferForS3 - before call to nextImpl.
                /// TODO: allow seek more than once with seek avoiding.

                state.bytes_to_predownload = 0;

                /// The failed reservation (or cache write) above has already withdrawn the reader
                /// from the file segment (`FileSegment::setDownloadFailedUnlocked`), so the waiters
                /// woken up by `completePartAndResetDownloader` cannot reach it, and the buffer
                /// restore in the `SCOPE_EXIT` above and the bypass handoff (`swap`) in
                /// `readFromFileSegment` stay race-free. Withdraw it explicitly anyway (a no-op
                /// today) so that the invariant — once another thread may reuse the reader, nothing
                /// here may touch it — does not silently depend on that distant reset.
                file_segment.resetRemoteFileReader();
                file_segment.completePartAndResetDownloader();
                chassert(file_segment.state() == FileSegment::State::PARTIALLY_DOWNLOADED_NO_CONTINUATION);

                LOG_TEST(log, "Bypassing cache for {}", file_segment.getInfoForLog());

                ProfileEvents::increment(ProfileEvents::CachedReadBufferCacheWriteStopped);
                state.read_type = ReadType::REMOTE_FS_READ_BYPASS_CACHE;

                LOG_DEBUG(
                    log,
                    "Predownload failed because of space limit ({}). "
                    "Will read from remote filesystem starting from offset: {}",
                    failure_reason, offset);

                return false;
            }
        }
    }
    return true;
}

void CachedOnDiskReadBufferFromFile::updateReadStateIfNeeded(
    FileSegment & file_segment,
    size_t offset,
    ReadFromFileSegmentStatePtr & state,
    ReadInfo & info,
    size_t file_size_,
    LoggerPtr log)
{
    if (state->read_type == ReadType::CACHED && file_segment.state() != FileSegment::State::DOWNLOADED)
    {
        /// If current read_type is ReadType::CACHED and file segment is not DOWNLOADED,
        /// it means the following case, e.g. we started from CacheReadBuffer and continue with RemoteFSReadBuffer.
        ///                  segment{k}
        /// cache:           [______|___________]
        ///                         ^
        ///                         current_write_offset
        /// requested_range:    [__________
        ///                     ^
        ///                     offset

        if (offset >= file_segment.getCurrentWriteOffset())
            state = prepareReadFromFileSegmentState(file_segment, offset, info, file_size_, log);
    }
    else if (state->read_type == ReadType::REMOTE_FS_READ_AND_PUT_IN_CACHE)
    {
        /**
        * ReadType::REMOTE_FS_READ_AND_PUT_IN_CACHE means that on previous prepareReadFromFileSegmentState() call
        * current buffer successfully called file_segment->getOrSetDownloader() and became a downloader
        * for this file segment. However, the downloader's term has a lifespan of 1 nextImpl() call,
        * e.g. downloader reads buffer_size byte and calls completePartAndResetDownloader() and some other
        * thread can become a downloader if it calls getOrSetDownloader() faster.
        *
        * So downloader is committed to download only buffer_size bytes and then is not a downloader anymore,
        * because there is no guarantee on a higher level, that current buffer will not disappear without
        * being destructed till the end of query or without finishing the read range, which he was supposed
        * to read by marks range given to him. Therefore, each nextImpl() call, in case of
        * READ_AND_PUT_IN_CACHE, starts with getOrSetDownloader().
        */

        /// Release the old state (and thus our reference to the possibly-reused remote reader that
        /// belonged to the previous downloader term) before re-electing a downloader. Otherwise, if
        /// `prepareReadFromFileSegmentState` below throws, `state->buf` would still point at a reader
        /// that another thread may now own as the new downloader, and the diagnostics in
        /// `nextImplStep`'s SCOPE_EXIT (`getInfoForLog`) would read it concurrently — a data race.
        state.reset();
        state = prepareReadFromFileSegmentState(file_segment, offset, info, file_size_, log);
    }
}

bool CachedOnDiskReadBufferFromFile::updateImplementationBufferIfNeeded()
{
    chassert(!info.file_segments->empty());
    auto & file_segment = info.file_segments->front();
    const auto & current_read_range = file_segment.range();

    chassert(current_read_range.left <= file_offset_of_buffer_end);
    chassert(!file_segment.isDownloader(), getInfoForLog());

    if (file_offset_of_buffer_end > current_read_range.right)
        return completeFileSegmentAndGetNext();

    updateReadStateIfNeeded(file_segment, file_offset_of_buffer_end, state, info, getFileSize(), log);
    return true;
}

bool CachedOnDiskReadBufferFromFile::writeCache(
    char * data,
    size_t size,
    size_t offset,
    FileSegment & file_segment,
    bool skip_on_disk_failure,
    LoggerPtr log)
{
    Stopwatch watch(CLOCK_MONOTONIC);

    try
    {
        file_segment.write(data, size, offset);
    }
    catch (ErrnoException & e)
    {
        int code = e.getErrno();
        if (isNoSpaceLeftOnDevice(code))
        {
            LOG_INFO(log, "Insert into cache is skipped due to insufficient disk space. ({})", e.displayText());
            chassert(file_segment.state() == FileSegment::State::PARTIALLY_DOWNLOADED_NO_CONTINUATION);
            return false;
        }
        chassert(file_segment.state() == FileSegment::State::PARTIALLY_DOWNLOADED_NO_CONTINUATION);
        if (skip_on_disk_failure)
        {
            LOG_ERROR(log, "Insert into cache is skipped due to disk IO error. ({})", e.displayText());
            return false;
        }
        throw Exception(ErrorCodes::CACHE_CANNOT_WRITE_TO_CACHE_DISK,
            "Filesystem cache disk IO error (errno {}): {}. "
            "Consider setting skip_cache_on_disk_failure=true in cache config.",
            code, e.displayText());
    }

    watch.stop();
    auto elapsed = watch.elapsedMicroseconds();
    ProfileEvents::increment(ProfileEvents::CachedReadBufferCacheWriteMicroseconds, elapsed);
    ProfileEvents::increment(ProfileEvents::CachedReadBufferCacheWriteBytes, size);

    return true;
}

bool CachedOnDiskReadBufferFromFile::nextImpl()
{
    try
    {
        return nextImplStep();
    }
    catch (Exception & e)
    {
        e.addMessage("Cache info: {}", nextimpl_step_log_info);
        throw;
    }
}

bool CachedOnDiskReadBufferFromFile::nextImplStep()
{
    chassert(
        file_offset_of_buffer_end <= info.read_until_position,
        fmt::format("file_offset_of_buffer_end {}, read_until_position {}",
                    file_offset_of_buffer_end, info.read_until_position));

    if (file_offset_of_buffer_end == info.read_until_position)
        return false;

    if (!initialized)
        initialize();

    if (info.file_segments->empty() && !nextFileSegmentsBatch())
        return false;

    chassert(!internal_buffer.empty());
    const size_t original_buffer_size = internal_buffer.size();
    if (!original_buffer_size)
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Internal buffer cannot be empty (use external buffer: {}; {})",
            use_external_buffer, getInfoForLog());
    }

    bool implementation_buffer_can_be_reused = false;
    /// Number of in-flight exceptions when this scope is entered. Comparing the count at scope exit
    /// against this baseline tells us whether *this* scope is unwinding because of a new exception, as
    /// opposed to merely running while some outer exception is being unwound. The latter happens, for
    /// example, when a read here is triggered from a destructor during rollback (e.g.
    /// `MergeTreeData::Transaction::~Transaction`): a bare `std::uncaught_exceptions() > 0` would then
    /// misfire and wrongly treat a successful read as a failure.
    const auto uncaught_exceptions_on_entry = std::uncaught_exceptions();
    SCOPE_EXIT({
        try
        {
            /// Save state of current file segment before it is completed. But we'll use it only if exception happened.
            if (std::uncaught_exceptions() > uncaught_exceptions_on_entry)
                nextimpl_step_log_info = getInfoForLog();

            chassert(!internal_buffer.empty());
            chassert(internal_buffer.begin());

            if (info.file_segments->empty())
                return;

            auto & file_segment = info.file_segments->front();

            const bool could_be_downloader
                = !state || state->read_type != ReadType::CACHED || std::uncaught_exceptions() > uncaught_exceptions_on_entry;

            if (could_be_downloader && file_segment.isDownloader())
            {
                if (!implementation_buffer_can_be_reused)
                    file_segment.resetRemoteFileReader();
                else if (state && state->read_type == ReadType::REMOTE_FS_READ_AND_PUT_IN_CACHE)
                    state->buf.reset();

                file_segment.completePartAndResetDownloader();
            }

            if (use_external_buffer && !internal_buffer.empty())
                internal_buffer.resize(original_buffer_size);

            chassert(!file_segment.isDownloader(), "!isDownloader() failed in scope exit: " + getInfoForLog());
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    });

    if (state)
    {
        bool can_read_further = updateImplementationBufferIfNeeded();
        if (!can_read_further)
            return false;
    }
    else
    {
        state = prepareReadFromFileSegmentState(info.file_segments->front(), file_offset_of_buffer_end, info, getFileSize(), log);
        info.file_segments->front().increasePriority();
    }

    auto & file_segment = info.file_segments->front();
    const auto & current_read_range = file_segment.range();

    if (use_external_buffer && state->read_type == ReadType::CACHED)
    {
        /// We allocate buffers not less than 1M so that s3 requests will not be too small. But the same buffers (members of AsynchronousReadIndirectBufferFromRemoteFS)
        /// are used for reading from files. Some of these readings are fairly small and their performance degrade when we use big buffers (up to ~20% for queries like Q23 from ClickBench).
        if (info.local_fs_buffer_size && info.local_fs_buffer_size < internal_buffer.size())
            internal_buffer.resize(info.local_fs_buffer_size);

        /// It would make sense to reduce buffer size to what is left to read
        /// (when we read the last segment) regardless of the read_type.
        /// But we have to use big enough buffers when we [pre]download segments
        /// to amortize netw and FileCache overhead (space reservation and relevant locks).
        if (info.file_segments->size() == 1)
        {
            const size_t remaining_size_to_read
                = std::min(current_read_range.right, info.read_until_position - 1) - file_offset_of_buffer_end + 1;
            const size_t new_buf_size = std::min(internal_buffer.size(), remaining_size_to_read);

            chassert((internal_buffer.size() >= new_buf_size) && (new_buf_size > 0));
            internal_buffer.resize(nextimpl_working_buffer_offset + new_buf_size);
        }
    }

    if (internal_buffer.empty())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "CachedOnDiskReadBufferFromFile::nextImplStep: internal_buffer is empty. "
            "use_external_buffer={}, file_offset={}, read_type={}, "
            "file_segment={}, source_path={}",
            use_external_buffer, file_offset_of_buffer_end,
            toString(state->read_type),
            info.file_segments->front().range().toString(),
            info.source_file_path);

    state->buf->set(internal_buffer.begin(), internal_buffer.size());
    size_t size = 0;
    {
        /// See the note on `uncaught_exceptions_on_entry` above: this frame may be running while an
        /// outer exception is being unwound (e.g. a cached read issued from a destructor during
        /// rollback). Detect whether `readFromFileSegment` itself throws by comparing the in-flight
        /// exception count against the value captured just before the call, not against zero.
        const auto uncaught_exceptions_before_read = std::uncaught_exceptions();
        SCOPE_EXIT({
            /// On normal completion we still exclusively own `state->buf`: either we are the segment's
            /// downloader for a `REMOTE_FS_READ_AND_PUT_IN_CACHE` read (downloader ownership is only
            /// released later, at the end of `nextImplStep`), or it is a non-shared
            /// `REMOTE_FS_READ_BYPASS_CACHE`/`CACHED` reader. So it is safe to un-borrow our
            /// `internal_buffer` from it here.
            ///
            /// If `readFromFileSegment` threw, it may have already released downloader ownership of the
            /// shared remote reader while `state->buf` still points at it: the predownload,
            /// `PARTIALLY_DOWNLOADED_NO_CONTINUATION` and bypass paths call
            /// `completePartAndResetDownloader`/`setDownloadFinishedWithoutContinuation` before swapping
            /// in a bypass buffer, and any later call there can throw. Once ownership is released,
            /// another reader can pick up the same reader (`FileSegment::extractRemoteFileReader` /
            /// `getRemoteFileReader`) and start mutating it. Touching it here (`set`) — or reading it in
            /// the `getInfoForLog` diagnostics of the enclosing `SCOPE_EXIT` — would then be a data
            /// race, so on the exception path drop our reference to it instead.
            if (std::uncaught_exceptions() > uncaught_exceptions_before_read)
                state.reset();
            else
                state->buf->set(nullptr, 0);
        });

        size = readFromFileSegment(
            file_segment,
            file_offset_of_buffer_end,
            getFileSize(),
            *state,
            info,
            implementation_buffer_can_be_reused,
            skip_cache_on_disk_failure,
            log);

        chassert(state->buf->buffer().begin() == internal_buffer.begin());
        chassert(state->buf->available() == size);
    }

    /// We don't support state.buf implementations that use nextimpl_working_buffer_offset.
    chassert(!nextimpl_working_buffer_offset);

    if (size)
        file_offset_of_buffer_end += size;

    setWorkingBufferFromInternal();
    working_buffer.resize(size);

    /// The reader stays in the segment, so drop our reference before the next downloader can take it over.
    if (state->read_type == ReadType::REMOTE_FS_READ_AND_PUT_IN_CACHE)
        state->buf.reset();
    if (state->read_type != ReadType::CACHED && file_segment.isDownloader())
        file_segment.completePartAndResetDownloader();

    chassert(!file_segment.isDownloader(), "!isDownloader() failed in the end of nextImpl: " + getInfoForLog());

    if (file_offset_of_buffer_end > current_read_range.right)
        completeFileSegmentAndGetNext();

    return size;
}

size_t CachedOnDiskReadBufferFromFile::readFromFileSegment(
    FileSegment & file_segment,
    size_t offset,
    size_t file_size_,
    ReadFromFileSegmentState & state,
    ReadInfo & info,
    bool & implementation_buffer_can_be_reused,
    bool skip_cache_on_disk_failure,
    LoggerPtr log)
{
    if (info.cache_settings.verbose_logging)
        LOG_TEST(log, "Reading file segment: {}", getInfoForLog(&state, info, offset));

    const auto & current_read_range = file_segment.range();
    chassert(current_read_range.contains(offset));

    /// Park the CPU lease during the read; a cache hit parks only briefly
    CPULeaseParkGuard cpu_park;

    size_t size = 0;
    if (state.bytes_to_predownload)
    {
        if (!predownloadForFileSegment(file_segment, offset, state, info, skip_cache_on_disk_failure, log))
        {
            chassert(!state.buf->available());
            chassert(state.read_type == ReadType::REMOTE_FS_READ_BYPASS_CACHE);

            auto buf = getRemoteReadBuffer(file_segment, offset, ReadType::REMOTE_FS_READ_BYPASS_CACHE, info);
            buf->setReadUntilPosition(file_segment.range().right + 1); /// [..., range.right]
            buf->seek(offset, SEEK_SET);
            buf->swap(*state.buf);
            state.buf = buf;

            chassert(!state.buf->internalBuffer().empty());
        }
    }

#ifdef DEBUG_OR_SANITIZER_BUILD
    chassert(state.buf->available() == 0);
    if (state.read_type != ReadType::CACHED)
        chassert(state.buf->getFileOffsetOfBufferEnd() == offset);
#endif

    auto do_download = state.read_type == ReadType::REMOTE_FS_READ_AND_PUT_IN_CACHE;
    /// Debug-only check to avoid taking the file segment lock on the hot cache-hit path.
    /// In release builds FileSegment::write and FileSegment::reserve still throw
    /// if the caller is not the downloader.
    chassert(
        do_download == file_segment.isDownloader(),
        fmt::format("Incorrect segment state. Having read type: {}, file segment info: {}",
                    toString(state.read_type), file_segment.getInfoForLog()));

    if (!size)
    {
#ifdef DEBUG_OR_SANITIZER_BUILD
        if (state.read_type == ReadType::CACHED)
        {
            size_t cache_file_size = getFileSizeFromReadBuffer(*state.buf);
            if (cache_file_size == 0)
            {
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Attempt to read from an empty cache file: {} (just before actual read)",
                    cache_file_size);
            }
        }
        else
        {
            chassert(offset == static_cast<size_t>(state.buf->getFileOffsetOfBufferEnd()));
        }
        chassert(!state.buf->hasPendingData());
#endif

        Stopwatch watch(CLOCK_MONOTONIC);

        if (state.buf->internalBuffer().empty())
        {
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Internal buffer cannot be empty (use external buffer: {}; {})",
                info.use_external_buffer, getInfoForLog(&state, info, offset));
        }

        if (state.read_type == ReadType::CACHED)
        {
            /// The bytes after the write offset can belong to an append in progress: a read that overlaps it
            /// can see the new file size, but not the data yet.
            const size_t write_offset = file_segment.getCurrentWriteOffset();
            chassert(offset < write_offset);
            if (write_offset - offset < state.buf->internalBuffer().size())
                state.buf->set(state.buf->internalBuffer().begin(), write_offset - offset);
        }

        auto result = state.buf->next();

        watch.stop();
        auto elapsed = watch.elapsedMicroseconds();

        chassert(state.buf->position() == state.buf->buffer().begin());

        if (result)
        {
            size = state.buf->buffer().size();
        }

        if (state.read_type == ReadType::CACHED)
        {
            ProfileEvents::increment(ProfileEvents::CachedReadBufferReadFromCacheHits);
            ProfileEvents::increment(ProfileEvents::CachedReadBufferReadFromCacheBytes, size);
            ProfileEvents::increment(ProfileEvents::CachedReadBufferReadFromCacheMicroseconds, elapsed);
        }
        else
        {
            ProfileEvents::increment(ProfileEvents::CachedReadBufferReadFromCacheMisses);
            ProfileEvents::increment(ProfileEvents::CachedReadBufferReadFromSourceBytes, size);
            ProfileEvents::increment(ProfileEvents::CachedReadBufferReadFromSourceMicroseconds, elapsed);
        }
    }

    if (size)
    {
        chassert(state.buf->available());
        bool download_current_segment_succeeded = false;
        if (do_download)
        {
            chassert(
                offset + size - 1 <= file_segment.range().right,
                fmt::format("Offset: {}, size: {}, file segment range: {}, impl offset: {}", offset, size, file_segment.range().toString(), state.buf->getPosition()));

            std::string failure_reason;
            /// Bytes left to read from the download offset (read_until_position is exclusive).
            const size_t reserve_hint = info.read_until_position - offset;
            bool success = file_segment.reserve(
                size,
                info.cache_settings.reserve_space_wait_lock_timeout_milliseconds,
                failure_reason,
                /* reserve_stat */nullptr,
                reserve_hint,
                &info.reserve_ahead);

            if (success)
            {
                chassert(file_segment.getCurrentWriteOffset() == static_cast<size_t>(state.buf->getPosition()));

                success = writeCache(state.buf->buffer().begin(), size, offset, file_segment, skip_cache_on_disk_failure, log);
                if (success)
                {
                    chassert(file_segment.getCurrentWriteOffset() <= file_segment.range().right + 1);
                    chassert(
                        /* last_file_segment */info.file_segments->size() == 1
                        || file_segment.getCurrentWriteOffset() == state.buf->getFileOffsetOfBufferEnd());

                    LOG_TEST(log, "Successfully written {} bytes", size);
                    download_current_segment_succeeded = true;

                    // The state.buf is valid and positioned correctly (at file_segment->getCurrentWriteOffset()).
                    // Later reads for this file segment can reuse it.
                    // (It's reusable even if we don't reach the swap(*state.buf) below,
                    // because the reuser must assign state.buf's buffer anyway.)
                    implementation_buffer_can_be_reused = true;
                }
                else
                    LOG_TRACE(log, "Bypassing cache because writeCache method failed");
            }
            else
                LOG_DEBUG(log, "No space left in cache to reserve {} bytes, reason: {}, "
                          "will continue without cache download", size, failure_reason);

            if (!success)
            {
                ProfileEvents::increment(ProfileEvents::CachedReadBufferCacheWriteStopped);
                state.read_type = ReadType::REMOTE_FS_READ_BYPASS_CACHE;
                chassert(file_segment.state() == FileSegment::State::PARTIALLY_DOWNLOADED_NO_CONTINUATION);
            }
        }

        /// - If last file segment was read from remote fs, then we read up to segment->range().right,
        /// but the requested right boundary could be
        /// segment->range().left < requested_right_boundary <  segment->range().right.
        /// Therefore need to resize to a smaller size. And resize must be done after write into cache.
        /// - If last file segment was read from local fs, then we could read more than
        /// file_segemnt->range().right, so resize is also needed.
        if (info.file_segments->size() == 1)
        {
            size_t remaining_size_to_read = std::min(current_read_range.right, info.read_until_position - 1) - offset + 1;

            if (info.cache_settings.verbose_logging)
                LOG_TEST(log, "Remaining size to read: {}, read: {}. Resizing buffer to {}",
                         remaining_size_to_read, size, state.buf->offset() + std::min(size, remaining_size_to_read));

            if (size > remaining_size_to_read)
            {
                size = remaining_size_to_read;
                chassert(state.buf->buffer().size() >= size);
                state.buf->buffer().resize(size);
            }
        }

        /// Only cache hits count for the efficiency window.
        if (state.read_type == ReadType::CACHED)
            file_segment.markRead(offset, size);

        if (do_download && download_current_segment_succeeded)
            chassert(file_segment.getCurrentWriteOffset() >= offset + size);

        chassert(
            offset + size <= info.read_until_position,
            fmt::format("Expected {} <= {} (size: {}, read range: {}, hold file segments: {} ({}))",
                        offset + size, info.read_until_position, size, current_read_range.toString(),
                        info.file_segments->size(), info.file_segments->toString(true)));
    }

    if (size)
        chassert(state.buf->available());

    if (size == 0 && offset + size < info.read_until_position)
    {
        size_t cache_file_size = getFileSizeFromReadBuffer(*state.buf);
        auto cache_file_path = getFileNameFromReadBuffer(*state.buf);

        std::string download_finished_time;
        if (file_segment.isDownloaded())
        {
            WriteBufferFromString buf{download_finished_time};
            writeDateTimeText(file_segment.getFinishedDownloadTime(), buf);
        }
        else
            download_finished_time = "None";

        std::optional<RemoteFileMetadata> remote_metadata;
        std::optional<size_t> impl_read_until_position;
        std::optional<std::string> impl_read_stop_reason;
        if (state.read_type != ReadType::CACHED)
        {
            remote_metadata = state.buf->getRemoteFileMetadata();

#if USE_AWS_S3
            if (const auto * s3_buf = dynamic_cast<const ReadBufferFromS3 *>(state.buf.get()))
            {
                impl_read_until_position = s3_buf->getReadUntilPosition();
                impl_read_stop_reason = s3_buf->getStopReason();
            }
#endif
        }

        if (remote_metadata.has_value() && remote_metadata->size == offset)
        {
            /// The remote object is smaller than file_size_ indicated, e.g. the object was
            /// overwritten with shorter content between listing and reading. This downloader
            /// will not continue: release the segment so other readers waiting on it can take
            /// over, then fail with a regular CANNOT_READ_ALL_DATA -- retryable while the object
            /// is being concurrently replaced, and (unlike a LOGICAL_ERROR) it does not alert as a
            /// server bug. The predownloadForFileSegment and readBigAt paths fail the same way.
            if (file_segment.isDownloader())
            {
                /// Withdraw the shared remote reader before releasing the segment.
                /// `setDownloadFinishedWithoutContinuation` publishes `PARTIALLY_DOWNLOADED_NO_CONTINUATION`
                /// and wakes up the waiters, and from that moment another thread could take the
                /// still-registered reader (`FileSegment::extractRemoteFileReader` is only state-gated,
                /// not downloader-gated) and start mutating it, while `state.buf` still points at it --
                /// the outer `SCOPE_EXIT` diagnostics in `nextImplStep`/`readBigAt` (and, in `readBigAt`,
                /// the reader still borrowing the caller's `to` buffer) would then race on it. After the
                /// withdrawal we own the reader exclusively. Mirrors `predownloadForFileSegment`.
                file_segment.resetRemoteFileReader();
                file_segment.setDownloadFinishedWithoutContinuation();
            }
            throw Exception(
                ErrorCodes::CANNOT_READ_ALL_DATA,
                "Remote object was truncated between listing and reading: "
                "read until offset {} but expected to read until position {}. "
                "Actual object size {}, expected object size {}, last modified {}, stop reason: {}. "
                "Current file segment: {}",
                offset, info.read_until_position, remote_metadata->size, file_size_,
                formatRemoteFileLastModified(remote_metadata),
                impl_read_stop_reason ? *impl_read_stop_reason : "None",
                file_segment.getInfoForLog());
        }

        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Having zero bytes, but range is not finished: "
            "file offset: {}, "
            "read bytes: {}, "
            "object size: {}, "
            "object last modified: {}, "
            "expected object size: {}, "
            "reading until: {}, "
            "read type: {}, "
            "impl read stop reason: {}, "
            "impl working buffer size: {}, "
            "impl internal buffer size: {}, "
            "impl available: {}, "
            "impl offset: {}, "
            "impl last position: {}, "
            "impl eof: {}, "
            "finished download time: {}, "
            "cache file size: {}, "
            "cache file path: {}, "
            "remaining file segments: {}, "
            "current file segment: {}",
            offset + size,
            size,
            remote_metadata ? std::to_string(remote_metadata->size) : "None",
            formatRemoteFileLastModified(remote_metadata),
            file_size_,
            info.read_until_position,
            toString(state.read_type),
            impl_read_stop_reason ? *impl_read_stop_reason : "None",
            state.buf->buffer().size(),
            state.buf->internalBuffer().size(),
            state.buf->available(),
            state.buf->getFileOffsetOfBufferEnd(),
            impl_read_until_position ? std::to_string(*impl_read_until_position) : "None",
            state.buf->eof(),
            download_finished_time,
            cache_file_size ? std::to_string(cache_file_size) : "None",
            cache_file_path,
            info.file_segments->size(),
            file_segment.getInfoForLog());
    }

    if (info.cache_settings.verbose_logging)
        LOG_TEST(log, "Read {} bytes (buffer size: {}). Read info: {}",
                 size, state.buf->internalBuffer().size(), getInfoForLog(&state, info, offset + size));

    return size;
}

size_t CachedOnDiskReadBufferFromFile::readBigAt(
    char * to,
    size_t n,
    size_t range_begin,
    const std::function<bool(size_t)> & progress_callback) const
{
    /// The cache does not accept empty ranges or ranges past the end of the file.
    if (n == 0)
        return 0;

    /// Use the mutex-protected getter, not the lazily initialized file_size member:
    /// readBigAt may run concurrently with the sequential read path.
    const size_t object_size = const_cast<CachedOnDiskReadBufferFromFile &>(*this).getFileSize();

    if (range_begin >= object_size)
        return 0;
    n = std::min(n, object_size - range_begin);

    ReadInfo current_info(
        info.cache_key, info.source_file_path, info.implementation_buffer_creator,
        info.use_external_buffer, info.cache_settings, info.local_fs_buffer_size,
        /* read_until_position */range_begin + n, info.local_throttler);
    current_info.io_scheduling = info.io_scheduling;

    if (info.cache_settings.temp_cache_only)
    {
        current_info.file_segments = cache->getDownloadedContiguousOrEmpty(
            info.cache_key,
            /* offset */range_begin,
            /* size */n,
            origin.user_id);

        if (current_info.file_segments->empty())
            throwTemporaryDataNotInCache(range_begin, range_begin + n, info.cache_key);
    }
    else if (info.cache_settings.read_if_exists_otherwise_bypass)
    {
        current_info.file_segments = cache->get(
            info.cache_key,
            /* offset */range_begin,
            /* size */n,
            /* batch_size */0,
            origin.user_id);
    }
    else
    {
        CreateFileSegmentSettings create_settings(FileSegmentKind::Regular);
        current_info.file_segments = cache->getOrSet(
            info.cache_key,
            /* offset */range_begin,
            /* size */n,
            object_size,
            create_settings,
            /* batch_size */0,
            origin,
            info.cache_settings.boundary_alignment);
        current_info.file_segments->setIOSchedulingSettings(current_info.io_scheduling);
    }

    if (current_info.file_segments->empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No file segments");

    LOG_TEST(
        log, "ReadBigAt() at offset {} size {} file segments {}",
        range_begin, n, current_info.file_segments->size());

    size_t read_bytes = 0;
    size_t offset = range_begin;
    bool cancelled = false;
    bool implementation_buffer_can_be_reused = false;
    ReadFromFileSegmentStatePtr current_state;

    /// See the note in `nextImplStep`: distinguish an exception thrown by this scope from an outer
    /// exception being unwound through it (e.g. a cached read issued from a destructor during
    /// rollback) by comparing against the count captured on entry, not against zero.
    const auto uncaught_exceptions_on_entry = std::uncaught_exceptions();
    SCOPE_EXIT({
        if (current_info.file_segments->empty())
            return;

        auto & file_segment = current_info.file_segments->front();
        if (file_segment.isDownloader())
        {
            /// Mirror the outer-cleanup invariant of `nextImplStep`: withdraw the shared remote reader
            /// from the segment before releasing downloader ownership. If `readFromFileSegment` threw,
            /// the inner `SCOPE_EXIT` below left the reader still borrowing the caller's `to` buffer (it
            /// only un-borrows via `set(nullptr, 0)` on normal completion). Once `completePartAndResetDownloader`
            /// releases us as downloader on the `PARTIALLY_DOWNLOADED_NO_CONTINUATION` path, a bypass waiter
            /// could `extractRemoteFileReader` that still-borrowing reader and race on (and outlive) the
            /// stale `to` buffer. Detaching it here keeps the reader exclusively ours until it is dropped.
            if (std::uncaught_exceptions() > uncaught_exceptions_on_entry || !implementation_buffer_can_be_reused)
                file_segment.resetRemoteFileReader();
            else
                current_state.reset();

            file_segment.completePartAndResetDownloader();
        }
    });

    while (!cancelled && read_bytes < n)
    {
        if (current_info.file_segments->empty())
        {
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Unexpected end of file segments. Offset: {}, read: {}/{}",
                offset, read_bytes, n);
        }

        auto & file_segment = current_info.file_segments->front();

        const size_t file_segment_end_non_included = file_segment.range().right + 1;
        chassert(offset <= file_segment_end_non_included);
        if (offset == file_segment_end_non_included)
        {
            current_info.cache_file_reader.reset();
            current_state.reset();
            current_info.file_segments->completeAndPopFront(
                info.cache_settings.allow_background_download,
                /* force_shrink_to_downloaded_size */false);
            continue;
        }

        chassert(
            file_segment.range().contains(offset),
            fmt::format("Current offset: {}, file segment: {}", offset, file_segment.getInfoForLog()));

        if (current_state)
        {
            /// Unlike the `nextImpl` path, which completes the downloaded part and releases
            /// downloader ownership after every step, `readBigAt` stays the downloader until the
            /// whole call completes. So after a partial read of a segment (e.g. the remote object
            /// turned out to be shorter than expected) this frame is still the segment's downloader,
            /// and re-electing a downloader through `updateReadStateIfNeeded` would be a logical
            /// error: `prepareReadFromFileSegmentState` may only be called by a non-downloader (on
            /// a DOWNLOADING segment it would wait for the downloader -- ourselves -- to make
            /// progress). The current state is intact and positioned at the current download
            /// offset, so continue reading with it: the next `readFromFileSegment` either reads
            /// further or, if the source is exhausted, reports the truncation.
            if (!file_segment.isDownloader())
                updateReadStateIfNeeded(file_segment, offset, current_state, current_info, object_size, log);
        }
        else
        {
            file_segment.increasePriority();
            current_state = prepareReadFromFileSegmentState(
                file_segment,
                offset,
                current_info,
                object_size,
                log);
        }

        [[maybe_unused]] size_t remaining_size_in_file_segment = file_segment.range().right - offset + 1;
        current_state->buf->set(to + read_bytes, n - read_bytes);
        /// See the note in `nextImplStep`: detect an exception thrown by `readFromFileSegment` itself
        /// (as opposed to an outer exception being unwound through this frame) by comparing against the
        /// count captured just before the call, not against zero.
        const auto uncaught_exceptions_before_read = std::uncaught_exceptions();
        SCOPE_EXIT({
            /// See the matching comment in `nextImplStep`: if `readFromFileSegment` threw, it may have
            /// released downloader ownership of the shared remote reader while `current_state->buf`
            /// still points at it, so another thread may now own and mutate it. Only un-borrow our
            /// buffer on normal completion, when we still exclusively own the reader.
            if (std::uncaught_exceptions() <= uncaught_exceptions_before_read)
                current_state->buf->set(nullptr, 0);
        });

        const auto size = readFromFileSegment(
            file_segment,
            offset,
            object_size,
            *current_state,
            current_info,
            implementation_buffer_can_be_reused,
            skip_cache_on_disk_failure,
            log);

        if (current_info.cache_settings.verbose_logging)
            LOG_TEST(
                log, "ReadBigAt() read {} bytes at offset: {}. Total: {}/{}",
                size, offset, read_bytes + size, n);

        offset += size;
        read_bytes += size;

        chassert(read_bytes <= n);
        chassert(
            offset <= file_segment.range().right + 1,
            fmt::format(
                "Offset: {}, size: {}, remaining size in file segment: {}, file segment: {}",
                offset, size, remaining_size_in_file_segment, file_segment.getInfoForLog()));

        if (!size)
        {
            /// A truncated remote object (overwritten with shorter content between listing and
            /// reading) is handled in readFromFileSegment, which throws CANNOT_READ_ALL_DATA before
            /// returning here. Reaching this point with a zero-sized read is therefore unexpected.
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Cannot read all data. Offset: {} (initial offset: {}), read bytes {}/{}",
                offset, range_begin, read_bytes, n);
        }

        if (progress_callback)
            cancelled = progress_callback(size);
    }

    return read_bytes;
}

off_t CachedOnDiskReadBufferFromFile::seek(off_t offset, int whence)
{
    if (offset == getPosition() && whence == SEEK_SET)
        return offset;

    if (initialized && !allow_seeks_after_first_read)
    {
        throw Exception(
            ErrorCodes::CANNOT_SEEK_THROUGH_FILE,
            "Seek is allowed only before first read attempt from the buffer. "
            "Current offset {}, seek offset: {}", file_offset_of_buffer_end, offset);
    }

    if (whence == SEEK_SET && offset < 0)
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Seek position is out of bound: {}", offset);

    size_t new_pos = static_cast<size_t>(offset);

    if (allow_seeks_after_first_read)
    {
        if (whence != SEEK_SET && whence != SEEK_CUR)
        {
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Expected SEEK_SET or SEEK_CUR as whence");
        }

        if (whence == SEEK_CUR)
        {
            /// Keep the target signed until it is checked, so that a backward seek past the start cannot wrap around.
            off_t target = 0;
            if (common::addOverflow(static_cast<off_t>(file_offset_of_buffer_end) - (working_buffer.end() - pos), offset, target) || target < 0)
                throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Seek position is out of bound: {} {:+}", file_offset_of_buffer_end - (working_buffer.end() - pos), offset);
            new_pos = static_cast<size_t>(target);
        }

        if (new_pos + (working_buffer.end() - pos) == file_offset_of_buffer_end)
            return new_pos;

        if (file_offset_of_buffer_end - working_buffer.size() <= new_pos && new_pos <= file_offset_of_buffer_end)
        {
            pos = working_buffer.end() - file_offset_of_buffer_end + new_pos;
            chassert(pos >= working_buffer.begin());
            chassert(pos <= working_buffer.end());
            return new_pos;
        }
    }
    else if (whence != SEEK_SET)
    {
        throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Only SEEK_SET allowed");
    }

    resetWorkingBuffer();
    first_offset = file_offset_of_buffer_end = new_pos;

    info.reset();
    info.reserve_ahead.reset();
    state.reset();
    initialized = false;

    LOG_TEST(log, "Reset state for seek to position {} (allow_seeks_after_first_reader = {})", new_pos, allow_seeks_after_first_read);

    return new_pos;
}

size_t CachedOnDiskReadBufferFromFile::getRemainingSizeToRead()
{
    /// Last position should be guaranteed to be set, as at least we always know file size.
    if (!info.read_until_position)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Last position was not set");

    /// On this level should be guaranteed that read size is non-zero.
    if (file_offset_of_buffer_end > info.read_until_position)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Read boundaries mismatch. Expected {} < {}",
            file_offset_of_buffer_end, info.read_until_position);

    return info.read_until_position - file_offset_of_buffer_end;
}

void CachedOnDiskReadBufferFromFile::setReadUntilPosition(size_t position)
{
    if (initialized && !allow_seeks_after_first_read)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Method `setReadUntilPosition()` not allowed");

    if (info.read_until_position == position)
        return;

    file_offset_of_buffer_end = getPosition();
    resetWorkingBuffer();

    info.reset();
    state.reset();
    initialized = false;

    info.read_until_position = position;
    LOG_TEST(log, "Set read_until_position to {}", info.read_until_position);
}

void CachedOnDiskReadBufferFromFile::setReadUntilEnd()
{
    setReadUntilPosition(getFileSize());
}

void CachedOnDiskReadBufferFromFile::setReadBounds(size_t left, size_t right)
{
    if (left < right)
        info.read_bounds.emplace(left, right - 1);
}

void CachedOnDiskReadBufferFromFile::setIOSchedulingSettings(const IOSchedulingSettings & io_scheduling)
{
    if (state && state->buf)
        state->buf->setIOSchedulingSettings({});
    if (info.remote_file_reader)
        info.remote_file_reader->setIOSchedulingSettings({});

    /// Completes the file segments and destroys the readers while the previous links are valid.
    file_offset_of_buffer_end = getPosition();
    resetWorkingBuffer();
    info.reset();
    state.reset();
    initialized = false;

    info.io_scheduling = io_scheduling;
}

off_t CachedOnDiskReadBufferFromFile::getPosition()
{
    return file_offset_of_buffer_end - available();
}

std::string CachedOnDiskReadBufferFromFile::getInfoForLog()
{
    return getInfoForLog(state.get(), info, file_offset_of_buffer_end);
}

std::string CachedOnDiskReadBufferFromFile::getInfoForLog(
    const ReadFromFileSegmentState * state,
    const ReadInfo & info,
    size_t offset)
{
    WriteBufferFromOwnString wb;
    wb << "key: " << info.cache_key.toString() << ", ";
    wb << "source_path: " << info.source_file_path << ", ";
    wb << "offset: " << offset << "/" << info.read_until_position << ", ";

    if (state)
    {
        wb << "read_type: " << toString(state ? state->read_type : ReadType::NONE) << ", ";
        wb << "bytes_to_predownload: " << state->bytes_to_predownload << ", ";
        if (state->buf)
        {
            wb << "buf.available: " << state->buf->available() << ", ";
            wb << "buf.offset: " << state->buf->offset() << ", ";
            wb << "buf.size: " << state->buf->buffer().size() << ", ";
            wb << "buf.buffer_end_offset: " << state->buf->getFileOffsetOfBufferEnd() << ", ";
        }
    }

    wb << "file segments: " << info.file_segments->size();
    if (!info.file_segments->empty())
        wb << " (front: " << info.file_segments->front().getInfoForLog() << ")";

    return wb.str();
}

bool CachedOnDiskReadBufferFromFile::isSeekCheap()
{
    return !initialized || (state && state->read_type == ReadType::CACHED);
}

static bool isRangeContainedInSegments(size_t left, size_t right, const FileSegmentsHolderPtr & file_segments)
{
    if (!FileSegment::Range{file_segments->front().range().left, file_segments->back().range().right}.contains({left, right}))
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Requested range is not contained in the segments: left={}, right={}, file_segments={}",
            left,
            right,
            file_segments->toString());

    if (!file_segments->front().range().contains(left))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "There are redundant segments at the beginning of file_segments");

    const auto end_of_intersection
        = std::ranges::find_if(*file_segments, [right](const auto & segment) { return segment->range().left > right; });

    return std::all_of(
        file_segments->begin(),
        end_of_intersection,
        [right](const auto & segment)
        {
            if (right <= segment->range().right)
            {
                /// We need only a prefix of the last segment (I assume the case when file_segments size is 1 is common enough)
                return right < segment->getCurrentWriteOffset();
            }
            return segment->state() == FileSegment::State::DOWNLOADED;
        });
}

bool CachedOnDiskReadBufferFromFile::isContentCached(size_t offset, size_t size)
{
    if (!initialized)
        initialize();

    if (info.file_segments->empty())
        return false;

    /// We don't hold all the segments simultaneously, if there are more than `filesystem_cache_segments_batch_size` of them.
    /// So we need to take minimum of the following two values to determine the intersection between [offset, offset + size - 1]
    /// and the range covered by this segment currently.
    const auto right_boundary = std::min(info.file_segments->back().range().right, info.read_until_position - 1);
    return isRangeContainedInSegments(offset, std::min(offset + size - 1, right_boundary), info.file_segments);
}

bool CachedOnDiskReadBufferFromFile::isRangeCachedLocally(size_t offset, size_t size) const
{
    if (size == 0)
        return true;
    if (!cache->isInitialized())
        return false;
    /// `get` returns a DETACHED segment for a hole and for a range larger than `bypass_cache_threshold`.
    auto holder = cache->get(info.cache_key, offset, size, /* file_segments_limit */0, origin.user_id);
    for (const auto & file_segment : *holder)
    {
        const auto segment_state = file_segment->state();
        if (segment_state == FileSegment::State::DOWNLOADED)
            continue;
        /// A passive read uses only DOWNLOADED segments (see `createReadFromFileSegmentState`).
        if (info.cache_settings.read_if_exists_otherwise_bypass || segment_state == FileSegment::State::DETACHED
            || file_segment->getCurrentWriteOffset() < std::min(file_segment->range().right + 1, offset + size))
            return false;
    }
    return true;
}

}
