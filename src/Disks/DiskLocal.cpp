#include <IO/PlatformFileIO.h>
#include <base/pathToString.h>
#include <Disks/DiskLocal.h>
#include <Common/IThrottler.h>
#include <Core/Defines.h>
#include <Common/createHardLink.h>
#include <Disks/DiskFactory.h>

#include <Disks/LocalDirectorySyncGuard.h>
#include <Interpreters/Context.h>
#include <Common/filesystemHelpers.h>
#include <Common/quoteString.h>
#include <Common/atomicRename.h>
#include <Common/formatReadable.h>
#include <Disks/IO/createReadBufferFromFileBase.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadPipeline.h>
#include <Disks/loadLocalDiskConfig.h>
#include <Disks/TemporaryFileOnDisk.h>

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <memory>
#include <optional>
#include <system_error>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>

#include <Disks/IO/WriteBufferFromTemporaryFile.h>

#include <Common/randomSeed.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <pcg_random.hpp>
#include <Common/logger_useful.h>
#include <Common/ErrnoException.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <Disks/IO/CachedOnDiskWriteBufferFromFile.h>
#include <Interpreters/FileCache/FileCache.h>
#include <Interpreters/FileCache/FileCacheFactory.h>
#include <Interpreters/FileCache/FileCacheSettings.h>
#include <Core/ServerSettings.h>
#include <Common/CurrentThread.h>

#include <fmt/format.h>

// On illumos, <sys/regset.h> defines FS as a macro (x86 segment register).
// Undef it to allow use of the FS:: namespace from filesystemHelpers.h.
#ifdef FS
#  undef FS
#endif

namespace CurrentMetrics
{
    extern const Metric DiskSpaceReservedForMerge;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int UNKNOWN_ELEMENT_IN_CONFIG;
    extern const int PATH_ACCESS_DENIED;
    extern const int LOGICAL_ERROR;
    extern const int CANNOT_TRUNCATE_FILE;
    extern const int CANNOT_UNLINK;
    extern const int CANNOT_RMDIR;
    extern const int CANNOT_STAT;
}

namespace FileCacheSetting
{
    extern const FileCacheSettingsString path;
    extern const FileCacheSettingsBool cache_on_write_operations;
    extern const FileCacheSettingsBool load_metadata_asynchronously;
}

namespace ServerSetting
{
    extern const ServerSettingsString filesystem_caches_path;
}

namespace
{

std::atomic<UInt64> unsettled_file_reads{0};

FileCacheKey makeLocalFileCacheKey(const PlatformFileVersion & file_version)
{
    return FileCacheKey::fromPath(fmt::format("local:{}:{}", file_version.device_id, file_version.file_id));
}

/// Frozen clones created by `ALTER TABLE ... FREEZE` live under a `shadow` directory component.
bool isFrozenClonePath(const String & path)
{
    return std::ranges::any_of(pathFromString(path), [](const auto & component) { return component == "shadow"; });
}


bool errnoIndicatesReadOnlyDisk(int err)
{
    if (err == EROFS || err == EACCES || err == EPERM || err == ENOSPC)
        return true;
#if defined(EDQUOT)
    /// A disk quota. Not in the Windows CRT's `<errno.h>`, which has no notion of one.
    if (err == EDQUOT)
        return true;
#endif
    return false;
}

/// The source reader under the filesystem cache. The bytes it reads are copied into the cache file, so drop them from
/// the kernel page cache right after each read to avoid keeping the same data in RAM twice. Only the range that was
/// just read is dropped; the pages are clean, so this is cheap and best-effort. The destructor drops the whole range
/// from the first read to the end of the last read again, as the per-read drops are best-effort.
class DropReadPagesReadBuffer final : public ReadBufferFromFilePReadWithDescriptorsCache
{
public:
    using ReadBufferFromFilePReadWithDescriptorsCache::ReadBufferFromFilePReadWithDescriptorsCache;

#if defined(OS_LINUX)
    /// Do not drop past the last read: the next reader of this file may need the pages that the kernel has read ahead.
    ~DropReadPagesReadBuffer() override
    {
        if (first_read_offset && max_read_end > *first_read_offset)
            ::posix_fadvise(getFD(), static_cast<off_t>(*first_read_offset), static_cast<off_t>(max_read_end - *first_read_offset), POSIX_FADV_DONTNEED);
    }
#endif

protected:
    bool nextImpl() override
    {
        if (!ReadBufferFromFilePReadWithDescriptorsCache::nextImpl())
            return false;
#if defined(OS_LINUX)
        const size_t size = working_buffer.size();
        const size_t offset = file_offset_of_buffer_end - size;
        max_read_end = std::max(max_read_end, file_offset_of_buffer_end);
        if (!first_read_offset)
            first_read_offset = offset;
        ::posix_fadvise(getFD(), static_cast<off_t>(offset), static_cast<off_t>(size), POSIX_FADV_DONTNEED);
#endif
        return true;
    }

private:
    std::optional<size_t> first_read_offset;
    size_t max_read_end = 0;
};

UInt64 getTotalSpaceByName(const String & name, const String & disk_path, UInt64 keep_free_space_bytes)
{
    struct statvfs fs{};
    if (name == "default") /// for default disk we get space from path/data/
        fs = getStatVFS(pathToString(pathFromString(disk_path) / "data" / ""));
    else
        fs = getStatVFS(disk_path);
    UInt64 total_size = fs.f_blocks * fs.f_frsize;
    if (total_size < keep_free_space_bytes)
        return 0;
    return total_size - keep_free_space_bytes;
}

/// Create a directory tree and make every level it creates durable. `mkdir` only writes the new
/// entry into the parent directory, so it is the parent that has to be fsync'd; synchronizing the
/// new directory itself would persist its contents, not its own existence.
void createDirectoriesDurably(const String & path, LoggerPtr log)
{
    /// A disk root is not required to be absolute, so anchor it; only trailing separators are
    /// stripped. Do NOT normalize: `lexically_normal` resolves `..` lexically and would then name
    /// a different directory than `mkdir` touched whenever a symlink precedes `..`.
    auto anchored = pathToString(fs::absolute(pathFromString(path)));
    while (anchored.size() > 1 && anchored.back() == '/')
        anchored.pop_back();

    /// Must be collected before creating: afterwards nothing is missing any more.
    std::vector<fs::path> created_levels;
    for (fs::path p = pathFromString(anchored); !p.empty() && p != p.root_path() && !fs::exists(p); p = p.parent_path())
        created_levels.push_back(p);

    fs::create_directories(pathFromString(path));

    /// Each created level's owning parent, independently: one level's failure must not stop the
    /// others. `open(parent, O_DIRECTORY)` needs read permission while creating a subdirectory does
    /// not, so a hardened (e.g. 0311) ancestor is logged and skipped instead of failing the disk.
    for (const auto & level : created_levels)
    {
        try
        {
            LocalDirectorySyncGuard sync_guard(pathToString(level.parent_path()));
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Cannot fsync directory {} after creating {}", pathToString(level.parent_path()), pathToString(level)));
        }
    }
}

}

using DiskLocalPtr = std::shared_ptr<DiskLocal>;

class DiskLocalReservation : public IReservation
{
public:
    DiskLocalReservation(const DiskLocalPtr & disk_, UInt64 size_, UInt64 unreserved_space_)
        : disk(disk_)
        , size(size_)
        , unreserved_space(unreserved_space_)
        , metric_increment(CurrentMetrics::DiskSpaceReservedForMerge, size_)
    {}

    [[nodiscard]] UInt64 getSize() const override { return size; }
    [[nodiscard]] std::optional<UInt64> getUnreservedSpace() const override { return unreserved_space; }

    [[nodiscard]] DiskPtr getDisk(size_t i) const override
    {
        if (i != 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't use i != 0 with single disk reservation. It's a bug");
        return disk;
    }

    [[nodiscard]] Disks getDisks() const override { return {disk}; }

    void update(UInt64 new_size) override
    {
        std::lock_guard lock(disk->reservation_mutex);
        disk->reserved_bytes -= size;
        size = new_size;
        disk->reserved_bytes += size;
    }

    ~DiskLocalReservation() override
    {
        try
        {
            std::lock_guard lock(disk->reservation_mutex);
            if (disk->reserved_bytes < size)
            {
                disk->reserved_bytes = 0;
                LOG_ERROR(getLogger("DiskLocal"), "Unbalanced reservations size for disk '{}'.", disk->getName());
            }
            else
            {
                disk->reserved_bytes -= size;
            }

            if (disk->reservation_count == 0)
                LOG_ERROR(getLogger("DiskLocal"), "Unbalanced reservation count for disk '{}'.", disk->getName());
            else
                --disk->reservation_count;
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

private:
    DiskLocalPtr disk;
    UInt64 size;
    UInt64 unreserved_space;
    CurrentMetrics::Increment metric_increment;
};


class DiskLocalDirectoryIterator final : public IDirectoryIterator
{
public:
    DiskLocalDirectoryIterator() = default;
    DiskLocalDirectoryIterator(const String & disk_path_, const String & dir_path_)
        : dir_path(pathFromString(dir_path_)), entry(pathFromString(disk_path_) / dir_path)
    {
    }

    void next() override { ++entry; }

    [[nodiscard]] bool isValid() const override { return entry != fs::directory_iterator(); }

    [[nodiscard]] String path() const override
    {
        if (entry->is_directory())
            return pathToGenericString(dir_path / entry->path().filename() / "");
        return pathToGenericString(dir_path / entry->path().filename());
    }

    [[nodiscard]] String name() const override { return pathToGenericString(entry->path().filename()); }

private:
    fs::path dir_path;
    fs::directory_iterator entry;
};


fs::path DiskLocal::absolutePath(const String & path) const
{
    return pathFromString(disk_path) / pathFromString(path);
}

ReservationPtr DiskLocal::reserve(UInt64 bytes)
{
    std::optional<UInt64> unreserved_space;
    return reserveAndGetUnreservedSpace(bytes, std::nullopt, unreserved_space);
}

ReservationPtr DiskLocal::reserve(UInt64 bytes, const ReservationConstraints & constraints)
{
    std::optional<UInt64> unreserved_space;
    return reserveAndGetUnreservedSpace(bytes, constraints, unreserved_space);
}

ReservationPtr DiskLocal::reserveAndGetUnreservedSpace(
    UInt64 bytes, const std::optional<ReservationConstraints> & constraints, std::optional<UInt64> & unreserved_space)
{
    UInt64 space = 0;
    const bool reserved = tryReserve(bytes, constraints, space);
    unreserved_space = space;
    if (!reserved)
        return {};
    return std::make_unique<DiskLocalReservation>(std::static_pointer_cast<DiskLocal>(shared_from_this()), bytes, space);
}

bool DiskLocal::tryReserve(UInt64 bytes, const std::optional<ReservationConstraints> & constraints, UInt64 & unreserved_space)
{
    std::lock_guard lock(reservation_mutex);

    auto available_space = getAvailableSpace();

    unreserved_space = available_space
        ? *available_space - std::min(*available_space, reserved_bytes)
        : std::numeric_limits<UInt64>::max();

    /// Check constraints if specified
    if (constraints.has_value())
    {
        auto total_space = getTotalSpace();

        if (available_space.has_value() && total_space.has_value())
        {
            /// Not enough space for reservation itself
            if (bytes > unreserved_space)
                return false;

            UInt64 free_bytes_after = unreserved_space - bytes;

            /// Check min_bytes constraint
            if (constraints->min_bytes > 0 && free_bytes_after < constraints->min_bytes)
            {
                LOG_TRACE(logger, "Could not reserve {} ({} bytes) on disk {}. Free space after reservation {} bytes ({}) would be less than min_bytes {} bytes ({})",
                    ReadableSize(bytes), bytes, backQuote(name), free_bytes_after, ReadableSize(free_bytes_after), constraints->min_bytes, ReadableSize(constraints->min_bytes));
                return false;
            }

            /// Check min_ratio constraint
            if (constraints->min_ratio > 0.0f)
            {
                UInt64 min_bytes_from_ratio = static_cast<UInt64>(constraints->min_ratio * (static_cast<Float32>(*total_space)));
                if (free_bytes_after < min_bytes_from_ratio)
                {
                    LOG_TRACE(logger, "Could not reserve {} ({} bytes) on disk {}. Free space after reservation {} bytes ({}) would be less than min_ratio requirement {} bytes ({}) (ratio: {}, total: {} bytes)",
                        ReadableSize(bytes), bytes, backQuote(name), free_bytes_after, ReadableSize(free_bytes_after), min_bytes_from_ratio, ReadableSize(min_bytes_from_ratio), constraints->min_ratio, *total_space);
                    return false;
                }
            }
        }
    }

    if (bytes == 0)
    {
        LOG_TRACE(logger, "Reserved 0 bytes on local disk {}", backQuote(name));
        ++reservation_count;
        return true;
    }

    if (unreserved_space >= bytes)
    {
        if (available_space)
        {
            LOG_TRACE(
                logger,
                "Reserved {} on local disk {}, having unreserved {}.",
                ReadableSize(bytes),
                backQuote(name),
                ReadableSize(unreserved_space));
        }
        else
        {
            LOG_TRACE(
                logger,
                "Reserved {} on local disk {}.",
                ReadableSize(bytes),
                backQuote(name));
        }

        ++reservation_count;
        reserved_bytes += bytes;
        unreserved_space -= bytes;
        return true;
    }

    LOG_TRACE(logger, "Could not reserve {} on local disk {}. Not enough unreserved space", ReadableSize(bytes), backQuote(name));

    return false;
}

std::optional<UInt64> DiskLocal::getTotalSpace() const
{
    if (broken || readonly)
        return 0;
    return getTotalSpaceByName(name, disk_path, keep_free_space_bytes);
}

std::optional<UInt64> DiskLocal::getAvailableSpace() const
{
    if (broken || readonly)
        return 0;
    /// we use f_bavail, because part of b_free space is
    /// available for superuser only and for system purposes
    struct statvfs fs{};
    if (name == "default") /// for default disk we get space from path/data/
        fs = getStatVFS(pathToString(pathFromString(disk_path) / "data" / ""));
    else
        fs = getStatVFS(disk_path);
    UInt64 total_size = fs.f_bavail * fs.f_frsize;
    if (total_size < keep_free_space_bytes)
        return 0;
    return total_size - keep_free_space_bytes;
}

std::optional<UInt64> DiskLocal::getUnreservedSpace() const
{
    std::lock_guard lock(reservation_mutex);
    auto available_space = *getAvailableSpace();
    available_space -= std::min(available_space, reserved_bytes);
    return available_space;
}

bool DiskLocal::existsFileOrDirectory(const String & path) const
{
    return existsOrFileNameTooLong([&] { return fs::exists(absolutePath(path)); });
}

bool DiskLocal::existsFile(const String & path) const
{
    return existsOrFileNameTooLong([&] { return fs::is_regular_file(absolutePath(path)); });
}

bool DiskLocal::existsDirectory(const String & path) const
{
    return existsOrFileNameTooLong([&] { return fs::is_directory(absolutePath(path)); });
}

size_t DiskLocal::getFileSize(const String & path) const
{
    return fs::file_size(absolutePath(path));
}

void DiskLocal::createDirectory(const String & path)
{
    fs::create_directory(absolutePath(path));
}

void DiskLocal::createDirectories(const String & path)
{
    fs::create_directories(absolutePath(path));
}

void DiskLocal::moveDirectory(const String & from_path, const String & to_path)
{
    fs::rename(absolutePath(from_path), absolutePath(to_path));
}

DirectoryIteratorPtr DiskLocal::iterateDirectory(const String & path) const
{
    fs::path meta_path = absolutePath(path);
    if (!broken && fs::exists(meta_path) && fs::is_directory(meta_path))
        return std::make_unique<DiskLocalDirectoryIterator>(disk_path, path);
    return std::make_unique<DiskLocalDirectoryIterator>();
}

void DiskLocal::moveFile(const String & from_path, const String & to_path)
{
    renameNoReplace(pathToGenericString(absolutePath(from_path)), pathToGenericString(absolutePath(to_path)));
}

void DiskLocal::replaceFile(const String & from_path, const String & to_path)
{
    /// The destination inode is replaced and its number can be reused later.
    invalidateCacheEntry(to_path);
    fs::path from_file = absolutePath(from_path);
    fs::path to_file = absolutePath(to_path);
    fs::create_directories(to_file.parent_path());
    fs::rename(from_file, to_file);
}

void DiskLocal::renameExchange(const std::string & old_path, const std::string & new_path)
{
    DB::renameExchange(pathToGenericString(absolutePath(old_path)), pathToGenericString(absolutePath(new_path)));
}

bool DiskLocal::renameExchangeIfSupported(const std::string & old_path, const std::string & new_path)
{
    return DB::renameExchangeIfSupported(pathToGenericString(absolutePath(old_path)), pathToGenericString(absolutePath(new_path)));
}

void DiskLocal::invalidateCacheEntry(const String & path, bool unlinking) const
{
    if (!filesystem_cache || !filesystem_cache->isInitialized())
        return;
    const auto full_path = absolutePath(path);
    PlatformFileVersion file_version;
    if (platformFileVersion(pathToString(full_path), file_version) != 0)
    {
        if (errno == ENOENT)
            return;
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_STAT, path, "Cannot stat {}", full_path);
    }
    if (!file_version.is_regular_file)
        return;

    /// A frozen clone is a hard link to the live part: removing it (`UNFREEZE`) keeps the content and identity of the live
    /// file, so its entry must survive. Any other removal evicts even if `st_nlink > 1`: another link (e.g. a backup copy
    /// deleted outside the server) may outlive this one without this disk observing its unlink.
    if (unlinking && isFrozenClonePath(path))
    {
        std::error_code error;
        if (fs::hard_link_count(full_path, error) > 1 && !error)
            return;
    }

    /// Readers may still hold segments of an immutable part or the unchanged prefix of an append-only file.
    filesystem_cache->removeKeyIfExists(makeLocalFileCacheKey(file_version), FileCache::getCommonOrigin().user_id);
}

void DiskLocal::invalidateCacheTree(const String & path, bool unlinking) const
{
    if (!filesystem_cache || !filesystem_cache->isInitialized())
        return;

    const auto root = absolutePath(path);
    if (!fs::is_directory(fs::symlink_status(root)))
        return invalidateCacheEntry(path, unlinking);

    const auto base = pathFromString(disk_path);
    for (const auto & entry : fs::recursive_directory_iterator(root))
        if (entry.is_regular_file())
            invalidateCacheEntry(pathToGenericString(entry.path().lexically_relative(base)), unlinking);
}

void DiskLocal::prepareRead(
    const String & path,
    const ReadSettings & settings,
    std::optional<size_t> read_hint,
    ReadPipeline & pipeline) const
{
    auto full_path = absolutePath(path);

    /// Do not fail eagerly if the file doesn't exist or can't be stat'd.
    /// The error should come at read time with the proper error code
    /// (e.g. FILE_DOESNT_EXIST for broken projections). Mark the size unknown in
    /// that case so the reader opens the file rather than treating a zero size as
    /// an empty file.
    auto full_path_string = pathToString(full_path);
    PlatformFileVersion file_version_info;
    const bool is_regular_file = 0 == platformFileVersion(full_path_string, file_version_info) && file_version_info.is_regular_file;
    const size_t file_size = is_regular_file ? static_cast<size_t>(file_version_info.size) : StoredObject::UnknownSize;

    StoredObject obj(full_path_string, full_path_string, file_size);

    if (filesystem_cache && filesystem_cache->isInitialized() && settings.enable_filesystem_cache && is_regular_file && file_size > 0)
    {
        /// The cached reader drives its source via `seek`/`set`, which the async and mmap readers do not support.
        auto cached_settings = settings;
        cached_settings.local_fs_settings.method = LocalFSReadMethod::pread;
        cached_settings.local_fs_settings.direct_io_threshold = 0;
        cached_settings.filesystem_cache_settings.allow_background_download = false;
        cached_settings.filesystem_cache_settings.allow_background_download_during_fetch = false;

        pipeline.setSource(
            [file_path = full_path_string, read_hint, file_version_info](const StoredObject & object, const ReadSettings & read_settings, bool, bool)
            {
                /// Same buffer sizing as `createReadBufferFromFileBase` for the `pread` method without `O_DIRECT`.
                size_t buffer_size = std::min<size_t>(read_settings.local_fs_settings.buffer_size, object.bytes_size);
                if (read_hint && *read_hint)
                    buffer_size = std::min(buffer_size, *read_hint);

                auto buffer = std::make_unique<DropReadPagesReadBuffer>(
                    file_path,
                    buffer_size,
                    O_RDONLY | O_CLOEXEC,
                    /*existing_memory=*/ nullptr,
                    /*alignment=*/ 0,
                    object.bytes_size,
                    read_settings.local_throttler);

                /// The cache key was derived from `file_version_info`; make sure the path was not replaced in between.
                PlatformFileVersion opened_file_version;
                if (platformFileVersionOfDescriptor(buffer->getFD(), opened_file_version) != 0)
                    ErrnoException::throwFromPath(ErrorCodes::CANNOT_STAT, file_path, "Cannot fstat {}", file_path);
                if (opened_file_version.device_id != file_version_info.device_id || opened_file_version.file_id != file_version_info.file_id)
                    throw Exception(ErrorCodes::CANNOT_STAT, "File {} was replaced while being read", file_path);

                return buffer;
            },
            StoredObjects{obj},
            cached_settings);

        pipeline.needFilesystemCache(
            filesystem_cache,
            makeLocalFileCacheKey(file_version_info),
            filesystem_cache->getCommonOriginWithSegmentKeyType(full_path),
            cached_settings.filesystem_cache_settings,
            Context::getGlobalContextInstance()->getFilesystemCacheLog());
        return;
    }

    /// No gather for local disk — the source buffer is returned directly.
    pipeline.setLocalFileSource(
        full_path_string,
        StoredObjects{obj},
        settings,
        read_hint);

    /// Page cache is incompatible with several local read methods:
    ///   - async methods (io_uring, pread_fake_async, pread_threadpool): the
    ///     async wrapper drives the inner reader incompatibly with page-cache
    ///     `set`/`seek` semantics;
    ///   - mmap: `MMapReadBufferFromFileWithCache::seek` bounds-checks against
    ///     `working_buffer.size()` after `CachedInMemoryReadBufferFromFile` has
    ///     shrunk it to the page-cache piece, so any seek past the first piece
    ///     throws `CANNOT_SEEK_THROUGH_FILE`;
    ///   - O_DIRECT when `page_cache_block_size` is not aligned to the direct
    ///     IO sector size (additional check below).
    bool use_page_cache = settings.use_page_cache_for_local_disks && settings.page_cache_settings.cache
        && settings.local_fs_settings.method != LocalFSReadMethod::io_uring
        && settings.local_fs_settings.method != LocalFSReadMethod::pread_fake_async
        && settings.local_fs_settings.method != LocalFSReadMethod::pread_threadpool
        && settings.local_fs_settings.method != LocalFSReadMethod::mmap;

    {
        /// Legacy pipeline: selection is read_hint-based (0 when absent), so falling back to
        /// file_size is a conservative upper bound when there is no hint. The optional reader
        /// executor is different: LocalSourceReader selects by file_size and ignores read_hint,
        /// so this expression is not an upper bound for that path (a small hint can hide a large
        /// file). This check predates the current change; it only decides whether the userspace
        /// page cache may coexist with an unaligned page-cache block size.
        size_t estimated_size = read_hint.value_or(file_size);
        if (use_page_cache && settings.local_fs_settings.direct_io_threshold
            && estimated_size >= settings.local_fs_settings.direct_io_threshold
            && settings.page_cache_settings.block_size % DEFAULT_AIO_FILE_BLOCK_SIZE != 0)
            use_page_cache = false;
    }

    if (use_page_cache)
    {
        String file_version;
        if (is_regular_file)
        {
            file_version = computeFileCacheVersionToken(file_version_info);
            /// Until the file settles, a file rewritten at the same path in the same tick can get the same token.
            if (!isFileCacheVersionTokenSettled(file_version_info.mtime_sec))
                file_version += fmt::format("#{}", unsettled_file_reads.fetch_add(1, std::memory_order_relaxed));
        }
        pipeline.needMemoryCache("local:" + full_path_string, std::move(file_version), settings.page_cache_settings);
    }
}

std::unique_ptr<WriteBufferFromFileBase>
DiskLocal::writeFile(const String & path, size_t buf_size, WriteMode mode, const WriteSettings & settings)
{
    invalidateCacheEntry(path);

    auto full_path = absolutePath(path);
    auto full_path_string = pathToString(full_path);
    int flags = (mode == WriteMode::Append) ? (O_APPEND | O_CREAT | O_WRONLY) : -1;
    auto buffer = std::make_unique<WriteBufferFromFile>(
        full_path_string,
        buf_size,
        flags,
        settings.local_throttler,
        0666,
        nullptr,
        0,
        settings.use_adaptive_write_buffer,
        settings.adaptive_write_buffer_initial_size);

    if (mode != WriteMode::Rewrite || !filesystem_cache || !filesystem_cache->isInitialized()
        || !cache_on_write_operations || !settings.enable_filesystem_cache_on_write_operations
        || settings.is_initial_access_check || full_path.extension() == ".tmp")
        return buffer;

    PlatformFileVersion file_version;
    if (platformFileVersionOfDescriptor(buffer->getFD(), file_version) != 0)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_STAT, full_path_string, "Cannot fstat {}", full_path_string);

    return std::make_unique<CachedOnDiskWriteBufferFromFile>(
        std::move(buffer),
        filesystem_cache,
        full_path_string,
        makeLocalFileCacheKey(file_version),
        CurrentThread::tryGetQueryContext() ? String(CurrentThread::getQueryId()) : "",
        settings,
        filesystem_cache->getCommonOriginWithSegmentKeyType(full_path),
        Context::getGlobalContextInstance()->getFilesystemCacheLog(),
        /* is_distributed_cache */ false);
}

std::vector<String> DiskLocal::getBlobPath(const String & path) const
{
    auto fs_path = absolutePath(path);
    return {pathToGenericString(fs_path)};
}

void DiskLocal::writeFileUsingBlobWritingFunction(const String & path, WriteMode mode, WriteBlobFunction && write_blob_function)
{
    invalidateCacheEntry(path);
    auto fs_path = absolutePath(path);
    std::move(write_blob_function)({pathToGenericString(fs_path)}, mode, {}, nullptr);
}

void DiskLocal::removeFile(const String & path)
{
    /// Before the unlink: afterwards the inode number can be reused by another file.
    invalidateCacheEntry(path, /* unlinking */ true);
    auto fs_path = absolutePath(path);
    if (0 != platformUnlink(pathToString(fs_path)))
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_UNLINK, pathToGenericString(fs_path), "Cannot unlink file {}", fs_path);
}

void DiskLocal::removeFileIfExists(const String & path)
{
    invalidateCacheEntry(path, /* unlinking */ true);
    auto fs_path = absolutePath(path);
    const auto path_string = pathToString(fs_path);
    if (0 != platformUnlink(path_string))
    {
        if (errno != ENOENT)
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_UNLINK, pathToGenericString(fs_path), "Cannot unlink file {}", fs_path);
    }
}

void DiskLocal::removeDirectory(const String & path)
{
    auto fs_path = absolutePath(path);
    if (0 != platformRmdir(pathToString(fs_path)))
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_RMDIR, pathToGenericString(fs_path), "Cannot remove directory {}", fs_path);
}

void DiskLocal::removeDirectoryIfExists(const String & path)
{
    auto fs_path = absolutePath(path);
    if (!existsDirectory(pathToGenericString(fs_path)))
        return;
    const auto path_string = pathToString(fs_path);
    if (0 != platformRmdir(path_string))
        if (errno != ENOENT)
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_RMDIR, pathToGenericString(fs_path), "Cannot remove directory {}", fs_path);
}

void DiskLocal::removeRecursive(const String & path)
{
    invalidateCacheTree(path, /* unlinking */ true);
    (void)fs::remove_all(absolutePath(path));
}

void DiskLocal::listFiles(const String & path, std::vector<String> & file_names) const
{
    file_names.clear();
    for (const auto & entry : fs::directory_iterator(absolutePath(path)))
        file_names.emplace_back(pathToGenericString(entry.path().filename()));
}

void DiskLocal::setLastModified(const String & path, const Poco::Timestamp & timestamp)
{
    FS::setModificationTime(pathToGenericString(absolutePath(path)), timestamp.epochTime());
}

Poco::Timestamp DiskLocal::getLastModified(const String & path) const
{
    return FS::getModificationTimestamp(pathToGenericString(absolutePath(path)));
}

time_t DiskLocal::getLastChanged(const String & path) const
{
    return FS::getChangeTime(pathToGenericString(absolutePath(path)));
}

void DiskLocal::createHardLink(const String & src_path, const String & dst_path)
{
    DB::createHardLink(pathToGenericString(absolutePath(src_path)), pathToGenericString(absolutePath(dst_path)));
}

bool DiskLocal::isSymlink(const String & path) const
{
    return FS::isSymlink(absolutePath(path));
}

bool DiskLocal::isSymlinkNoThrow(const String & path) const
{
    return FS::isSymlinkNoThrow(absolutePath(path));
}

void DiskLocal::createDirectorySymlink(const String & target, const String & link)
{
    auto link_path_inside_disk = absolutePath(link);
    /// Symlinks will be relative.
    fs::create_directory_symlink(fs::proximate(absolutePath(target), link_path_inside_disk.parent_path()), link_path_inside_disk);
}

String DiskLocal::readSymlink(const fs::path & path) const
{
    return pathToGenericString(FS::readSymlink(pathFromString(disk_path) / path));
}

bool DiskLocal::equivalent(const String & p1, const String & p2) const
{
    return fs::equivalent(absolutePath(p1), absolutePath(p2));
}

bool DiskLocal::equivalentNoThrow(const String & p1, const String & p2) const
{
    std::error_code ec;
    return fs::equivalent(absolutePath(p1), absolutePath(p2), ec);
}

void DiskLocal::truncateFile(const String & path, size_t size)
{
    invalidateCacheEntry(path);
    int res = platformTruncate(pathToGenericString(absolutePath(path)), size);
    if (-1 == res)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_TRUNCATE_FILE, path, "Cannot truncate {}", path);
}

void DiskLocal::createFile(const String & path)
{
    FS::createFile(pathToGenericString(absolutePath(path)));
}

void DiskLocal::setReadOnly(const String & path)
{
#if defined(OS_WINDOWS)
    /// On POSIX, removing the write bits forbids modifying the file but not unlinking it. On Windows,
    /// libc++ maps that to `FILE_ATTRIBUTE_READONLY`, which also forbids deleting the file, and the
    /// attribute is shared by all hard links of it. `FREEZE` calls this on the source files before
    /// hard-linking them, so the snapshot could not be removed by `UNFREEZE`, nor the part itself
    /// after a merge or `DROP`. Leave the files writable: parts are never modified in place anyway.
    UNUSED(path);
#else
    fs::permissions(absolutePath(path),
                    fs::perms::owner_write | fs::perms::group_write | fs::perms::others_write,
                    fs::perm_options::remove);
#endif
}

bool inline isSameDiskType(const IDisk & one, const IDisk & another)
{
    return typeidEquals(typeid(one), typeid(another));
}

void DiskLocal::copyDirectoryContent(
    const String & from_dir,
    const std::shared_ptr<IDisk> & to_disk,
    const String & to_dir,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    const std::function<void()> & cancellation_hook)
{
    /// If throttling was configured we cannot use copying directly.
    if (isSameDiskType(*this, *to_disk) && !read_settings.local_throttler && !write_settings.local_throttler)
    {
        /// The fast path bypasses `writeFile` of the destination disk, so evict only the destination files that will be overwritten.
        auto & dst_disk = static_cast<DiskLocal &>(*to_disk);
        if (dst_disk.filesystem_cache && dst_disk.filesystem_cache->isInitialized())
        {
            const auto src_root = absolutePath(from_dir);
            const auto dst_root = pathFromString(to_dir);
            for (const auto & entry : fs::recursive_directory_iterator(src_root))
                if (entry.is_regular_file())
                    dst_disk.invalidateCacheEntry(pathToGenericString(dst_root / entry.path().lexically_relative(src_root)));
        }
        fs::copy(absolutePath(from_dir), pathFromString(to_disk->getPath()) / pathFromString(to_dir), fs::copy_options::recursive | fs::copy_options::overwrite_existing); /// Use more optimal way.
    }
    else
        IDisk::copyDirectoryContent(from_dir, to_disk, to_dir, read_settings, write_settings, cancellation_hook);
}

const String & DiskLocal::getCacheName() const
{
    if (!filesystem_cache)
        return IDisk::getCacheName();
    return filesystem_cache->getName();
}

SyncGuardPtr DiskLocal::getDirectorySyncGuard(const String & path) const
{
    return std::make_unique<LocalDirectorySyncGuard>(pathToGenericString(absolutePath(path)));
}


void DiskLocal::applyNewSettings(const Poco::Util::AbstractConfiguration & config, ContextPtr context, const String & config_prefix, const DisksMap & disk_map)
{
    String new_disk_path;
    UInt64 new_keep_free_space_bytes = 0;

    loadDiskLocalConfig(name, config, config_prefix, context, new_disk_path, new_keep_free_space_bytes);

    if (disk_path != new_disk_path)
        throw Exception(ErrorCodes::UNKNOWN_ELEMENT_IN_CONFIG, "Disk path can't be updated from config {}", name);

    if (keep_free_space_bytes != new_keep_free_space_bytes)
        keep_free_space_bytes = new_keep_free_space_bytes;

    IDisk::applyNewSettings(config, context, config_prefix, disk_map);
}

DiskLocal::DiskLocal(const String & name_, const String & path_, UInt64 keep_free_space_bytes_,
                     const Poco::Util::AbstractConfiguration & config, const String & config_prefix)
    : IDisk(name_, config, config_prefix)
    , disk_path(path_)
    , keep_free_space_bytes(keep_free_space_bytes_)
    , logger(getLogger("DiskLocal"))
    , data_source_description(getLocalDataSourceDescription(disk_path))
{
}

DiskLocal::DiskLocal(
    const String & name_, const String & path_, UInt64 keep_free_space_bytes_, ContextPtr context,
    const Poco::Util::AbstractConfiguration & config, const String & config_prefix,
    FileCachePtr filesystem_cache_)
    : DiskLocal(name_, path_, keep_free_space_bytes_, config, config_prefix)
{
    filesystem_cache = std::move(filesystem_cache_);
    if (filesystem_cache)
    {
        data_source_description.is_cached = true;
        cache_on_write_operations = FileCacheFactory::instance().getByName(filesystem_cache->getName())->getSettings()[FileCacheSetting::cache_on_write_operations];
    }
    auto local_disk_check_period_ms = config.getUInt("local_disk_check_period_ms", 0);
    if (local_disk_check_period_ms > 0)
        disk_checker.emplace(this, context, local_disk_check_period_ms);
}

DiskLocal::DiskLocal(const String & name_, const String & path_)
    : IDisk(name_)
    , disk_path(path_)
    , keep_free_space_bytes(0)
    , logger(getLogger("DiskLocal"))
    , data_source_description(getLocalDataSourceDescription(disk_path))
{
}

DataSourceDescription DiskLocal::getDataSourceDescription() const
{
    return data_source_description;
}

DataSourceDescription DiskLocal::getLocalDataSourceDescription(const String & path)
{
    DataSourceDescription res;
    res.type = DataSourceType::Local;

    if (auto block_device_id = tryGetBlockDeviceId(path); block_device_id.has_value())
        res.description = *block_device_id;
    else
        res.description = path;
    res.is_encrypted = false;
    res.is_cached = false;
    return res;
}

void DiskLocal::shutdown()
{
    if (disk_checker)
        disk_checker->shutdown();
}

void DiskLocal::checkAccessImpl(const String & path)
{
    if (!FS::canRead(disk_path, /*allow_throw=*/false))
    {
        broken = true;
        throw Exception(ErrorCodes::PATH_ACCESS_DENIED, "There is no read access to disk {} ({}).", name, disk_path);
    }

    if (!FS::canWrite(disk_path, /*allow_throw=*/false))
    {
        if (!readonly.exchange(true))
            LOG_INFO(logger, "Cannot write to the root directory of disk {} ({}).", name, disk_path);

        broken = false;
        return;
    }

    try
    {
        IDisk::checkAccessImpl(path);
    }
    catch (const ErrnoException & e)
    {
        if (errnoIndicatesReadOnlyDisk(e.getErrno()))
        {
            if (!readonly.exchange(true))
                LOG_INFO(logger, "Cannot write to disk {} ({}): {}", name, disk_path, getCurrentExceptionMessage(/* with_stacktrace = */ false));

            broken = false;
            return;
        }

        broken = true;
        throw;
    }
    catch (...)
    {
        broken = true;
        throw;
    }

    broken = false;
    readonly = false;
}

void DiskLocal::setup()
{
    createDirectoriesDurably(disk_path, logger);
}

void DiskLocal::startupImpl()
{
    broken = false;

    if (filesystem_cache)
        filesystem_cache->initialize();

    try
    {
        setup();
    }
    catch (...)
    {
        tryLogCurrentException(logger, fmt::format("Disk {} is marked as broken during startup", name));
        broken = true;
    }

    if (disk_checker)
        disk_checker->startup();
}

struct stat DiskLocal::stat(const String & path) const
{
    struct stat st{};
    auto full_path = absolutePath(path);
    if (platformStat(pathToString(full_path), st) == 0)
        return st;
    DB::ErrnoException::throwFromPath(DB::ErrorCodes::CANNOT_STAT, path, "Cannot stat file: {}", path);
}

ObjectStoragePtr DiskLocal::getObjectStorage()
{
    LocalObjectStorageSettings settings_object_storage(name, disk_path, /* read_only */false);
    return std::make_shared<LocalObjectStorage>(settings_object_storage);
}

void registerDiskLocal(DiskFactory & factory, bool global_skip_access_check);
void registerDiskLocal(DiskFactory & factory, bool global_skip_access_check)
{
    auto creator = [global_skip_access_check](
        const String & name,
        const Poco::Util::AbstractConfiguration & config,
        const String & config_prefix,
        ContextPtr context,
        const DisksMap & /*map*/,
        bool attach,
        bool custom_disk) -> DiskPtr
    {
        String path;
        UInt64 keep_free_space_bytes = 0;
        loadDiskLocalConfig(name, config, config_prefix, context, path, keep_free_space_bytes);

        if (custom_disk && !attach)
            checkCustomLocalDiskPath(path, context);

        /// Optional filesystem cache on a second (faster) disk, a nested section of the disk:
        /// <filesystem_cache><path>/nvme/cache/</path><max_size>...</max_size></filesystem_cache>
        FileCachePtr filesystem_cache;
        const String filesystem_cache_prefix = config_prefix + ".filesystem_cache";
        if (config.has(filesystem_cache_prefix))
        {
            if (custom_disk)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Filesystem cache for disk {} of type `local` can be configured only in server configuration", name);

            /// Not `getPathPrefixForRelativeCachePath`: the disk map is built before `Context::setFilesystemCachesPath`
            /// runs, and a different prefix in the two builds makes `FileCacheFactory::getOrCreate` reject the second one.
            String cache_path_prefix = context->getServerSettings()[ServerSetting::filesystem_caches_path].value;
            if (cache_path_prefix.empty())
                cache_path_prefix = pathToGenericString(pathFromString(context->getPath()) / "caches");

            /// Write-through by default: the cache is meant for a fast disk next to a slow one, and files written
            /// by `INSERT`, merges and fetches are read soon after. A cache of a local disk can opt out explicitly.
            FileCacheSettings file_cache_settings;
            file_cache_settings[FileCacheSetting::cache_on_write_operations] = true;
            file_cache_settings.loadFromConfig(config, filesystem_cache_prefix, cache_path_prefix, /* default_cache_path */ "");
            /// A write during startup could miss an inode whose cached segments have yet to be loaded.
            if (file_cache_settings[FileCacheSetting::load_metadata_asynchronously])
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Local disk {} requires load_metadata_asynchronously = 0", name);

            const String cache_path = file_cache_settings[FileCacheSetting::path].value;
            if (pathStartsWith(cache_path, path) || pathStartsWith(path, cache_path))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Filesystem cache path ({}) of disk {} must not lie inside the disk path ({}) or vice versa",
                    cache_path, name, path);

            filesystem_cache = FileCacheFactory::instance().getOrCreate(name, file_cache_settings, filesystem_cache_prefix);
        }

        bool skip_access_check = config.getBool(config_prefix + ".skip_access_check", false) || global_skip_access_check;
        std::shared_ptr<IDisk> disk
            = std::make_shared<DiskLocal>(name, path, keep_free_space_bytes, context, config, config_prefix, std::move(filesystem_cache));
        disk->startup(skip_access_check);
        return disk;
    };
    factory.registerDiskType("local", creator, Documentation{
        .description = "Stores data on the local filesystem at a configured path. This is the default disk used when no disks are configured.",
        .syntax = "disk(type = local, path = '/var/lib/clickhouse/disk_local/')",
        .related = {"object_storage", "cache", "encrypted"}});
}

}
