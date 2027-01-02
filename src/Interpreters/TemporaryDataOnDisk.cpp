#include <base/arithmeticOverflow.h>
#include <algorithm>
#include <filesystem>
#include <memory>
#include <DataTypes/DataTypeArray.h>
#include <mutex>
#include <city.h>
#include <optional>

#include <IO/EmptyReadBuffer.h>
#include <Interpreters/QueryExecutionCounters.h>
#include <Interpreters/TemporaryDataOnDisk.h>

#include <Compression/CompressedWriteBuffer.h>
#include <Compression/CompressionFactory.h>

#include <Core/Defines.h>
#include <Core/ProtocolDefines.h>
#include <Core/UUID.h>

#include <Disks/DiskLocal.h>
#include <Disks/IDisk.h>
#include <Disks/IO/WriteBufferFromTemporaryFile.h>
#include <Disks/SingleDiskVolume.h>

#include <Formats/NativeWriter.h>

#include <IO/ConnectionTimeouts.h>
#include <IO/ReadBufferFromEmptyFile.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/copyData.h>

#include <Interpreters/FileCache/FileCache.h>
#include <Interpreters/FileCache/WriteBufferToFileSegment.h>
#include <Interpreters/Context.h>

#include <Common/Exception.h>
#include <Common/NaNUtils.h>
#include <Common/filesystemHelpers.h>
#include <Common/formatReadable.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>

#if ENABLE_DISTRIBUTED_CACHE
#include <Core/DistributedCacheProtocol.h>
#include <Disks/IO/ReadBufferFromDistributedCache.h>
#include <Disks/IO/WriteBufferFromDistributedCache.h>
#include <DistributedCache/DistributedCacheRegistry.h>
#include <Server/DistributedCache/DistributedCacheServerInstance.h>
#endif

namespace ProfileEvents
{
    extern const Event ExternalProcessingFilesTotal;
    extern const Event ExternalProcessingCompressedBytesTotal;
    extern const Event ExternalProcessingUncompressedBytesTotal;
    extern const Event ExternalProcessingFilesFallbackFromCache;
    extern const Event ExternalProcessingCompressedBytesFallbackFromCache;

#if ENABLE_DISTRIBUTED_CACHE
    extern const Event DistrCacheTemporaryFilesCreated;
    extern const Event DistrCacheTemporaryFilesBytesWritten;
#endif
}

namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int CANNOT_USE_DISTRIBUTED_CACHE;
    extern const int CORRUPTED_DATA;
    extern const int INVALID_STATE;
    extern const int LOGICAL_ERROR;
    extern const int NOT_ENOUGH_SPACE;
    extern const int NOT_IMPLEMENTED;
    extern const int TOO_MANY_ROWS_OR_BYTES;
}

CompressionCodecPtr TemporaryDataOnDiskScope::createCodec(const TemporaryDataOnDiskSettings & scope_settings)
{
    if (scope_settings.compression_codec.empty())
        return CompressionCodecFactory::instance().get("LZ4");

    return CompressionCodecFactory::instance().get(scope_settings.compression_codec);
}

namespace
{

[[noreturn]] void throwNotEnoughSpace(size_t reserve_size, const Disks & disks)
{
    Strings disks_info;
    for (const auto & d : disks)
    {
        auto to_double = [](auto x) { return static_cast<double>(x); };
        disks_info.push_back(fmt::format("{}: available: {} unreserved: {}, total: {}, keeping: {}",
            d->getName(),
            ReadableSize(d->getAvailableSpace().transform(to_double).value_or(NaNOrZero<double>())),
            ReadableSize(d->getUnreservedSpace().transform(to_double).value_or(NaNOrZero<double>())),
            ReadableSize(d->getTotalSpace().transform(to_double).value_or(NaNOrZero<double>())),
            ReadableSize(d->getKeepingFreeSpace())));
    }

    throw Exception(ErrorCodes::NOT_ENOUGH_SPACE,
        "Not enough space on temporary disk, cannot reserve {} bytes on [{}]",
        reserve_size, fmt::join(disks_info, ", "));
}

}

size_t getTemporaryFileReserveSize(size_t data_size, size_t min_free_disk_space)
{
    size_t reserve_size = 0;
    if (common::addOverflow(data_size, min_free_disk_space, reserve_size))
        throw Exception(ErrorCodes::NOT_ENOUGH_SPACE,
            "Cannot reserve {} bytes for temporary data with {} bytes of free disk space to keep",
            data_size, min_free_disk_space);
    return reserve_size;
}

size_t getTemporaryFileWriteBuffersSize(size_t buffer_size)
{
    return 3 * buffer_size;
}

TemporaryFileHolder::TemporaryFileHolder(const TemporaryDataMetrics & metrics)
    : metric_increment(std::in_place, metrics.current_metric)
{
    ProfileEvents::increment(ProfileEvents::ExternalProcessingFilesTotal);
    if (metrics.num_files)
        ProfileEvents::increment(metrics.num_files.value());
}

const DiskPtr & TemporaryFileHolder::getDisk() const
{
    static const DiskPtr no_disk;
    return no_disk;
}


class TemporaryFileInLocalCache : public TemporaryFileHolder
{
public:
    explicit TemporaryFileInLocalCache(FileCache & file_cache,
                                       size_t reserve_size,
                                       const TemporaryDataOnDiskSettings & settings)
        : TemporaryFileInLocalCache(file_cache, reserve_size, settings, /* allow_no_space_left_on_device = */ false)
    {
    }

protected:
    /// With `allow_no_space_left_on_device`, the file is created even if the filesystem of the cache has no space
    /// for the directory of the file: `no_space_for_directory` then has the reason, and the file must not be written to the cache.
    TemporaryFileInLocalCache(FileCache & file_cache,
                              size_t reserve_size,
                              const TemporaryDataOnDiskSettings & settings,
                              bool allow_no_space_left_on_device)
        : TemporaryFileHolder(settings.metrics)
        , buffer_size(settings.buffer_size)
    {
        const auto key = FileSegment::Key::random();
        LOG_TRACE(getLogger("TemporaryFileInLocalCache"), "Creating temporary file in cache with key {}", key);
        segment_holder = file_cache.set(
            key, 0, std::max<size_t>(1, reserve_size),
            CreateFileSegmentSettings(FileSegmentKind::Ephemeral), FileCache::getCommonOrigin());

        chassert(segment_holder->size() == 1);
        if (auto ec = segment_holder->front().getKeyMetadata()->createBaseDirectory(); ec)
        {
            const bool is_no_space = ec.category() == std::generic_category() && isNoSpaceLeftOnDevice(ec.value());
            if (!allow_no_space_left_on_device || !is_no_space)
                throw std::filesystem::filesystem_error(fmt::format("createBaseDirectory failed for {}", key), ec);
            no_space_for_directory = PreformattedMessage::create(
                "No space left on the filesystem of the cache for the directory of {}: {}", key, ec.message());
        }
    }

public:

    std::unique_ptr<WriteBuffer> write() override
    {
        return std::make_unique<WriteBufferToFileSegment>(&segment_holder->front(), /* buffer_size = */ buffer_size);
    }

    [[nodiscard]] std::unique_ptr<SeekableReadBuffer> read(size_t buffer_size_) const override
    {
        return std::make_unique<ReadBufferFromFile>(segment_holder->front().getPath(), /* buf_size = */ buffer_size_);
    }

    /// The segment keeps what the writes do not use until it is removed: a temporary segment is never shrunk. A temporary
    /// segment is unbound, so a reservation grows its range.
    TemporaryDataReserveResult tryReserveMore(size_t bytes) override
    {
        if (bytes == 0)
            return TemporaryDataReserveResult::Reserved;

        /// The cache reserves the free space beyond the written bytes, so the reservation not used yet is counted in.
        auto & segment = segment_holder->front();
        const size_t unused = segment.getReservedSize() - segment.getDownloadedSize();

        FileCacheReserveStat reserve_stat;
        std::string failure_reason;
        if (WriteBufferToFileSegment::reserveAhead(segment, unused + bytes, reserve_stat, failure_reason))
            return TemporaryDataReserveResult::Reserved;

        LOG_TRACE(getLogger("TemporaryFileInLocalCache"), "Cannot reserve {} bytes for temporary file {}: {}",
            bytes, describeFilePath(), failure_reason);
        return reserve_stat.not_enough_space ? TemporaryDataReserveResult::NotEnoughSpace : TemporaryDataReserveResult::Transient;
    }

    [[nodiscard]] String describeFilePath() const override
    {
        return fmt::format("fscache://{}", segment_holder->front().getPath());
    }

protected:
    FileSegmentsHolderPtr segment_holder;
    size_t buffer_size;
    std::optional<PreformattedMessage> no_space_for_directory;
};

#if ENABLE_DISTRIBUTED_CACHE
class TemporaryFileInDistributedCache final : public TemporaryFileHolder
{
public:
    explicit TemporaryFileInDistributedCache(const TemporaryDataOnDiskSettings & settings)
        : TemporaryFileHolder(settings.metrics)
        , file_key(fmt::format("__tmp_{}", toString(UUIDHelpers::generateV4())))
        , buffer_size(settings.buffer_size)
        , log(getLogger("TemporaryFileInDistributedCache"))
    {
        LOG_TRACE(log, "Creating temporary file in distributed cache: {}", file_key);

        auto context = CurrentThread::tryGetQueryContext();
        if (!context)
            context = Context::getGlobalContextInstance();
        read_settings = context->getReadSettings();
        write_settings = context->getWriteSettings();
        timeouts = ConnectionTimeouts::getDistributedCacheTimeouts(context->getSettingsRef());
        receive_throttler = context->getDistributedCacheReadThrottler();
        send_throttler = context->getDistributedCacheWriteThrottler();
        distributed_cache_log = context->getDistributedCacheLog();

        SipHash hash;
        hash.update(file_key);
        distributed_cache_server = DistributedCache::Registry::instance()
                                       .getSnapshot(read_settings.distributed_cache_settings.read_only_from_current_az)
                                       .chooseServer(hash.get128());

        /// Both write() and read() require a non-null server for the holder's whole lifetime.
        if (!distributed_cache_server)
            DistributedCache::Client::throwNoServerAvailable(DistributedCache::Protocol::RequestType::Write);
    }

    ~TemporaryFileInDistributedCache() override
    {
        try
        {
            if (cache_client)
            {
                cache_client->makeDropCacheRequest(file_key, /*connection_info_hash=*/0, /*is_temporary_data=*/true);
                /// The hold is released — the connection can be reused by someone else.
                cache_client->setForbidReconnect(false);
            }
        }
        catch (...)
        {
            tryLogCurrentException(log);
        }
    }

    std::unique_ptr<WriteBuffer> write() override
    {
        ProfileEvents::increment(ProfileEvents::DistrCacheTemporaryFilesCreated);
        return std::make_unique<WriteBufferFromDistributedCache>(
            file_key,
            write_settings,
            timeouts,
            receive_throttler,
            send_throttler,
            distributed_cache_server,
            distributed_cache_log,
            buffer_size);
    }

    std::unique_ptr<SeekableReadBuffer> read(size_t buffer_size_) const override
    {
        if (!cache_client)
            return std::make_unique<EmptyReadBuffer>();

        if (buffer_size_ == 0)
            buffer_size_ = DBMS_DEFAULT_BUFFER_SIZE;

        auto local_read_settings = read_settings;
        local_read_settings.remote_fs_settings.buffer_size = buffer_size_;
        return std::make_unique<ReadBufferFromDistributedCache>(
            file_key,
            bytes_written,
            local_read_settings,
            timeouts,
            receive_throttler,
            send_throttler,
            distributed_cache_server,
            distributed_cache_log);
    }

    void releaseWriteBuffer(std::unique_ptr<WriteBuffer> write_buffer) override
    {
        auto & distr_cache_buffer = dynamic_cast<WriteBufferFromDistributedCache &>(*write_buffer);
        cache_client = distr_cache_buffer.releaseClient();
        bytes_written = distr_cache_buffer.getBytesWritten();
        ProfileEvents::increment(ProfileEvents::DistrCacheTemporaryFilesBytesWritten, bytes_written);
    }

    String describeFilePath() const override
    {
        return fmt::format("distrcache://{}", file_key);
    }
private:
    String file_key;
    DistributedCache::RegisteredServerPtr distributed_cache_server;
    ReadSettings read_settings;
    WriteSettings write_settings;
    ConnectionTimeouts timeouts;
    ThrottlerPtr receive_throttler;
    ThrottlerPtr send_throttler;
    size_t bytes_written = 0;
    std::shared_ptr<DistributedCacheLog> distributed_cache_log;
    size_t buffer_size = DBMS_DEFAULT_BUFFER_SIZE;

    /// we need to keep it alive after write because the lifetime of cached file is
    /// connected to the connection lifetime
    DistributedCache::ClientPtr cache_client;

    LoggerPtr log;
};
#endif

class TemporaryFileOnLocalDisk : public TemporaryFileHolder
{
public:
    explicit TemporaryFileOnLocalDisk(VolumePtr volume, const String & base_directory, size_t reserve_size = 0, const TemporaryDataOnDiskSettings & settings = {})
        : TemporaryFileHolder(settings.metrics)
        , path_to_file((base_directory.empty() ? "" : base_directory + "/") + "tmp" + toString(UUIDHelpers::generateV4()))
        , buffer_size(settings.buffer_size)
    {
        chooseDisk(volume, reserve_size);
    }

    /// The file with the tail of a temporary file that began in the cache: see `TemporaryFileInLocalCacheWithFallback`.
    TemporaryFileOnLocalDisk(PartOfAnotherFile part, const VolumePtr & volume, size_t reserve_size, size_t buffer_size_)
        : TemporaryFileHolder(part)
        , path_to_file("tmp" + toString(UUIDHelpers::generateV4()))
        , buffer_size(buffer_size_)
    {
        chooseDisk(volume, reserve_size);
    }

    std::unique_ptr<WriteBuffer> write() override
    {
        return disk->writeFile(path_to_file, buffer_size);
    }

    [[nodiscard]] std::unique_ptr<SeekableReadBuffer> read(size_t buffer_size_) const override
    {
        ReadSettings settings;
        settings.local_fs_settings.buffer_size = buffer_size_;
        settings.remote_fs_settings.buffer_size = buffer_size_;
        settings.remote_fs_settings.large_buffer_size = buffer_size_;
        /// A temporary file is read once and removed, so a cache of a remote disk (a part's disk, for the serialization
        /// spills of a part write) would only evict other data for it.
        settings.enable_filesystem_cache = false;

        return disk->readFile(path_to_file, settings);
    }

    /// Reserves on the file's own disk: a reservation of the volume may pick another one. The constructor's reservation,
    /// which only picks the disk, is released by then, so the space is not counted twice.
    TemporaryDataReserveResult tryReserveMore(size_t bytes) override
    {
        auto reservation = disk->reserve(bytes);
        if (!reservation)
            return TemporaryDataReserveResult::NotEnoughSpace;
        reservations.push_back(std::move(reservation));
        return TemporaryDataReserveResult::Reserved;
    }

    /// The written bytes already count in the disk's free space, so the reservations go whole.
    void releaseUnusedReservation() override { reservations.clear(); }

    /// For the same reason, as merges do with their reservation. The first one is resized before the others are
    /// released, so that the kept bytes stay reserved meanwhile.
    void shrinkReservation(size_t unused) override
    {
        if (reservations.empty())
            return;
        reservations.front()->update(unused);
        reservations.resize(1);
    }

    [[nodiscard]] String describeFilePath() const override
    {
        return fmt::format("disk({})://{}/{}", disk->getName(), disk->getPath(), path_to_file);
    }

    [[nodiscard]] const DiskPtr & getDisk() const override
    {
        return disk;
    }

    ~TemporaryFileOnLocalDisk() override
    {
        try
        {
            /// Remove the file also when its query is cancelled. A request to a remote disk throws in a
            /// thread of a cancelled query, and nothing removes the file later until the server restarts.
            ThreadStatus::QueryCancellationBlocker cancellation_blocker;

            LOG_TRACE(getLogger("TemporaryFileOnLocalDisk"), "Removing temporary file '{}'", path_to_file);
            disk->removeFileIfExists(path_to_file);
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

private:
    void chooseDisk(const VolumePtr & volume, size_t reserve_size)
    {
        LOG_TRACE(getLogger("TemporaryFileOnLocalDisk"), "Creating temporary file '{}'", path_to_file);
        if (reserve_size > 0)
        {
            auto reservation = volume->reserve(reserve_size);
            if (!reservation)
                throwNotEnoughSpace(reserve_size, volume->getDisks());
            disk = reservation->getDisk();
        }
        else
        {
            disk = volume->getDisk();
        }
        chassert(disk);
    }

    DiskPtr disk;
    String path_to_file;
    size_t buffer_size;
    std::vector<ReservationPtr> reservations;
};

/// The write buffer of `TemporaryFileInLocalCacheWithFallback`. Writes to the file segment while the
/// cache has space for the data, and passes the rest of the data to the buffer of the fallback file.
class WriteBufferToFileSegmentWithFallback final : public WriteBufferToFileSegment
{
public:
    /// Creates the fallback file. Called once, with the reason, when the cache has no space for the data.
    using FallbackCreator = std::function<std::unique_ptr<WriteBuffer>(const PreformattedMessage & reason)>;

    /// `no_space_` is the reason why the file segment cannot take any data, if it is known from the start.
    WriteBufferToFileSegmentWithFallback(
        FileSegment * file_segment_, size_t buffer_size, FallbackCreator create_fallback_, std::optional<PreformattedMessage> no_space_)
        : WriteBufferToFileSegment(file_segment_, buffer_size)
        , create_fallback(std::move(create_fallback_))
        , no_space_from_start(std::move(no_space_))
    {
    }

    void nextImpl() override
    {
        size_t written_to_file_segment = 0;
        if (!fallback_out)
        {
            /// The filesystem of the cache can have less space than the cache takes, e.g. when it is shared with other files.
            std::optional<NoSpace> no_space;
            if (no_space_from_start)
                no_space = NoSpace{std::move(*no_space_from_start)};
            else
                no_space = tryWriteToFileSegment(/* stop_on_no_space_left_on_device = */ true);
            if (!no_space)
                return;
            written_to_file_segment = no_space->written_bytes;
            fallback_out = create_fallback(no_space->reason);
        }

        const size_t bytes_to_fallback = offset() - written_to_file_segment;
        if (!bytes_to_fallback)
            return;
        fallback_out->write(working_buffer.begin() + written_to_file_segment, bytes_to_fallback);
        ProfileEvents::increment(ProfileEvents::ExternalProcessingCompressedBytesFallbackFromCache, bytes_to_fallback);
    }

    void sync() override
    {
        WriteBufferToFileSegment::sync();
        if (fallback_out)
            fallback_out->sync();
    }

protected:
    void finalizeImpl() override
    {
        WriteBufferToFileSegment::finalizeImpl();
        if (fallback_out)
            fallback_out->finalize();
    }

    void cancelImpl() noexcept override
    {
        WriteBufferToFileSegment::cancelImpl();
        if (fallback_out)
            fallback_out->cancel();
    }

private:
    /// The buffer of the file segment reads only the file in the cache.
    std::unique_ptr<ReadBuffer> getReadBufferImpl() override
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A temporary file with a fallback from the cache is read through its holder");
    }

    FallbackCreator create_fallback;
    std::optional<PreformattedMessage> no_space_from_start;
    std::unique_ptr<WriteBuffer> fallback_out;
};

/// Reads a file whose first `head_size` bytes are in one file and the rest in another.
/// Unlike `ConcatReadBufferFromFile`, passes the bounds of the read to the tail, which can be a remote file.
class ReadBufferFromHeadAndTail final : public SeekableReadBuffer
{
public:
    ReadBufferFromHeadAndTail(std::unique_ptr<SeekableReadBuffer> head_, size_t head_size_, std::unique_ptr<SeekableReadBuffer> tail_)
        : SeekableReadBuffer(nullptr, 0)
        , head(std::move(head_))
        , head_size(head_size_)
        , tail(std::move(tail_))
        , current(head.get())
    {
        chassert(head_size);
        useBufferOfCurrent();
    }

    off_t getPosition() override
    {
        return currentStart() + current->getPosition() + (pos - current->position());
    }

    off_t seek(off_t off, int whence) override
    {
        const off_t current_position = getPosition();
        off_t new_position = 0;
        if (whence == SEEK_SET)
            new_position = off;
        else if (whence == SEEK_CUR)
            new_position = current_position + off;
        else
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Seek expects SEEK_SET or SEEK_CUR as whence");

        if (new_position < 0)
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Seek to a negative position {}", new_position);

        /// The position stays in the data that is already in the buffer.
        const off_t shift = new_position - current_position;
        if (working_buffer.begin() - pos <= shift && shift <= working_buffer.end() - pos)
        {
            pos += shift;
            return new_position;
        }

        current = static_cast<size_t>(new_position) < head_size ? head.get() : tail.get();
        const off_t position_in_current = current->seek(new_position - currentStart(), SEEK_SET);
        useBufferOfCurrent();
        return currentStart() + position_in_current;
    }

    void setReadUntilPosition(size_t position) override
    {
        if (position <= head_size)
            return;

        /// The tail may drop its buffer, which this buffer uses.
        current->position() = pos;
        tail->setReadUntilPosition(position - head_size);
        useBufferOfCurrent();
    }

    void setReadUntilEnd() override
    {
        current->position() = pos;
        tail->setReadUntilEnd();
        useBufferOfCurrent();
    }

private:
    bool nextImpl() override
    {
        current->position() = pos;
        bool has_data = !current->eof();
        if (!has_data && current == head.get())
        {
            current = tail.get();
            tail->seek(0, SEEK_SET);
            has_data = !tail->eof();
        }

        useBufferOfCurrent();
        return has_data;
    }

    /// The position in the whole file at which the current file begins.
    [[nodiscard]] off_t currentStart() const { return current == head.get() ? 0 : static_cast<off_t>(head_size); }

    /// Takes the data of the current file from its position on, so the position of this buffer is the one of the file.
    void useBufferOfCurrent() { BufferBase::set(current->position(), current->available(), 0); }

    std::unique_ptr<SeekableReadBuffer> head;
    const size_t head_size;
    std::unique_ptr<SeekableReadBuffer> tail;
    SeekableReadBuffer * current;
};

/// A temporary file that is written to the cache while the cache has space for it. When the cache has
/// no space for the next portion of data, that portion and all the data after it are written to a file
/// on the fallback volume: the file then has its head in the cache and its tail on a disk of the volume.
class TemporaryFileInLocalCacheWithFallback final : public TemporaryFileInLocalCache
{
public:
    TemporaryFileInLocalCacheWithFallback(
        FileCache & file_cache, VolumePtr fallback_volume_, size_t reserve_size_, const TemporaryDataOnDiskSettings & settings_)
        : TemporaryFileInLocalCache(file_cache, reserve_size_, settings_, /* allow_no_space_left_on_device = */ true)
        , fallback_volume(std::move(fallback_volume_))
        , reserve_size(reserve_size_)
    {
    }

    std::unique_ptr<WriteBuffer> write() override
    {
        return std::make_unique<WriteBufferToFileSegmentWithFallback>(
            &segment_holder->front(), buffer_size, [this](const PreformattedMessage & reason) { return startTail(reason); },
            no_space_for_directory);
    }

    [[nodiscard]] std::unique_ptr<SeekableReadBuffer> read(size_t buffer_size_) const override
    {
        if (!tail)
        {
            /// The file is empty, and there is no file in the cache.
            if (no_space_for_directory)
                return std::make_unique<ReadBufferFromEmptyFile>();
            return TemporaryFileInLocalCache::read(buffer_size_);
        }

        const size_t head_size = segment_holder->front().getDownloadedSize();
        if (!head_size)
            return tail->read(buffer_size_);

        return std::make_unique<ReadBufferFromHeadAndTail>(
            TemporaryFileInLocalCache::read(std::min(buffer_size_, head_size)), head_size, tail->read(buffer_size_));
    }

    [[nodiscard]] String describeFilePath() const override
    {
        if (!tail)
            return TemporaryFileInLocalCache::describeFilePath();
        return fmt::format("{} + {}", TemporaryFileInLocalCache::describeFilePath(), tail->describeFilePath());
    }

    /// The appends go to the disk of the tail once the file has it.
    [[nodiscard]] const DiskPtr & getDisk() const override
    {
        if (!tail)
            return TemporaryFileHolder::getDisk();
        return tail->getDisk();
    }

private:
    std::unique_ptr<WriteBuffer> startTail(const PreformattedMessage & reason)
    {
        LOG_DEBUG(getLogger("TemporaryFileInLocalCacheWithFallback"),
            "The cache has no space for temporary file {}, writing the rest of it to volume '{}': {}",
            TemporaryFileInLocalCache::describeFilePath(), fallback_volume->getName(), reason.text);

        /// The reserved size includes `min_free_disk_space_for_temporary_data` and is not always an estimate
        /// of the whole file, so the head that is already in the cache is not subtracted from it: the volume
        /// must have as much space as it would need for the whole file without the cache.
        auto file = std::make_unique<TemporaryFileOnLocalDisk>(PartOfAnotherFile{}, fallback_volume, reserve_size, buffer_size);
        auto out = file->write();

        /// The file has its tail from now on.
        tail = std::move(file);
        ProfileEvents::increment(ProfileEvents::ExternalProcessingFilesFallbackFromCache);
        return out;
    }

    const VolumePtr fallback_volume;
    const size_t reserve_size;
    std::unique_ptr<TemporaryFileOnLocalDisk> tail;
};

TemporaryFileProvider createTemporaryFileProvider(VolumePtr volume, const String & base_directory)
{
    if (!volume)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Volume is not initialized");
    return [volume, base_directory](const TemporaryDataOnDiskSettings & settings, size_t max_size) -> std::unique_ptr<TemporaryFileHolder>
    {
        return std::make_unique<TemporaryFileOnLocalDisk>(volume, base_directory, max_size, settings);
    };
}

TemporaryFileProvider createTemporaryFileProvider(FileCache * file_cache)
{
    if (!file_cache || !file_cache->isInitialized())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "File cache is not initialized");
    return [file_cache](const TemporaryDataOnDiskSettings & settings, size_t max_size) -> std::unique_ptr<TemporaryFileHolder>
    {
        return std::make_unique<TemporaryFileInLocalCache>(*file_cache, max_size, settings);
    };
}

TemporaryFileProvider createTemporaryFileProvider(FileCache * file_cache, VolumePtr fallback_volume)
{
    if (!file_cache || !file_cache->isInitialized())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "File cache is not initialized");
    if (!fallback_volume)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Volume is not initialized");
    return [file_cache, fallback_volume](const TemporaryDataOnDiskSettings & settings, size_t max_size) -> std::unique_ptr<TemporaryFileHolder>
    {
        return std::make_unique<TemporaryFileInLocalCacheWithFallback>(*file_cache, fallback_volume, max_size, settings);
    };
}

#if ENABLE_DISTRIBUTED_CACHE
TemporaryFileProvider createTemporaryFileProvider(DistributedCacheTag)
{
    return [](const TemporaryDataOnDiskSettings & settings, size_t /*max_size*/) -> std::unique_ptr<TemporaryFileHolder>
    {
        /// Only the registry-wide preconditions the holder cannot recover from: a zero alignment,
        /// still unfetched from Keeper, makes every aligned read and write throw from `alignToSize`.
        /// Server availability is the holder's own check, resolving the ring from its own context.
        auto & registry = DistributedCache::Registry::instance();
        if (!registry.isInitialized() || !registry.getOffsetAlignment())
            throw Exception(
                ErrorCodes::CANNOT_USE_DISTRIBUTED_CACHE,
                "Distributed cache is not ready yet: the registry is not initialized (most likely the "
                "`distributed_cache_client` section is absent in the server config) or the offset "
                "alignment has not been fetched from Keeper");

        return std::make_unique<TemporaryFileInDistributedCache>(settings);
    };
}
#endif

size_t getTemporaryDataLimit(size_t max_size, double max_size_ratio, size_t root_max_size, std::optional<UInt64> total_size)
{
    if (max_size)
        return max_size;
    if (max_size_ratio <= 0)
        return 0;

    std::optional<UInt64> base = total_size;
    if (root_max_size)
        base = total_size ? std::min<UInt64>(root_max_size, *total_size) : root_max_size;
    if (!base)
        return 0;
    /// At least one byte, since 0 means no limit.
    return std::max<size_t>(1, static_cast<size_t>(max_size_ratio * static_cast<double>(*base)));
}

TemporaryFileProvider createTemporaryFileProvider(NoTemporaryFiles no_files)
{
    return [reason = std::move(no_files.reason)](const TemporaryDataOnDiskSettings & settings, size_t /*max_size*/) -> std::unique_ptr<TemporaryFileHolder>
    {
        const auto & spilling_operator = settings.metrics.spilled_to_disk_operator;
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Cannot write temporary data{} to disk: {}",
            spilling_operator.empty() ? "" : fmt::format(" of `{}`", spilling_operator),
            reason);
    };
}

TemporaryDataOnDiskScopePtr TemporaryDataOnDiskScope::childScope(TemporaryDataMetrics metrics_, UInt64 buffer_size_, const String & compression_codec_)
{
    TemporaryDataOnDiskSettings child_settings = settings;
    child_settings.metrics = metrics_;
    if (buffer_size_)
        child_settings.buffer_size = buffer_size_;
    if (!compression_codec_.empty())
        child_settings.compression_codec = compression_codec_;
    return std::make_shared<TemporaryDataOnDiskScope>(shared_from_this(), child_settings);
}

std::optional<size_t> TemporaryDataOnDiskScope::getRemainingSize() const
{
    std::optional<size_t> remaining;
    for (const auto * scope = this; scope; scope = scope->parent.get())
    {
        const size_t limit = scope->settings.max_size_on_disk;
        if (!limit)
            continue;
        /// A charge never crosses the limit, so it is within it.
        const size_t current = scope->currentCompressedSize();
        chassert(current <= limit);
        const size_t scope_remaining = limit - std::min(current, limit);
        remaining = remaining ? std::min(*remaining, scope_remaining) : scope_remaining;
    }
    return remaining;
}

size_t TemporaryDataOnDiskScope::getCompressedBound(size_t bytes) const
{
    const size_t block_size = settings.buffer_size;
    auto block_bound = [&](size_t block_bytes)
    {
        return sizeof(CityHash_v1_0_2::uint128) + codec->getCompressedReserveSize(static_cast<UInt32>(block_bytes));
    };

    size_t bound = (bytes / block_size) * block_bound(block_size);
    if (size_t last_block_bytes = bytes % block_size)
        bound += block_bound(last_block_bytes);
    return bound;
}

TemporaryDataReadBuffer::TemporaryDataReadBuffer(std::unique_ptr<ReadBuffer> in_)
    : ReadBuffer(nullptr, 0)
    , compressed_buf(std::move(in_))
{
    setWorkingBuffer(compressed_buf->buffer(), compressed_buf->offset());
}

TemporaryDataReadBuffer::TemporaryDataReadBuffer(std::unique_ptr<SeekableReadBuffer> in_)
    : ReadBuffer(nullptr, 0)
    , compressed_buf(std::unique_ptr<ReadBuffer>(std::move(in_)))
{
    /// The holder is the reader passed in, a `SeekableReadBuffer`.
    seekable_in = static_cast<SeekableReadBuffer *>(compressed_buf.getHolder());
    BufferBase::set(compressed_buf->buffer().begin(), compressed_buf->buffer().size(), compressed_buf->offset());
}

TemporaryDataReadBuffer::TemporaryDataReadBuffer(std::unique_ptr<SeekableReadBuffer> in_, size_t expected_size_, String file_path_)
    : TemporaryDataReadBuffer(std::move(in_))
{
    expected_size = expected_size_;
    file_path = std::move(file_path_);
}

void TemporaryDataReadBuffer::seekToBlock(size_t position)
{
    if (!seekable_in)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary data read buffer is not seekable");

    /// The decompressed block of the previous position is dropped with its reader, and a new one starts at `position`.
    auto in = compressed_buf.releaseHolder();
    seekable_in->seek(position, SEEK_SET);
    compressed_buf = WrapperGuard<CompressedReadBuffer, ReadBuffer>(std::move(in));
    BufferBase::set(compressed_buf->buffer().begin(), compressed_buf->buffer().size(), compressed_buf->offset());
}

bool TemporaryDataReadBuffer::nextImpl()
{
    compressed_buf->position() = position();
    if (!compressed_buf->next())
    {
        set(compressed_buf->position(), 0);
        /// A file cut between two compressed blocks ends like a complete one.
        if (expected_size && count() != *expected_size)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Temporary file {} has {} bytes of uncompressed data, but {} bytes were written to it",
                file_path, count(), *expected_size);
        return false;
    }
    setWorkingBuffer(compressed_buf->buffer(), compressed_buf->offset());
    return true;
}

TemporaryDataBuffer::TemporaryDataBuffer(std::shared_ptr<TemporaryDataOnDiskScope> parent_, size_t reserve_size)
    : TemporaryDataBuffer(parent_, parent_->file_provider(parent_->getSettings(), reserve_size), /*reserved_=*/0)
{
}

TemporaryDataBuffer::TemporaryDataBuffer(
    std::shared_ptr<TemporaryDataOnDiskScope> parent_, std::unique_ptr<TemporaryFileHolder> file_holder_, size_t reserved_)
    : WriteBuffer(nullptr, 0)
    , parent(std::move(parent_))
    , file_holder(std::move(file_holder_))
    , out_compressed_buf(file_holder->write(), parent->codec, parent->getSettings().buffer_size)
    , reserved(reserved_)
    , metrics(parent->getSettings().metrics)
{
    WriteBuffer::set(out_compressed_buf->buffer().begin(), out_compressed_buf->buffer().size());
}

ReservedTemporaryDataBuffer TemporaryDataBuffer::tryCreateWithReservation(std::shared_ptr<TemporaryDataOnDiskScope> parent_, size_t reserve_bytes)
{
    if (parent_->tryAddCompressedSize(reserve_bytes))
        return {.buffer = nullptr, .result = TemporaryDataReserveResult::NotEnoughSpace};

    try
    {
        /// The size makes a volume of several disks pick one with room for it; the holder reserves on that disk below.
        std::unique_ptr<TemporaryFileHolder> holder;
        try
        {
            holder = parent_->file_provider(parent_->getSettings(), reserve_bytes);
        }
        catch (const Exception & e)
        {
            /// No disk of the volume has room: a refusal like that of the reservation itself.
            if (e.code() != ErrorCodes::NOT_ENOUGH_SPACE)
                throw;
            parent_->subtractCompressedSize(reserve_bytes);
            return {.buffer = nullptr, .result = TemporaryDataReserveResult::NotEnoughSpace};
        }

        /// The holder is reserved before the buffer exists: a refusal may leave the file unwritable (the local cache
        /// marks its segment failed), so a refused holder is dropped with nothing written.
        auto result = holder->tryReserveMore(reserve_bytes);
        if (result != TemporaryDataReserveResult::Reserved)
        {
            parent_->subtractCompressedSize(reserve_bytes);
            return {.buffer = nullptr, .result = result};
        }

        TemporaryDataBufferPtr buffer(new TemporaryDataBuffer(parent_, std::move(holder), reserve_bytes));
        return {.buffer = std::move(buffer), .result = TemporaryDataReserveResult::Reserved};
    }
    catch (...)
    {
        parent_->subtractCompressedSize(reserve_bytes);
        throw;
    }
}

void TemporaryDataBuffer::flushToFile()
{
    if (!out_compressed_buf)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary file buffer writing has been finished");

    next();
    out_compressed_buf.getHolder()->next();
}

TemporaryDataReserveResult TemporaryDataBuffer::tryReserveMore(size_t num_bytes)
{
    if (!out_compressed_buf)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary file buffer writing has been finished");
    /// A refusal of the backend may make the file unwritable, so no byte may be left above it.
    chassert(offset() == 0 && out_compressed_buf.getHolder()->offset() == 0);

    if (parent->tryAddCompressedSize(num_bytes))
        return TemporaryDataReserveResult::NotEnoughSpace;

    auto result = [&]
    {
        try
        {
            return file_holder->tryReserveMore(num_bytes);
        }
        catch (...)
        {
            parent->subtractCompressedSize(num_bytes);
            throw;
        }
    }();

    if (result != TemporaryDataReserveResult::Reserved)
    {
        parent->subtractCompressedSize(num_bytes);
        return result;
    }

    reserved += num_bytes;
    return TemporaryDataReserveResult::Reserved;
}

void TemporaryDataBuffer::nextImpl()
{
    if (!out_compressed_buf)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary file buffer writing has been finished");

    out_compressed_buf->position() = position();
    out_compressed_buf->next();
    BufferBase::set(out_compressed_buf->buffer().begin(), out_compressed_buf->buffer().size(), out_compressed_buf->offset());
    updateAllocAndCheck();
}

String TemporaryDataBuffer::describeFilePath() const
{
    return file_holder->describeFilePath();
}

const DiskPtr & TemporaryDataBuffer::getDisk() const
{
    return file_holder->getDisk();
}

void TemporaryDataBuffer::cancelImpl() noexcept
{
    if (out_compressed_buf)
    {
        /// CompressedWriteBuffer doesn't call cancel/finalize for wrapped buffer
        out_compressed_buf->cancel();
        out_compressed_buf.getHolder()->cancel();
    }
}

void TemporaryDataBuffer::finalizeImpl()
{
    if (!out_compressed_buf)
        return;

    /// CompressedWriteBuffer doesn't call cancel/finalize for wrapped buffer
    out_compressed_buf->finalize();
    out_compressed_buf.getHolder()->finalize();

    updateAllocAndCheck();
    releaseReservation();
    file_holder->releaseWriteBuffer(out_compressed_buf.releaseHolder());
    out_compressed_buf.reset();
}

TemporaryDataBuffer::Stat TemporaryDataBuffer::finishWriting()
{
    /// TemporaryDataBuffer::read can be called from multiple threads
    std::call_once(write_finished, [this]
    {
        if (canceled)
            throw Exception(ErrorCodes::INVALID_STATE, "Writing to temporary file buffer was not successful");
        next();
        finalize();
    });
    return stat;
}

TemporaryDataBuffer::Stat TemporaryDataBuffer::getStat() const
{
    return stat;
}

std::unique_ptr<ReadBuffer> TemporaryDataBuffer::read()
{
    auto in = readRaw(); /// Finishes the writing, so `stat` is final
    return std::make_unique<TemporaryDataReadBuffer>(std::move(in), stat.uncompressed_size, describeFilePath());
}

std::unique_ptr<SeekableReadBuffer> TemporaryDataBuffer::readRaw(size_t buffer_size)
{
    finishWriting();

    if (stat.compressed_size == 0 && stat.uncompressed_size == 0)
        return std::make_unique<ReadBufferFromEmptyFile>();

    /// Keep buffer size less that file size, to avoid memory overhead for large amounts of small files
    buffer_size = std::min<size_t>(stat.compressed_size, buffer_size);
    return file_holder->read(buffer_size);
}

size_t TemporaryDataBuffer::startNewBlock()
{
    if (!out_compressed_buf)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary file buffer writing has been finished");

    /// After `next` all written data is compressed into the underlying buffer, so the next block starts at its end.
    next();
    return out_compressed_buf.getHolder()->count();
}

std::unique_ptr<ReadBuffer> TemporaryDataBuffer::readFromPosition(size_t position, size_t until_position)
{
    /// Keep the buffer no larger than the part to read, to avoid memory overhead for a large amount of small parts.
    auto in = readRaw(until_position ? std::min<size_t>(until_position - position, DBMS_DEFAULT_BUFFER_SIZE) : DBMS_DEFAULT_BUFFER_SIZE);
    if (until_position)
        in->setReadUntilPosition(until_position);
    in->seek(position, SEEK_SET);
    return std::make_unique<TemporaryDataReadBuffer>(std::move(in));
}

std::unique_ptr<TemporaryDataReadBuffer> TemporaryDataBuffer::readSeekable()
{
    return std::make_unique<TemporaryDataReadBuffer>(readRaw());
}

CompressedWriteBuffer & TemporaryDataBuffer::getCompressedWriteBuffer()
{
    return *out_compressed_buf;
}

void TemporaryDataBuffer::releaseReservation()
{
    if (reserved)
    {
        parent->subtractCompressedSize(reserved);
        reserved = 0;
    }
    file_holder->releaseUnusedReservation();
}

void TemporaryDataBuffer::updateAllocAndCheck()
{
    if (!out_compressed_buf)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary file buffer writing has been finished");

    size_t new_compressed_size = out_compressed_buf->getCompressedBytes();
    size_t new_uncompressed_size = out_compressed_buf->getUncompressedBytes();

    if (unlikely(new_compressed_size < stat.compressed_size || new_uncompressed_size < stat.uncompressed_size))
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Temporary file {} size decreased after write: compressed: {} -> {}, uncompressed: {} -> {}",
            file_holder ? file_holder->describeFilePath() : "NULL",
            new_compressed_size, stat.compressed_size, new_uncompressed_size, stat.uncompressed_size);
    }

    ssize_t compressed_delta = new_compressed_size - stat.compressed_size;
    ssize_t uncompressed_delta = new_uncompressed_size - stat.uncompressed_size;

    /// Report once the first bytes have reached the file, and not when the file is created: a temporary
    /// file is often pre-created and never written to, e.g. the bucket buffers of `GraceHashJoin`.
    if (compressed_delta > 0 && !reported_spilled_to_disk)
    {
        QueryExecutionCounters::markSpilledToDisk(metrics.spilled_to_disk_operator);
        reported_spilled_to_disk = true;
    }

    /// The bytes covered by the reservation are charged to the scopes already.
    size_t from_reservation = std::min(static_cast<size_t>(compressed_delta), reserved);
    parent->deltaAllocAndCheck(
        compressed_delta - static_cast<ssize_t>(from_reservation), uncompressed_delta, static_cast<size_t>(compressed_delta));
    reserved -= from_reservation;
    if (from_reservation)
        file_holder->shrinkReservation(reserved);
    stat.compressed_size = new_compressed_size;
    stat.uncompressed_size = new_uncompressed_size;

    if (metrics.bytes_compressed)
        ProfileEvents::increment(metrics.bytes_compressed.value(), compressed_delta);
    if (metrics.bytes_uncompressed)
        ProfileEvents::increment(metrics.bytes_uncompressed.value(), uncompressed_delta);
    ProfileEvents::increment(ProfileEvents::ExternalProcessingCompressedBytesTotal, compressed_delta);
    ProfileEvents::increment(ProfileEvents::ExternalProcessingUncompressedBytesTotal, uncompressed_delta);
}


void TemporaryDataBuffer::freeAlloc()
{
    if (parent)
    {
        releaseReservation();
        parent->deltaAllocAndCheck(
            -static_cast<ssize_t>(stat.compressed_size), -static_cast<ssize_t>(stat.uncompressed_size), /*written_compressed=*/0);
    }
    stat.compressed_size = 0;
    stat.uncompressed_size = 0;
}

const TemporaryDataOnDiskScope * TemporaryDataOnDiskScope::tryAddCompressedSize(size_t bytes)
{
    /// Each scope is charged with a compare-and-add, so that concurrent writers cannot both pass a check and both add.
    for (auto * scope = this; scope; scope = scope->parent.get())
    {
        const size_t limit = scope->settings.max_size_on_disk;
        size_t current = scope->stat.compressed_size.load(std::memory_order_relaxed);
        do
        {
            if (limit && current + bytes > limit)
            {
                for (auto * charged = this; charged != scope; charged = charged->parent.get())
                    charged->stat.compressed_size.fetch_sub(bytes, std::memory_order_relaxed);
                return scope;
            }
        } while (!scope->stat.compressed_size.compare_exchange_weak(current, current + bytes, std::memory_order_relaxed));
    }
    return nullptr;
}

void TemporaryDataOnDiskScope::subtractCompressedSize(size_t bytes)
{
    for (auto * scope = this; scope; scope = scope->parent.get())
    {
        if (scope->stat.compressed_size.fetch_sub(bytes, std::memory_order_relaxed) < bytes)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Negative temporary data size");
    }
}

void TemporaryDataOnDiskScope::deltaAllocAndCheck(ssize_t compressed_delta, ssize_t uncompressed_delta, size_t written_compressed)
{
    if (compressed_delta > 0)
    {
        const size_t bytes = static_cast<size_t>(compressed_delta);
        if (const auto * refused = tryAddCompressedSize(bytes))
            throw Exception(ErrorCodes::TOO_MANY_ROWS_OR_BYTES,
                "Limit for temporary files size exceeded (would consume {} / {} bytes)",
                refused->currentCompressedSize() + bytes, refused->settings.max_size_on_disk);
    }
    else if (compressed_delta < 0)
    {
        subtractCompressedSize(static_cast<size_t>(-compressed_delta));
    }

    for (auto * scope = this; scope; scope = scope->parent.get())
    {
        if (uncompressed_delta < 0)
        {
            const size_t bytes = static_cast<size_t>(-uncompressed_delta);
            if (scope->stat.uncompressed_size.fetch_sub(bytes, std::memory_order_relaxed) < bytes)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Negative temporary data size");
        }
        else
        {
            scope->stat.uncompressed_size.fetch_add(static_cast<size_t>(uncompressed_delta), std::memory_order_relaxed);
        }

        if (written_compressed)
            scope->spilled_bytes.fetch_add(written_compressed, std::memory_order_relaxed);
    }
}

TemporaryDataRawFile::TemporaryDataRawFile(TemporaryDataOnDiskScopePtr parent_, size_t size_, size_t min_free_disk_space)
    : parent(std::move(parent_))
    , size(size_)
{
    /// Throws before it changes anything, so only a failure to create the file needs the charge undone.
    parent->deltaAllocAndCheck(static_cast<ssize_t>(size), static_cast<ssize_t>(size), /*written_compressed=*/size);
    try
    {
        file_holder = parent->file_provider(parent->getSettings(), getTemporaryFileReserveSize(size, min_free_disk_space));
    }
    catch (...)
    {
        parent->deltaAllocAndCheck(-static_cast<ssize_t>(size), -static_cast<ssize_t>(size), /*written_compressed=*/0);
        throw;
    }
}

TemporaryDataRawFile::~TemporaryDataRawFile()
{
    file_holder.reset();
    parent->deltaAllocAndCheck(-static_cast<ssize_t>(size), -static_cast<ssize_t>(size), /*written_compressed=*/0);
}

void TemporaryDataRawFile::writeFrom(ReadBuffer & in)
{
    auto out = file_holder->write();
    copyData(in, *out, size);
    out->finalize();
    file_holder->releaseWriteBuffer(std::move(out));
    const auto & metrics = parent->getSettings().metrics;
    if (metrics.bytes_compressed)
        ProfileEvents::increment(metrics.bytes_compressed.value(), size);
    if (metrics.bytes_uncompressed)
        ProfileEvents::increment(metrics.bytes_uncompressed.value(), size);
    ProfileEvents::increment(ProfileEvents::ExternalProcessingCompressedBytesTotal, size);
    ProfileEvents::increment(ProfileEvents::ExternalProcessingUncompressedBytesTotal, size);
}

std::unique_ptr<SeekableReadBuffer> TemporaryDataRawFile::read(size_t buffer_size) const
{
    return file_holder->read(buffer_size);
}

void TemporaryAppendSpaceCheck::beforeAppend(const TemporaryDataBuffer & buffer, size_t reserve_size)
{
    const auto & disk = buffer.getDisk();
    if (!disk || std::ranges::find(checked_disks, disk) != checked_disks.end())
        return;

    if (!disk->reserve(reserve_size))
        throwNotEnoughSpace(reserve_size, {disk});
    checked_disks.push_back(disk);
}

TemporaryBlockStreamHolder::TemporaryBlockStreamHolder(SharedHeader header_, std::shared_ptr<TemporaryDataOnDiskScope> parent_, size_t reserve_size)
    : WrapperGuard(std::make_unique<TemporaryDataBuffer>(parent_, reserve_size), DBMS_TCP_PROTOCOL_VERSION, header_)
{
    /// Constant columns must be avoided since they are not supported in (de/)serialization, but we have to keep lazy columns
    /// to make sure NativeReader can deserialize them correctly. See NativeReader::read for more details about how lazy columns are handled.
    for (const auto & column : *header_)
        header.insert(ColumnWithTypeAndName{column.column->cloneEmpty()->convertToFullColumnIfConst(), column.type, column.name});
}

TemporaryDataBuffer::Stat TemporaryBlockStreamHolder::finishWriting() const
{
    if (!holder)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary block stream is not initialized");

    impl->flush();
    return holder->finishWriting();
}

TemporaryBlockStreamReaderHolder TemporaryBlockStreamHolder::getReadStream() const
{
    if (!holder)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary block stream is not initialized");
    return TemporaryBlockStreamReaderHolder(holder->read(), header, DBMS_TCP_PROTOCOL_VERSION);
}

TemporaryBlockStreamReaderHolder TemporaryBlockStreamHolder::getReadStream(size_t position, size_t until_position) const
{
    if (!holder)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary block stream is not initialized");
    return TemporaryBlockStreamReaderHolder(holder->readFromPosition(position, until_position), header, DBMS_TCP_PROTOCOL_VERSION);
}

TemporaryDataBuffer::~TemporaryDataBuffer()
{
    if (!finalized)
        cancel();
    freeAlloc();
}
}
