#include <base/arithmeticOverflow.h>
#include <algorithm>
#include <filesystem>
#include <memory>
#include <DataTypes/DataTypeArray.h>
#include <mutex>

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

#include <Interpreters/FileCache/FileCache.h>
#include <Interpreters/FileCache/WriteBufferToFileSegment.h>
#include <Interpreters/Context.h>

#include <Common/Exception.h>
#include <Common/NaNUtils.h>
#include <Common/filesystemHelpers.h>
#include <Common/formatReadable.h>
#include <Common/CurrentThread.h>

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

#if ENABLE_DISTRIBUTED_CACHE
    extern const Event DistrCacheTemporaryFilesCreated;
    extern const Event DistrCacheTemporaryFilesBytesWritten;
#endif
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_USE_DISTRIBUTED_CACHE;
    extern const int INVALID_STATE;
    extern const int LOGICAL_ERROR;
    extern const int NOT_ENOUGH_SPACE;
    extern const int TOO_MANY_ROWS_OR_BYTES;
}

namespace
{

inline CompressionCodecPtr getCodec(const TemporaryDataOnDiskSettings & settings)
{
    if (settings.compression_codec.empty())
        return CompressionCodecFactory::instance().get("LZ4");

    return CompressionCodecFactory::instance().get(settings.compression_codec);
}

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
    : metric_increment(metrics.current_metric)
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
            throw std::filesystem::filesystem_error(fmt::format("createBaseDirectory failed for {}", key), ec);
    }

    std::unique_ptr<WriteBuffer> write() override
    {
        return std::make_unique<WriteBufferToFileSegment>(&segment_holder->front(), /* buffer_size = */ buffer_size);
    }

    [[nodiscard]] std::unique_ptr<SeekableReadBuffer> read(size_t buffer_size_) const override
    {
        return std::make_unique<ReadBufferFromFile>(segment_holder->front().getPath(), /* buf_size = */ buffer_size_);
    }

    [[nodiscard]] String describeFilePath() const override
    {
        return fmt::format("fscache://{}", segment_holder->front().getPath());
    }

private:
    FileSegmentsHolderPtr segment_holder;
    size_t buffer_size;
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
    explicit TemporaryFileOnLocalDisk(VolumePtr volume, size_t reserve_size = 0, const TemporaryDataOnDiskSettings & settings = {})
        : TemporaryFileHolder(settings.metrics)
        , path_to_file("tmp" + toString(UUIDHelpers::generateV4()))
        , buffer_size(settings.buffer_size)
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

        return disk->readFile(path_to_file, settings);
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
            if (disk->existsFile(path_to_file))
            {
                LOG_TRACE(getLogger("TemporaryFileOnLocalDisk"), "Removing temporary file '{}'", path_to_file);
                disk->removeFile(path_to_file);
            }
            else
            {
                LOG_WARNING(getLogger("TemporaryFileOnLocalDisk"), "Temporary path '{}' does not exist in '{}' on disk {}", path_to_file, disk->getPath(), disk->getName());
            }
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

private:
    DiskPtr disk;
    String path_to_file;
    size_t buffer_size;
};

TemporaryFileProvider createTemporaryFileProvider(VolumePtr volume)
{
    if (!volume)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Volume is not initialized");
    return [volume](const TemporaryDataOnDiskSettings & settings, size_t max_size) -> std::unique_ptr<TemporaryFileHolder>
    {
        return std::make_unique<TemporaryFileOnLocalDisk>(volume, max_size, settings);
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

TemporaryDataOnDiskScopePtr TemporaryDataOnDiskScope::childScope(TemporaryDataMetrics metrics_, UInt64 buffer_size_, String compression_codec_)
{
    TemporaryDataOnDiskSettings child_settings = settings;
    child_settings.metrics = metrics_;
    if (buffer_size_)
        child_settings.buffer_size = buffer_size_;
    if (!compression_codec_.empty())
        child_settings.compression_codec = compression_codec_;
    return std::make_shared<TemporaryDataOnDiskScope>(shared_from_this(), child_settings);
}

TemporaryDataReadBuffer::TemporaryDataReadBuffer(std::unique_ptr<ReadBuffer> in_)
    : ReadBuffer(nullptr, 0)
    , compressed_buf(std::move(in_))
{
    setWorkingBuffer(compressed_buf->buffer(), compressed_buf->offset());
}

bool TemporaryDataReadBuffer::nextImpl()
{
    compressed_buf->position() = position();
    if (!compressed_buf->next())
    {
        set(compressed_buf->position(), 0);
        return false;
    }
    setWorkingBuffer(compressed_buf->buffer(), compressed_buf->offset());
    return true;
}

TemporaryDataBuffer::TemporaryDataBuffer(std::shared_ptr<TemporaryDataOnDiskScope> parent_, size_t reserve_size)
    : WriteBuffer(nullptr, 0)
    , parent(parent_)
    , file_holder(parent->file_provider(parent->getSettings(), reserve_size))
    , out_compressed_buf(file_holder->write(), getCodec(parent->getSettings()), parent->getSettings().buffer_size)
    , metrics(parent->getSettings().metrics)
{
    WriteBuffer::set(out_compressed_buf->buffer().begin(), out_compressed_buf->buffer().size());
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
    return std::make_unique<TemporaryDataReadBuffer>(readRaw());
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
    auto in = readRaw();
    if (until_position)
        in->setReadUntilPosition(until_position);
    in->seek(position, SEEK_SET);
    return std::make_unique<TemporaryDataReadBuffer>(std::move(in));
}

CompressedWriteBuffer & TemporaryDataBuffer::getCompressedWriteBuffer()
{
    return *out_compressed_buf;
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

    parent->deltaAllocAndCheck(compressed_delta, uncompressed_delta);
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
        parent->deltaAllocAndCheck(-static_cast<ssize_t>(stat.compressed_size), -static_cast<ssize_t>(stat.uncompressed_size));
    stat.compressed_size = 0;
    stat.uncompressed_size = 0;
}

/// The caller checks that a negative `delta` does not take `size` below zero.
static size_t applySizeDelta(size_t size, ssize_t delta)
{
    if (delta < 0)
        return size - common::negateIgnoreOverflow(static_cast<size_t>(delta));
    return size + static_cast<size_t>(delta);
}

/// The same as `applySizeDelta`, but atomically: the buffers of several threads update one scope concurrently.
static void addSizeDelta(std::atomic<size_t> & size, ssize_t delta)
{
    if (delta < 0)
        size.fetch_sub(common::negateIgnoreOverflow(static_cast<size_t>(delta)));
    else
        size.fetch_add(static_cast<size_t>(delta));
}

void TemporaryDataOnDiskScope::deltaAllocAndCheck(ssize_t compressed_delta, ssize_t uncompressed_delta)
{
    /// The local checks go before the update of the parent: if they throw, the parent must stay unchanged,
    /// because the caller does not account the delta and will not subtract it later.

    /// check that we don't go negative
    if ((compressed_delta < 0 && stat.compressed_size < common::negateIgnoreOverflow(static_cast<size_t>(compressed_delta))) ||
        (uncompressed_delta < 0 && stat.uncompressed_size < common::negateIgnoreOverflow(static_cast<size_t>(uncompressed_delta))))
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Negative temporary data size");
    }

    size_t new_consumption = applySizeDelta(stat.compressed_size, compressed_delta);
    if (compressed_delta > 0 && settings.max_size_on_disk && new_consumption > settings.max_size_on_disk)
        throw Exception(ErrorCodes::TOO_MANY_ROWS_OR_BYTES,
            "Limit for temporary files size exceeded (would consume {} / {} bytes)", new_consumption, settings.max_size_on_disk);

    if (parent)
        parent->deltaAllocAndCheck(compressed_delta, uncompressed_delta);

    addSizeDelta(stat.compressed_size, compressed_delta);
    addSizeDelta(stat.uncompressed_size, uncompressed_delta);
    if (compressed_delta > 0)
        spilled_bytes.fetch_add(compressed_delta, std::memory_order_relaxed);
}

TemporaryDataRawFile::TemporaryDataRawFile(TemporaryDataOnDiskScopePtr parent_, size_t size_, size_t min_free_disk_space)
    : parent(std::move(parent_))
    , size(size_)
{
    /// Throws before it changes anything, so only a failure to create the file needs the charge undone.
    parent->deltaAllocAndCheck(static_cast<ssize_t>(size), static_cast<ssize_t>(size));
    try
    {
        file_holder = parent->file_provider(parent->getSettings(), getTemporaryFileReserveSize(size, min_free_disk_space));
    }
    catch (...)
    {
        parent->deltaAllocAndCheck(-static_cast<ssize_t>(size), -static_cast<ssize_t>(size));
        throw;
    }
}

TemporaryDataRawFile::~TemporaryDataRawFile()
{
    file_holder.reset();
    parent->deltaAllocAndCheck(-static_cast<ssize_t>(size), -static_cast<ssize_t>(size));
}

std::unique_ptr<WriteBuffer> TemporaryDataRawFile::write()
{
    if (write_called)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary file {} is already written", file_holder->describeFilePath());
    write_called = true;
    return file_holder->write();
}

void TemporaryDataRawFile::finishWriting(std::unique_ptr<WriteBuffer> write_buffer)
{
    const size_t written = write_buffer->count();
    if (written > size)
    {
        write_buffer->cancel();
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary file {} got {} bytes, more than the {} bytes accounted for it",
            file_holder->describeFilePath(), written, size);
    }

    write_buffer->finalize();
    file_holder->releaseWriteBuffer(std::move(write_buffer));
    ProfileEvents::increment(ProfileEvents::ExternalProcessingCompressedBytesTotal, written);
    ProfileEvents::increment(ProfileEvents::ExternalProcessingUncompressedBytesTotal, written);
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
