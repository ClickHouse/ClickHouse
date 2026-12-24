#pragma once

#include <atomic>
#include <memory>
#include <mutex>
#include <boost/noncopyable.hpp>

#include <Common/CurrentMetrics.h>
#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressedWriteBuffer.h>

#include <Disks/IVolume.h>

#include <Formats/NativeReader.h>
#include <Formats/NativeWriter.h>

#include <Interpreters/FileCache/FileSegment.h>

#include <IO/ReadBufferFromFile.h>

class FileCacheTest_TemporaryDataReadBufferSize_Test;

namespace CurrentMetrics
{
    extern const Metric TemporaryFilesUnknown;
}

namespace DB
{

class TemporaryDataOnDiskScope;
using TemporaryDataOnDiskScopePtr = std::shared_ptr<TemporaryDataOnDiskScope>;

class TemporaryDataBuffer;
using TemporaryDataBufferPtr = std::unique_ptr<TemporaryDataBuffer>;

class TemporaryFileHolder;

class FileCache;

struct TemporaryDataMetrics
{
    CurrentMetrics::Metric current_metric = CurrentMetrics::TemporaryFilesUnknown;
    std::optional<ProfileEvents::Event> bytes_compressed = {};
    std::optional<ProfileEvents::Event> bytes_uncompressed = {};
    std::optional<ProfileEvents::Event> num_files = {};

    /// Name of the operator that owns this temporary data
    std::string_view spilled_to_disk_operator = {};
};

struct TemporaryDataOnDiskSettings
{
    /// Max size on disk, if 0 there will be no limit
    size_t max_size_on_disk = 0;

    /// Compression codec for temporary data, if empty no compression will be used. LZ4 by default
    String compression_codec = {};

    /// Read/Write internal buffer size
    size_t buffer_size = DBMS_DEFAULT_BUFFER_SIZE;

    /// Counters to update when files are created or data is written
    TemporaryDataMetrics metrics;
};

/// Creates temporary files located on specified resource (disk, fs_cache, etc.)
using TemporaryFileProvider = std::function<std::unique_ptr<TemporaryFileHolder>(const TemporaryDataOnDiskSettings &, size_t)>;
TemporaryFileProvider createTemporaryFileProvider(VolumePtr volume);
TemporaryFileProvider createTemporaryFileProvider(FileCache * file_cache);
/// The files are written to the cache while it has space for them. When the cache has no space for the
/// next portion of a file, that portion and the rest of the file are written to `fallback_volume`.
TemporaryFileProvider createTemporaryFileProvider(FileCache * file_cache, VolumePtr fallback_volume);

/// The size to reserve for a temporary file of `data_size` bytes that keeps `min_free_disk_space` bytes free.
/// Throws `NOT_ENOUGH_SPACE` if the sum is not representable (`min_free_disk_space` comes from an unrestricted setting).
size_t getTemporaryFileReserveSize(size_t data_size, size_t min_free_disk_space);

/// The memory of the buffers that the writer of a temporary file holds at the same time: the file buffer and the input
/// and output buffers of the compression, each of `buffer_size` bytes. Oversized values and codec overhead can exceed it.
size_t getTemporaryFileWriteBuffersSize(size_t buffer_size);

#if ENABLE_DISTRIBUTED_CACHE
struct DistributedCacheTag
{};

TemporaryFileProvider createTemporaryFileProvider(DistributedCacheTag);
#endif

/// For a process that must not write temporary data: every file throws `NOT_IMPLEMENTED` with `reason`.
struct NoTemporaryFiles
{
    String reason;
};

TemporaryFileProvider createTemporaryFileProvider(NoTemporaryFiles no_files);

/*
 * Used to account amount of temporary data written to disk.
 * If limit is set, throws exception if limit is exceeded.
 * Data can be nested, so parent scope accounts all data written by children.
 * Scopes are: global -> per-user -> per-query -> per-purpose (sorting, aggregation, etc).
 */
class TemporaryDataOnDiskScope : boost::noncopyable, public std::enable_shared_from_this<TemporaryDataOnDiskScope>
{
public:
    /// Name of the gauge profile event reporting the current size of temporary data on disk for a query.
    static constexpr auto USAGE_EVENT_NAME = "TemporaryDataOnDiskUsage";

    struct StatAtomic
    {
        std::atomic<size_t> compressed_size;
        std::atomic<size_t> uncompressed_size;
    };

    /// Root scope
    template <typename... Args>
    explicit TemporaryDataOnDiskScope(TemporaryDataOnDiskSettings settings_, Args &&... storage_args)
        : file_provider(createTemporaryFileProvider(std::forward<Args>(storage_args)...))
        , settings(std::move(settings_))
        , max_size_on_disk(settings.max_size_on_disk)
    {}


    TemporaryDataOnDiskScope(TemporaryDataOnDiskScopePtr parent_, TemporaryDataOnDiskSettings settings_)
        : parent(std::move(parent_))
        , file_provider(parent->file_provider)
        , settings(std::move(settings_))
        , max_size_on_disk(settings.max_size_on_disk)
    {}

    TemporaryDataOnDiskScopePtr childScope(TemporaryDataMetrics metrics_, UInt64 buffer_size_ = 0, const String & compression_codec_ = {});

    const TemporaryDataOnDiskSettings & getSettings() const { return settings; }

    /// The limit for the size of temporary data in this scope (0 - unlimited). It starts as `max_size_on_disk` of
    /// the settings and can be changed later, e.g. the scope of a user takes it from the settings of the user's queries.
    size_t getMaxSizeOnDisk() const { return max_size_on_disk.load(std::memory_order_relaxed); }
    void setMaxSizeOnDisk(size_t value) { max_size_on_disk.store(value, std::memory_order_relaxed); }

    /// Currently used amount of temporary data on disk in bytes (compressed) for this scope.
    size_t currentCompressedSize() const { return stat.compressed_size.load(std::memory_order_relaxed); }

    /// Cumulative compressed bytes written by this scope and its children, including deleted files.
    size_t getSpilledBytes() const { return spilled_bytes.load(std::memory_order_relaxed); }
protected:
    friend class TemporaryDataBuffer;
    friend class TemporaryDataRawFile;

    void deltaAllocAndCheck(ssize_t compressed_delta, ssize_t uncompressed_delta);

    TemporaryDataOnDiskScopePtr parent = nullptr;

    TemporaryFileProvider file_provider;

    StatAtomic stat;
    std::atomic<size_t> spilled_bytes{0};
    const TemporaryDataOnDiskSettings settings;
    std::atomic<size_t> max_size_on_disk;
};

/** Used to hold the wrapper and wrapped object together.
  * This class provides a convenient way to manage the lifetime of both the wrapper and the wrapped object.
  * The wrapper class (Impl) stores a reference to the wrapped object (Holder), and both objects are owned by this class.
  * The lifetime of the wrapper and the wrapped object should be the same.
  * This pattern is commonly used when the caller only needs to interact with the wrapper and doesn't need to be aware of the wrapped object.
  * Examples: CompressedWriteBuffer and WriteBuffer, and NativeReader and ReadBuffer.
  */
template <typename Impl, typename Holder>
class WrapperGuard
{
public:
    template <typename ... Args>
    explicit WrapperGuard(std::unique_ptr<Holder> holder_, Args && ... args)
        : holder(std::move(holder_))
        , impl(std::make_unique<Impl>(*holder, std::forward<Args>(args)...))
    {
        chassert(holder);
        chassert(impl);
    }

    Impl * operator->() { chassert(impl); chassert(holder); return impl.get(); }
    const Impl * operator->() const { chassert(impl); chassert(holder); return impl.get(); }
    Impl & operator*() { chassert(impl); chassert(holder); return *impl; }
    const Impl & operator*() const { chassert(impl); chassert(holder); return *impl; }
    operator bool() const { return impl != nullptr; } /// NOLINT

    Holder * getHolder() { return holder.get(); }
    [[nodiscard]] const Holder * getHolder() const { return holder.get(); }
    std::unique_ptr<Holder> releaseHolder()
    {
        impl.reset();
        return std::move(holder);
    }

    void reset()
    {
        impl.reset();
        holder.reset();
    }

protected:
    std::unique_ptr<Holder> holder;
    std::unique_ptr<Impl> impl;
};

/// Owns temporary file and provides access to it.
/// On destruction, file is removed and all resources are freed.
/// Lifetime of read/write buffers should be less than lifetime of TemporaryFileHolder.
class TemporaryFileHolder
{
public:
    explicit TemporaryFileHolder(const TemporaryDataMetrics &);

    virtual std::unique_ptr<WriteBuffer> write() = 0;
    [[nodiscard]] virtual std::unique_ptr<SeekableReadBuffer> read(size_t buffer_size) const = 0;

    virtual void releaseWriteBuffer(std::unique_ptr<WriteBuffer> /*write_buffer*/)
    {}

    /// Get location for logging
    [[nodiscard]] virtual String describeFilePath() const = 0;

    /// The disk of the file, or null for a file in a cache. Returned by reference, because a copy for
    /// every append would contend on the reference count, which all the files on the disk share.
    [[nodiscard]] virtual const DiskPtr & getDisk() const;

    virtual ~TemporaryFileHolder() = default;

protected:
    /// For a file that holds a part of another temporary file: the metrics count that other file.
    struct PartOfAnotherFile {};
    explicit TemporaryFileHolder(PartOfAnotherFile) {}

private:
    std::optional<CurrentMetrics::Increment> metric_increment;
};

/// Reads raw data from temporary file
class TemporaryDataReadBuffer : public ReadBuffer
{
public:
    explicit TemporaryDataReadBuffer(std::unique_ptr<ReadBuffer> in_);

private:
    friend class ::FileCacheTest_TemporaryDataReadBufferSize_Test;

    bool nextImpl() override;

    WrapperGuard<CompressedReadBuffer, ReadBuffer> compressed_buf;
};

/// Writes raw data to buffer provided by file_holder, and accounts amount of written data in parent scope.
class TemporaryDataBuffer : public WriteBuffer
{
public:
    struct Stat
    {
        size_t compressed_size = 0;
        size_t uncompressed_size = 0;
    };

    explicit TemporaryDataBuffer(std::shared_ptr<TemporaryDataOnDiskScope> parent_, size_t reserve_size = 0);
    ~TemporaryDataBuffer() override;

    void nextImpl() override;
    void finalizeImpl() override;
    void cancelImpl() noexcept override;

    std::unique_ptr<ReadBuffer> read();
    std::unique_ptr<SeekableReadBuffer> readRaw(size_t buffer_size = DBMS_DEFAULT_BUFFER_SIZE);

    /// Puts the data written so far into separate compressed blocks and returns the position
    /// in the file from which the data written after this call can be read with `readFromPosition`.
    size_t startNewBlock();
    /// Reads the data from `position` returned by `startNewBlock`, finishes writing if needed.
    /// A nonzero `until_position` (a later `startNewBlock` result) bounds the read, so a remote file requests only that range.
    std::unique_ptr<ReadBuffer> readFromPosition(size_t position, size_t until_position = 0);

    CompressedWriteBuffer & getCompressedWriteBuffer();

    Stat finishWriting();

    Stat getStat() const;

    String describeFilePath() const;

    /// See `TemporaryFileHolder::getDisk`.
    const DiskPtr & getDisk() const;

private:
    void updateAllocAndCheck();
    void freeAlloc();

    std::shared_ptr<TemporaryDataOnDiskScope> parent;
    std::unique_ptr<TemporaryFileHolder> file_holder;
    WrapperGuard<CompressedWriteBuffer, WriteBuffer> out_compressed_buf;
    std::once_flag write_finished;

    Stat stat;
    TemporaryDataMetrics metrics;

    bool reported_spilled_to_disk = false;
};

/// A temporary file of raw bytes in a scope. `TemporaryDataBuffer` stores compressed blocks, so offsets into the original
/// data don't address it. It is accounted in the scope by the size declared at creation.
class TemporaryDataRawFile : boost::noncopyable
{
public:
    /// Throws `TOO_MANY_ROWS_OR_BYTES` or `NOT_ENOUGH_SPACE` if `size` would exceed a limit of the scope or the free disk
    /// space, keeping `min_free_disk_space` bytes free.
    TemporaryDataRawFile(TemporaryDataOnDiskScopePtr parent_, size_t size_, size_t min_free_disk_space);
    ~TemporaryDataRawFile();

    /// Fills the file with exactly the declared size from `in`; it can be read after that. Throws `NOT_ENOUGH_SPACE` if
    /// the scope stores files in a filesystem cache that can't hold it: the cache reserves space while writing.
    void writeFrom(ReadBuffer & in);
    [[nodiscard]] std::unique_ptr<SeekableReadBuffer> read(size_t buffer_size) const;

private:
    const TemporaryDataOnDiskScopePtr parent;
    const size_t size;
    std::unique_ptr<TemporaryFileHolder> file_holder;
};

/// Checks free space for the appends to existing temporary files, as the creation of a file checks its
/// reserve size. A writer that keeps appending to its files uses one object for each batch of appends,
/// and passes with every append the room that the rest of the batch needs: each disk is checked only at
/// the first append of the batch to a file on it, because a check costs a `statfs`. A file in a cache is
/// not checked, because the cache makes room for every write.
class TemporaryAppendSpaceCheck
{
public:
    /// Throws `NOT_ENOUGH_SPACE` unless the disk of `buffer` has room for `reserve_size` bytes, if the
    /// batch has not checked that disk yet. The space is reserved only for the duration of the check, as
    /// at the creation of a file.
    void beforeAppend(const TemporaryDataBuffer & buffer, size_t reserve_size);

private:
    /// The few disks of a temporary volume.
    std::vector<DiskPtr> checked_disks;
};


/// High level interfaces for reading and writing temporary data by blocks.
class TemporaryBlockStreamReaderHolder : public WrapperGuard<NativeReader, ReadBuffer>
{
public:
    using WrapperGuard<NativeReader, ReadBuffer>::WrapperGuard;
};


class TemporaryBlockStreamHolder : public WrapperGuard<NativeWriter, TemporaryDataBuffer>
{
public:
    TemporaryBlockStreamHolder(SharedHeader header_, std::shared_ptr<TemporaryDataOnDiskScope> parent_, size_t reserve_size = 0);

    [[nodiscard]] TemporaryBlockStreamReaderHolder getReadStream() const;
    /// Reads from `position` up to `until_position` (0: to the end), both returned by `TemporaryDataBuffer::startNewBlock`.
    [[nodiscard]] TemporaryBlockStreamReaderHolder getReadStream(size_t position, size_t until_position) const;

    TemporaryDataBuffer::Stat finishWriting() const; /// NOLINT(modernize-use-nodiscard): often called only for its side effect
    [[nodiscard]] const Block & getHeader() const { return header; }

private:
    Block header;
};

}
