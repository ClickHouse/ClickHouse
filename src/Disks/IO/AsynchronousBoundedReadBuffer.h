#pragma once

#include <atomic>
#include <chrono>
#include <mutex>
#include <utility>
#include <IO/AsynchronousReader.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadSettings.h>
#include <IO/IReadBufferMetadataProvider.h>
#include <Interpreters/FilesystemReadPrefetchesLog.h>

namespace Poco { class Logger; }

namespace DB
{

struct AsyncReadCounters;
using AsyncReadCountersPtr = std::shared_ptr<AsyncReadCounters>;
class ReadBufferFromRemoteFSGather;
class RemoteFSFileDescriptor;

class AsynchronousBoundedReadBuffer : public ReadBufferFromFileBase, public IReadBufferMetadataProvider
{
public:
    using Impl = ReadBufferFromFileBase;
    using ImplPtr = std::unique_ptr<Impl>;

    explicit AsynchronousBoundedReadBuffer(
        ImplPtr impl_,
        IAsynchronousReader & reader_,
        size_t buffer_size_,
        size_t min_bytes_for_seek_,
        Priority priority_,
        size_t page_cache_block_size_,
        bool enable_prefetches_log_,
        AsyncReadCountersPtr async_read_counters_ = nullptr,
        FilesystemReadPrefetchesLogPtr prefetches_log_ = nullptr);

    ~AsynchronousBoundedReadBuffer() override;

    String getFileName() const override { return file_name; }

    String getInfoForLog() override;

    off_t seek(off_t offset_, int whence) override;

    void prefetch(Priority priority) override;

    void setReadUntilPosition(size_t position) override; /// [..., position).

    void setReadUntilEnd() override { setReadUntilPosition(getFileSize()); }

    /// Its prefetches stay below the read-until position, so within the bounds.
    void setReadBounds(size_t left, size_t right) override { impl->setReadBounds(left, right); }

    size_t getFileOffsetOfBufferEnd() const override  { return file_offset_of_buffer_end; }

    off_t getPosition() override { return file_offset_of_buffer_end - available() + bytes_to_ignore; }

    /// Used only for unit test.
    const ImplPtr & getImpl() { return impl; }

    /// NOTE: readBigAt does not use the async logic of AsynchronousBoundedReadBuffer; it calls impl's
    /// (when supported). An in-flight prefetch is consumed first (readBigAt must not run against impl
    /// concurrently with it) and its data is retained: readBigAt calls serve from it when covered.
    bool supportsReadAt() override { return impl->supportsReadAt(); }
    bool readsThroughPageCache() const override { return impl->readsThroughPageCache(); }

    /// Reads into `memory` (or prefetch_buffer), not into the pointer set via `ReadBuffer::set`.
    /// Same reasoning as `AsynchronousReadBufferFromFileDescriptor::supportsExternalBufferMode`.
    bool supportsExternalBufferMode() const override { return false; }

    size_t readBigAt(char * to, size_t n, size_t range_begin, const std::function<bool(size_t)> & progress_callback) const override;

    std::optional<Field> getMetadata(const String & name) const override;

private:
    const ImplPtr impl;
    const Priority base_priority;
    const size_t page_cache_block_size;
    const bool enable_prefetches_log;
    size_t buffer_size;
    const size_t min_bytes_for_seek;
    const String file_name;
    IAsynchronousReader & reader;

    size_t file_offset_of_buffer_end = 0;
    std::optional<size_t> read_until_position;
    /// If nonzero then working_buffer is empty.
    /// If a prefetch is in flight, the prefetch task has been instructed to ignore this many bytes.
    size_t bytes_to_ignore = 0;

    Memory<> prefetch_buffer;
    /// mutable: a pending prefetch may be consumed from the const readBigAt().
    mutable std::future<IAsynchronousReader::Result> prefetch_future;
    /// Guards consumption of prefetch_future from readBigAt, which may be called concurrently,
    /// and the wait for it in getMetadata, which must not read from impl while a prefetch is in flight.
    /// The sequential interface must not be called in parallel with them, so it takes no locks.
    mutable std::mutex prefetch_future_mutex;
    /// Lock-free check for readBigAt and getMetadata whether a prefetch is in flight.
    mutable std::atomic<bool> prefetch_pending{false};
    /// A prefetch consumed by readBigAt, retained so that any readBigAt call can serve data from it.
    /// Immutable once published (by the store to prefetch_pending); reset by the sequential prefetch.
    mutable std::optional<IAsynchronousReader::Result> prefetch_result;

    /// When using userspace page cache, we directly use memory owned by the cache instead of
    /// allocating our own buffers.
    bool use_page_cache = false;
    PageCacheCellPtr page_cache_cell;

    const std::string query_id;
    const std::string current_reader_id;

    LoggerPtr log;

    AsyncReadCountersPtr async_read_counters;
    FilesystemReadPrefetchesLogPtr prefetches_log;

    struct LastPrefetchInfo
    {
        std::chrono::system_clock::time_point submit_time;
        Priority priority;
        std::shared_ptr<const RemoteFSFileDescriptor> descriptor;
    };
    mutable LastPrefetchInfo last_prefetch_info;

    bool nextImpl() override;

    void finalize();

    bool hasPendingDataToRead();

    void appendToPrefetchLog(
        FilesystemPrefetchState state,
        int64_t size,
        const std::unique_ptr<Stopwatch> & execution_watch);

    std::future<IAsynchronousReader::Result> readAsync(char * data, size_t size, Priority priority);

    IAsynchronousReader::Result readSync(char * data, size_t size);

    void resetPrefetch(FilesystemPrefetchState state);
};

}
