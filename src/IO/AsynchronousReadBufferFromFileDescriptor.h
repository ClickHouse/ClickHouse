#pragma once

#include <IO/ReadBufferFromFileBase.h>
#include <IO/AsynchronousReader.h>
#include <Interpreters/FilesystemReadPrefetchesLog.h>
#include <Common/IThrottler.h>
#include <Common/Priority.h>

#include <optional>
#include <unistd.h>


namespace DB
{

/** Use ready file descriptor. Does not open or close a file.
  */
class AsynchronousReadBufferFromFileDescriptor : public ReadBufferFromFileBase
{
protected:
    IAsynchronousReader & reader;
    Priority base_priority;

    /// Buffer to prefetch into. Note that internal_buffer is initialized in constructor and never
    /// changed; working_buffer doesn't necessarily point into internal_buffer.
    /// The 3 buffers (internal_buffer, memory, prefetch_buffer) all have equal length when not empty.
    /// How buffers are used:
    ///  * If prefetching is used (prefetch() called), we swap buffers `prefetch` and `memory`
    ///    after each prefetched. `existing_memory` passed to constructor ends up ignored.
    ///  * If prefetching is not used (prefetch() never called), we read synchronously into
    ///    `internal_buffer`, which points either into `memory` or to `existing_memory`.
    ///  * If prefetch() is only sometimes called, the non-prefetched synchronous reads use `memory`
    ///    and ignore `existing_memory`.
    Memory<> prefetch_buffer;
    std::future<IAsynchronousReader::Result> prefetch_future;

    const size_t required_alignment = 0;  /// For O_DIRECT both file offsets and memory addresses have to be aligned.
    size_t file_offset_of_buffer_end = 0; /// What offset in file corresponds to working_buffer.end().
    size_t bytes_to_ignore = 0;           /// How many bytes the next read request, or the one in flight, skips.
    int fd;
    bool direct_io;
    ThrottlerPtr throttler;

    bool nextImpl() override;

    /// Name or some description of file.
    std::string getFileName() const override;

    void finalize();

public:
    AsynchronousReadBufferFromFileDescriptor(
        IAsynchronousReader & reader_,
        Priority priority_,
        int fd_,
        size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE,
        int flags = -1,
        char * existing_memory = nullptr,
        size_t alignment = 0,
        std::optional<size_t> file_size_ = std::nullopt,
        ThrottlerPtr throttler_ = {},
        FilesystemReadPrefetchesLogPtr prefetches_log_ = nullptr);

    ~AsynchronousReadBufferFromFileDescriptor() override;

    void prefetch(Priority priority) override;

    /// Reads whole internal buffers of the request straight into `to`.
    [[nodiscard]] size_t readBig(char * to, size_t n) override;

    int getFD() const
    {
        return fd;
    }

    off_t getPosition() override
    {
        return file_offset_of_buffer_end - (working_buffer.end() - pos) + bytes_to_ignore;
    }

    /// If 'offset' is small enough to stay in buffer after seek, then true seek in file does not happen.
    off_t seek(off_t off, int whence) override;

    /// Seek to the beginning, discarding already read data if any. Useful to reread file that changes on every read.
    void rewind();

    std::optional<size_t> tryGetFileSize() override;

    size_t getFileOffsetOfBufferEnd() const override { return file_offset_of_buffer_end; }

    bool supportsExternalBufferMode() const override { return false; }

private:
    /// True if the next logical read would start at or past the known EOF, accounting for a
    /// pending seek's bytes_to_ignore. Such a read must not be submitted: some kernels and
    /// filesystems reject an O_DIRECT read starting at EOF with EINVAL instead of returning 0.
    bool isNextReadAtOrPastKnownEOF() const
    {
        return file_size.has_value()
            && (file_offset_of_buffer_end >= *file_size
                || bytes_to_ignore >= *file_size - file_offset_of_buffer_end);
    }

    IAsynchronousReader::Request make_read_request(char * data, size_t size, Priority priority);
    std::future<IAsynchronousReader::Result> asyncReadInto(char * data, size_t size, Priority priority);
    IAsynchronousReader::Result syncReadInto(char * data, size_t size, Priority priority);

    /// Accounts a completed read request and returns the number of bytes it read.
    size_t finishRead(const IAsynchronousReader::Result & result);

    /// Reads one internal buffer straight into `to`, bypassing the working buffer. Returns 0 at EOF.
    size_t readBufferInto(char * to);

    const std::string query_id;
    const std::string current_reader_id;

    struct LastPrefetchInfo
    {
        std::chrono::system_clock::time_point submit_time;
        Priority priority;
    };
    LastPrefetchInfo last_prefetch_info;

    FilesystemReadPrefetchesLogPtr prefetches_log;

    void appendToPrefetchLog(FilesystemPrefetchState state, int64_t size, const std::unique_ptr<Stopwatch> & execution_watch);
};

}
