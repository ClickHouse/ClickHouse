#include <ctime>
#include <optional>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/Exception.h>
#include <Common/CurrentMetrics.h>
#include <Common/Throttler.h>
#include <Common/filesystemHelpers.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/getRandomASCIIString.h>
#include <IO/AsynchronousReadBufferFromFileDescriptor.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteHelpers.h>
#include <base/getThreadId.h>
#include <base/arithmeticOverflow.h>


namespace ProfileEvents
{
    extern const Event AsynchronousReadWaitMicroseconds;
    extern const Event SynchronousReadWaitMicroseconds;
}

namespace CurrentMetrics
{
    extern const Metric AsynchronousReadWait;
}


namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int LOGICAL_ERROR;
}


std::string AsynchronousReadBufferFromFileDescriptor::getFileName() const
{
    return "(fd = " + toString(fd) + ")";
}

IAsynchronousReader::Request AsynchronousReadBufferFromFileDescriptor::make_read_request(char * data, size_t size, Priority priority)
{
    IAsynchronousReader::Request request;
    request.descriptor = std::make_shared<IAsynchronousReader::LocalFileDescriptor>(fd);
    request.buf = data;
    request.size = size;
    request.offset = file_offset_of_buffer_end;
    request.priority = Priority{base_priority.value + priority.value};
    request.ignore = bytes_to_ignore;
    request.direct_io = direct_io;
    return request;
}

std::future<IAsynchronousReader::Result> AsynchronousReadBufferFromFileDescriptor::asyncReadInto(char * data, size_t size, Priority priority)
{
    return reader.submit(make_read_request(data, size, priority));
}

IAsynchronousReader::Result AsynchronousReadBufferFromFileDescriptor::syncReadInto(char * data, size_t size, Priority priority)
{
    return reader.execute(make_read_request(data, size, priority));
}


void AsynchronousReadBufferFromFileDescriptor::prefetch(Priority priority)
{
    if (prefetch_future.valid())
        return;

    /// Nothing to prefetch at a known EOF: nextImpl reports EOF without submitting. An O_DIRECT
    /// read starting there returns EINVAL on some kernels/filesystems instead of 0.
    if (isNextReadAtOrPastKnownEOF())
        return;

    last_prefetch_info.submit_time = std::chrono::system_clock::now();
    last_prefetch_info.priority = priority;

    /// Will request the same amount of data that is read in nextImpl.
    prefetch_buffer.resize(internal_buffer.size());
    prefetch_future = asyncReadInto(prefetch_buffer.data(), prefetch_buffer.size(), priority);
}


void AsynchronousReadBufferFromFileDescriptor::appendToPrefetchLog(FilesystemPrefetchState state, int64_t size, const std::unique_ptr<Stopwatch> & execution_watch)
{
    prefetches_log->add([&](FilesystemReadPrefetchesLogElement & element)
    {
        element = FilesystemReadPrefetchesLogElement
        {
            .event_time = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now()),
            .query_id = query_id,
            .path = getFileName(),
            .offset = file_offset_of_buffer_end,
            .size = size,
            .prefetch_submit_time = last_prefetch_info.submit_time,
            .execution_watch = execution_watch ? std::optional<Stopwatch>(*execution_watch) : std::nullopt,
            .priority = last_prefetch_info.priority,
            .state = state,
            .thread_id = getThreadId(),
            .reader_id = current_reader_id,
        };
    });
}


bool AsynchronousReadBufferFromFileDescriptor::nextImpl()
{
    /// If internal_buffer size is empty, then read() cannot be distinguished from EOF
    chassert(!internal_buffer.empty());

    IAsynchronousReader::Result result;
    if (prefetch_future.valid())
    {
        /// Read request already in flight. Wait for its completion.

        CurrentMetrics::Increment metric_increment{CurrentMetrics::AsynchronousReadWait};
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::AsynchronousReadWaitMicroseconds);

        result = prefetch_future.get();
        prefetch_future = {};
        if (result.size - result.offset > 0)
            prefetch_buffer.swap(memory);

        if (prefetches_log)
            appendToPrefetchLog(FilesystemPrefetchState::USED, result.size, result.execution_watch);
    }
    else
    {
        /// Same guard as ReadBufferFromFileDescriptor::readImpl: with a known size, never submit
        /// a read that starts at or past EOF. Some kernels/filesystems reject such O_DIRECT reads
        /// with EINVAL instead of returning 0 (see #33372).
        if (isNextReadAtOrPastKnownEOF())
            return false;

        /// No pending request. Do synchronous read.
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::SynchronousReadWaitMicroseconds);
        /// * If prefetch() was never called, internal_buffer may point to existing_memory, so we want
        ///   to read into it while leaving `memory` empty.
        /// * If prefetch() was called, `memory` is not empty, and internal_buffer may point to
        ///   prefetch_buffer (if it initially pointed to `memory`, then `memory` and prefetch_buffer
        ///   were swapped). In this case it's important that we use `memory` instead of
        ///   `internal_buffer` here. This ensures that we never point working_buffer into
        ///   prefetch_buffer as that would cause data race if prefetch() is called afterwards.
        char * buf = memory.size() == 0 ? internal_buffer.begin() : memory.data();
        chassert(memory.size() == 0 || memory.size() == internal_buffer.size());
        result = syncReadInto(buf, internal_buffer.size(), DEFAULT_PREFETCH_PRIORITY);
    }

    size_t bytes_read = finishRead(result);

    if (bytes_read)
    {
        /// Adjust the working buffer so that it ignores `offset` bytes.
        if (result.buf == memory.data())
            working_buffer = WorkingBuffer::fromPaddedStorage(memory, result.offset, bytes_read);
        else if (result.buf == prefetch_buffer.data())
            working_buffer = WorkingBuffer::fromPaddedStorage(prefetch_buffer, result.offset, bytes_read);
        else
            working_buffer = WorkingBuffer(result.buf + result.offset, result.buf + result.size);
        pos = working_buffer.begin();
    }

    return bytes_read;
}


size_t AsynchronousReadBufferFromFileDescriptor::finishRead(const IAsynchronousReader::Result & result)
{
    /// The skipped bytes belong to the request just consumed; until then getPosition counts them.
    bytes_to_ignore = 0;

    chassert(!result.page_cache_cell);
    chassert(result.size >= result.offset);
    file_offset_of_buffer_end = result.file_offset_of_buffer_end;

    /// The local read throttler exists to keep the load on the block device within the configured
    /// budget, so the data that was copied from the OS page cache must not consume its tokens.
    /// The other throttlers that can be combined here (for backups, merges and mutations) limit
    /// the amount of work regardless of where the data came from, and still account it.
    if (throttler)
    {
        if (result.from_os_page_cache)
            throttler->throttleOSPageCacheRead(result.size);
        else
            throttler->throttle(result.size);
    }

    return result.size - result.offset;
}


size_t AsynchronousReadBufferFromFileDescriptor::readBig(char * to, size_t n)
{
    size_t bytes_copied = 0;
    while (bytes_copied < n)
    {
        if (hasPendingData())
        {
            size_t bytes_to_copy = std::min(available(), n - bytes_copied);
            ::memcpy(to + bytes_copied, pos, bytes_to_copy);
            pos += bytes_to_copy;
            bytes_copied += bytes_to_copy;
            continue;
        }

        const bool through_buffer = n - bytes_copied < internal_buffer.size() || prefetch_future.valid() || bytes_to_ignore
            || direct_io || required_alignment > 1;
        if (through_buffer)
        {
            if (!next())
                break;
            continue;
        }

        size_t bytes_read = readBufferInto(to + bytes_copied);
        if (!bytes_read)
            break;
        bytes_copied += bytes_read;
    }
    return bytes_copied;
}


size_t AsynchronousReadBufferFromFileDescriptor::readBufferInto(char * to)
{
    chassert(!isCanceled(), "ReadBuffer is canceled. Can't read from it.");
    if (isNextReadAtOrPastKnownEOF())
        return 0;

    /// As next() does.
    bytes += offset();
    /// The old data no longer ends at file_offset_of_buffer_end, so seek() must not use it.
    resetWorkingBuffer();

    size_t bytes_read = 0;
    try
    {
        IAsynchronousReader::Result result;
        {
            ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::SynchronousReadWaitMicroseconds);
            result = asyncReadInto(to, internal_buffer.size(), DEFAULT_PREFETCH_PRIORITY).get();
        }
        bytes_read = finishRead(result);
    }
    catch (...)
    {
        /// As next() does.
        cancel();
        throw;
    }

    bytes += bytes_read;
    return bytes_read;
}


void AsynchronousReadBufferFromFileDescriptor::finalize()
{
    if (prefetch_future.valid())
    {
        prefetch_future.wait();
        prefetch_future = {};
        last_prefetch_info = {};
    }
}


AsynchronousReadBufferFromFileDescriptor::AsynchronousReadBufferFromFileDescriptor(
    IAsynchronousReader & reader_,
    Priority priority_,
    int fd_,
    size_t buf_size,
    int flags,
    char * existing_memory,
    size_t alignment,
    std::optional<size_t> file_size_,
    ThrottlerPtr throttler_,
    FilesystemReadPrefetchesLogPtr prefetches_log_)
    : ReadBufferFromFileBase(buf_size, existing_memory, alignment, file_size_)
    , reader(reader_)
    , base_priority(priority_)
    , required_alignment(alignment)
    , fd(fd_)
    , throttler(throttler_)
    , query_id(CurrentThread::isInitialized() && CurrentThread::get().tryGetQueryContext() != nullptr ? CurrentThread::getQueryId() : "")
    , current_reader_id(getRandomASCIIString(8))
    , prefetches_log(prefetches_log_)
{
    if (required_alignment > buf_size)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Too large alignment. Cannot have required_alignment greater than buf_size: {} > {}. It is a bug",
            required_alignment,
            buf_size);

    prefetch_buffer.alignment = alignment;

    direct_io = (flags != -1) && (flags & O_DIRECT);
}

AsynchronousReadBufferFromFileDescriptor::~AsynchronousReadBufferFromFileDescriptor()
{
    finalize();
}


/// If 'offset' is small enough to stay in buffer after seek, then true seek in file does not happen.
off_t AsynchronousReadBufferFromFileDescriptor::seek(off_t offset, int whence)
{
    size_t new_pos = 0;
    if (whence == SEEK_SET)
    {
        if (offset < 0)
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Seek position is out of bound: {}", offset);
        new_pos = static_cast<size_t>(offset);
    }
    else if (whence == SEEK_CUR)
    {
        /// Keep the target signed until it is checked, so that a backward seek past the start cannot wrap around.
        off_t target = 0;
        if (common::addOverflow(getPosition(), offset, target) || target < 0)
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Seek position is out of bound: {} {:+}", getPosition(), offset);
        new_pos = static_cast<size_t>(target);
    }
    else
    {
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "ReadBufferFromFileDescriptor::seek expects SEEK_SET or SEEK_CUR as whence");
    }

    /// Position is unchanged.
    if (new_pos == static_cast<size_t>(getPosition()))
        return new_pos;

    bool read_from_prefetch = false;
    while (true)
    {
        if (bytes_to_ignore == 0
            && file_offset_of_buffer_end - working_buffer.size() <= new_pos
            && new_pos <= file_offset_of_buffer_end)
        {
            /// Position is still inside the buffer.
            /// Probably it is at the end of the buffer - then we will load data on the following 'next' call.

            pos = working_buffer.end() - file_offset_of_buffer_end + new_pos;
            chassert(pos >= working_buffer.begin());
            chassert(pos <= working_buffer.end());

            return new_pos;
        }
        if (prefetch_future.valid())
        {
            read_from_prefetch = true;

            /// Read from prefetch buffer and recheck if the new position is valid inside.
            if (nextImpl())
                continue;
        }

        /// Prefetch is cancelled because of seek.
        if (read_from_prefetch)
        {
            if (prefetches_log)
                appendToPrefetchLog(FilesystemPrefetchState::CANCELLED_WITH_SEEK, -1, nullptr);
        }

        break;
    }

    chassert(!prefetch_future.valid());

    /// Position is out of the buffer, we need to do real seek.
    off_t seek_pos = required_alignment > 1
        ? new_pos / required_alignment * required_alignment
        : new_pos;

    /// First reset the buffer so the next read will fetch new data to the buffer.
    resetWorkingBuffer();

    /// Just update the info about the next position in file.

    file_offset_of_buffer_end = seek_pos;
    bytes_to_ignore = new_pos - seek_pos;

    if (bytes_to_ignore >= internal_buffer.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Logical error in AsynchronousReadBufferFromFileDescriptor, bytes_to_ignore ({}"
                        ") >= internal_buffer.size() ({})", bytes_to_ignore, internal_buffer.size());

    /// Return the position we are actually at, not `seek_pos`. With O_DIRECT (`required_alignment > 1`)
    /// `seek_pos` is `new_pos` rounded down to the alignment, and the difference is accounted for by
    /// `bytes_to_ignore` (which `getPosition` includes), so the buffer is positioned at `new_pos`.
    /// Returning `seek_pos` would break callers that take the returned value as the new position
    /// (see `ReadBufferFromEncryptedFile`).
    return static_cast<off_t>(new_pos);
}


void AsynchronousReadBufferFromFileDescriptor::rewind()
{
    if (prefetch_future.valid())
    {
        prefetch_future.wait();
        prefetch_future = {};
    }

    /// Clearing the buffer with existing data. New data will be read on subsequent call to 'next'.
    working_buffer.resize(0);
    pos = working_buffer.begin();
    file_offset_of_buffer_end = 0;
    bytes_to_ignore = 0;

    /// A previous read cycle may have failed, leaving the buffer in a canceled state.
    /// Reset so the next read cycle can proceed normally after rewind.
    canceled = false;
}

std::optional<size_t> AsynchronousReadBufferFromFileDescriptor::tryGetFileSize()
{
    return getSizeFromFileDescriptor(fd, getFileName());
}

}
