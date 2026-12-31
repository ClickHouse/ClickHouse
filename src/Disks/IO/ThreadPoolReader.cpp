#include <IO/PlatformFileIO.h>
#include <Disks/IO/ThreadPoolReader.h>
#include <future>
#include <optional>
#include <fcntl.h>
#include <unistd.h>

#include <IO/preadNoWait.h>
#include <Poco/Event.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadPool.h>
#include <Common/assert_cast.h>
#include <Common/setThreadName.h>


namespace ProfileEvents
{
    extern const Event ThreadPoolReaderPageCacheHit;
    extern const Event ThreadPoolReaderPageCacheHitBytes;
    extern const Event ThreadPoolReaderPageCacheHitElapsedMicroseconds;
    extern const Event ThreadPoolReaderPageCacheMiss;
    extern const Event ThreadPoolReaderPageCacheMissBytes;
    extern const Event ThreadPoolReaderPageCacheMissElapsedMicroseconds;
    extern const Event AsynchronousReaderIgnoredBytes;

    extern const Event ReadBufferFromFileDescriptorReadFailed;
    extern const Event ReadBufferFromFileDescriptorReadBytes;
    extern const Event DiskReadElapsedMicroseconds;
}

namespace CurrentMetrics
{
    extern const Metric Read;
    extern const Metric ThreadPoolFSReaderThreads;
    extern const Metric ThreadPoolFSReaderThreadsActive;
    extern const Metric ThreadPoolFSReaderThreadsScheduled;
}


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_READ_FROM_FILE_DESCRIPTOR;
}

ThreadPoolReader::ThreadPoolReader(size_t pool_size, size_t queue_size_)
    : pool(std::make_unique<ThreadPool>(CurrentMetrics::ThreadPoolFSReaderThreads, CurrentMetrics::ThreadPoolFSReaderThreadsActive, CurrentMetrics::ThreadPoolFSReaderThreadsScheduled, pool_size, pool_size, queue_size_))
{
}

namespace
{

/// Tries to read the data from the OS page cache without blocking (`preadv2` with `RWF_NOWAIT`).
/// Returns `std::nullopt` if the data is not in the page cache (or the check is not possible),
/// so the read has to be done with a blocking `pread`.
std::optional<IAsynchronousReader::Result> tryReadFromPageCache([[maybe_unused]] const IAsynchronousReader::Request & request, [[maybe_unused]] int fd)
{
#if defined(OS_LINUX)
    /// Check if data is already in page cache with preadv2 syscall.
    /// It is not usable on every system - see `preadNoWaitUnavailableReason`. Then every read is
    /// done with a blocking `pread`, which is why `applySettingsQuirks` switches the default
    /// `local_filesystem_read_method` from 'pread_threadpool' to 'pread' on such a system.
    ///
    /// RWF_NOWAIT is ignored for O_DIRECT (mostly, it may return EAGAIN if it cannot lock the inode in case of ext4, see [1])
    ///   [1]: https://git.kernel.org/pub/scm/linux/kernel/git/torvalds/linux.git/commit/?id=548feebec7e93e58b647dba70b3303dcb569c914
    /// The O_DIRECT check comes first: the support check runs a raw `preadv2` probe on the first
    /// call, and a kill-on-deny `seccomp` profile must not see the probe for a read that never
    /// looks at the page cache.
    if (request.direct_io || !preadNoWaitUnavailableReason().empty())
        return std::nullopt;

    /// It reports real time spent including the time spent while thread was preempted doing nothing.
    /// And it is Ok for the purpose of this watch (it is used to lower the number of threads to read from tables).
    /// Sometimes it is better to use taskstats::blkio_delay_total, but it is quite expensive to get it.
    Stopwatch watch(CLOCK_MONOTONIC);

    SCOPE_EXIT({
        watch.stop();

        ProfileEvents::increment(ProfileEvents::ThreadPoolReaderPageCacheHitElapsedMicroseconds, watch.elapsedMicroseconds());
        ProfileEvents::increment(ProfileEvents::DiskReadElapsedMicroseconds, watch.elapsedMicroseconds());
    });

    size_t bytes_read = 0;
    while (!bytes_read)
    {
        ssize_t res = 0;

        {
            CurrentMetrics::Increment metric_increment{CurrentMetrics::Read};
            res = preadNoWait(fd, request.buf, request.size, request.offset);
        }

        if (!res)
        {
            /// The file has ended.
            return IAsynchronousReader::Result{ .buf = nullptr, .size = 0, .offset = 0, .file_offset_of_buffer_end = request.offset };
        }

        if (-1 == res)
        {
            if (isPreadNoWaitUnavailable(errno))
            {
                /// No support for the syscall or the flag in the Linux kernel, or it is rejected
                /// by a `seccomp` profile. It shouldn't happen, because the system call is probed
                /// beforehand, but a particular filesystem can still reject the flag
                /// (`tmpfs` answers `EOPNOTSUPP`, for example).
                /// The data will be read with a blocking `pread`.
                return std::nullopt;
            }
            if (errno == EAGAIN)
            {
                /// Data is not available in page cache. Will be read with a blocking `pread`.
                return std::nullopt;
            }
            if (errno == EINTR)
            {
                /// Interrupted by a signal.
                continue;
            }

            ProfileEvents::increment(ProfileEvents::ReadBufferFromFileDescriptorReadFailed);
            throw ErrnoException(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, "Cannot read from file {}", fd);
        }

        bytes_read += res;
    }

    /// Read successfully from page cache.
    ProfileEvents::increment(ProfileEvents::ThreadPoolReaderPageCacheHit);
    ProfileEvents::increment(ProfileEvents::ThreadPoolReaderPageCacheHitBytes, bytes_read);
    ProfileEvents::increment(ProfileEvents::ReadBufferFromFileDescriptorReadBytes, bytes_read);
    ProfileEvents::increment(ProfileEvents::AsynchronousReaderIgnoredBytes, request.ignore);

    return IAsynchronousReader::Result{ .buf = request.buf, .size = bytes_read, .offset = request.ignore, .file_offset_of_buffer_end = request.offset + bytes_read, .from_os_page_cache = true };
#else
    return std::nullopt;
#endif
}

/// Reads the data with a blocking `pread`. It is called after `tryReadFromPageCache` did not find the data in the page cache.
IAsynchronousReader::Result readBlocking(const IAsynchronousReader::Request & request, int fd)
{
    Stopwatch watch(CLOCK_MONOTONIC);
    SCOPE_EXIT({
        watch.stop();

        ProfileEvents::increment(ProfileEvents::ThreadPoolReaderPageCacheMissElapsedMicroseconds, watch.elapsedMicroseconds());
        ProfileEvents::increment(ProfileEvents::DiskReadElapsedMicroseconds, watch.elapsedMicroseconds());
    });

    size_t bytes_read = 0;
    while (!bytes_read)
    {
        ssize_t res = 0;

        {
            CurrentMetrics::Increment metric_increment{CurrentMetrics::Read};
            res = platformPRead(fd, request.buf, request.size, request.offset);
        }

        /// File has ended.
        if (!res)
            break;

        if (-1 == res && errno != EINTR)
        {
            ProfileEvents::increment(ProfileEvents::ReadBufferFromFileDescriptorReadFailed);
            throw ErrnoException(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, "Cannot read from file {}", fd);
        }

        if (res > 0)
            bytes_read += res;
    }

    watch.stop();

    ProfileEvents::increment(ProfileEvents::ThreadPoolReaderPageCacheMissBytes, bytes_read);
    ProfileEvents::increment(ProfileEvents::ReadBufferFromFileDescriptorReadBytes, bytes_read);
    ProfileEvents::increment(ProfileEvents::AsynchronousReaderIgnoredBytes, request.ignore);

    return IAsynchronousReader::Result{ .buf = request.buf, .size = bytes_read, .offset = request.ignore, .file_offset_of_buffer_end = request.offset + bytes_read };
}

}

std::future<IAsynchronousReader::Result> ThreadPoolReader::submit(Request request)
{
    /// If size is zero, then read() cannot be distinguished from EOF
    chassert(request.size);

    int fd = assert_cast<const LocalFileDescriptor &>(*request.descriptor).fd;

    {
        /// The result (or the error) of the page cache read is delivered through the future, as for a read in the thread pool.
        std::promise<Result> promise;
        std::future<Result> future = promise.get_future();
        try
        {
            if (auto result = tryReadFromPageCache(request, fd))
            {
                promise.set_value(std::move(*result));
                return future;
            }
        }
        catch (...)
        {
            promise.set_exception(std::current_exception());
            return future;
        }
    }

    ProfileEvents::increment(ProfileEvents::ThreadPoolReaderPageCacheMiss);

    /// Not through `std::function`, so that the callback is stored in the task without an allocation of its own.
    return scheduleFromThreadPoolUnsafe<Result>([request, fd]() -> Result
    {
        return readBlocking(request, fd);
    }, *pool, ThreadName::READ_THREAD_POOL, request.priority);
}

IAsynchronousReader::Result ThreadPoolReader::execute(Request request)
{
    /// The caller waits for the result anyway, so read on the current thread instead of handing the read off to
    /// the thread pool. The page cache check is kept: a read from the page cache is reported with
    /// `from_os_page_cache`, so it is not charged to the local read throttler (see `max_local_read_bandwidth`).
    chassert(request.size);

    int fd = assert_cast<const LocalFileDescriptor &>(*request.descriptor).fd;

    if (auto result = tryReadFromPageCache(request, fd))
        return std::move(*result);

    ProfileEvents::increment(ProfileEvents::ThreadPoolReaderPageCacheMiss);
    return readBlocking(request, fd);
}

void ThreadPoolReader::wait()
{
    pool->wait();
}

}
