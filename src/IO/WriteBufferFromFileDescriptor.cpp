#include <unistd.h>
#include <IO/PlatformFileIO.h>
#include <cerrno>
#include <climits>
#include <cstring>
#if !defined(OS_WINDOWS)
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#endif
#include <sys/stat.h>
#include <algorithm>

#include <Common/Throttler.h>
#include <Common/Exception.h>
#include <Common/ErrnoException.h>
#include <Common/ProfileEvents.h>
#include <Common/CurrentMetrics.h>
#include <Common/Stopwatch.h>
#include <base/arithmeticOverflow.h>
#include <base/scope_guard.h>

#include <IO/WriteBufferFromFileDescriptor.h>
#include <IO/WriteHelpers.h>


namespace ProfileEvents
{
    extern const Event WriteBufferFromFileDescriptorWrite;
    extern const Event WriteBufferFromFileDescriptorWriteFailed;
    extern const Event WriteBufferFromFileDescriptorWriteBytes;
    extern const Event DiskWriteElapsedMicroseconds;
    extern const Event FileSync;
    extern const Event FileSyncElapsedMicroseconds;
}

namespace CurrentMetrics
{
    extern const Metric Write;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_WRITE_TO_FILE_DESCRIPTOR;
    extern const int CANNOT_FSYNC;
    extern const int CANNOT_SEEK_THROUGH_FILE;
    extern const int CANNOT_TRUNCATE_FILE;
    extern const int CANNOT_FSTAT;
}


void WriteBufferFromFileDescriptor::setCancellationHook(
    std::function<bool()> cancellation_hook_, std::function<bool()> interruption_hook_)
{
    cancellation_hook = std::move(cancellation_hook_);
    interruption_hook = std::move(interruption_hook_);

    if (cancellation_hook)
        initializeResponsiveWriteState();
}


void WriteBufferFromFileDescriptor::initializeResponsiveWriteState()
{
    if (responsive_write_state_initialized)
        return;
    responsive_write_state_initialized = true;

#if defined(OS_WINDOWS)
    /// Windows has no `poll` for a descriptor that is not a socket, and no way to re-open a console
    /// or a pipe with a private non-blocking handle the way it is done below. Keep the descriptor
    /// classified as non-blocking, so that `nextImpl` uses ordinary blocking writes as before and
    /// `writeBestEffort` writes the message directly.
#else
    /// Classify the sink once per descriptor. Only a pipe/FIFO, a socket or a terminal can block
    /// in write() when the sink is slow or stuck, so only these need the special treatment: the
    /// responsive write path of nextImpl (while a cancellation hook is installed) waits for
    /// writability and writes in a way that cannot sleep indefinitely, and writeBestEffort uses
    /// the same discipline to honor its budget. A regular file never blocks on write, and a
    /// non-tty character device such as /dev/null does not block either, so such descriptors keep
    /// using a single large write for throughput - otherwise a common pattern like
    /// `clickhouse-client --query ... > /dev/null` would regress to one poll and one small write
    /// per chunk. If fstat fails, assume the descriptor can block and use the safe (responsive)
    /// path.
    {
        struct stat stat_buf{};
        if (0 != ::fstat(fd, &stat_buf))
            cancellation_fd_can_block = true;
        else
        {
            const bool is_tty = (0 != ::isatty(fd));
            cancellation_fd_is_socket = S_ISSOCK(stat_buf.st_mode);
            cancellation_fd_is_pipe = S_ISFIFO(stat_buf.st_mode);
            cancellation_fd_can_block = cancellation_fd_is_pipe || cancellation_fd_is_socket || is_tty;

            /// For a terminal, poll() + a blocking write capped at PIPE_BUF is not enough to stay
            /// responsive: POLLOUT only promises *some* room, and a blocking tty write() sleeps
            /// until the whole chunk is accepted, so it can hang on a terminal that stops draining
            /// (the headline case of #22426). A non-blocking write is needed, but O_NONBLOCK must
            /// not be set on `fd` itself: the flag lives on the open file description, which a
            /// terminal fd shares with fd 2 and the parent shell, so it would leak to unrelated
            /// writers (see 3f8b12c2736). Instead, re-open the terminal by its path to get a private
            /// open file description with O_NONBLOCK - unlike dup() (and the BSD/macOS /dev/fd
            /// equivalent, which behaves like dup() and would reintroduce the leak), a plain
            /// path-based open() of a device file always creates an independent OFD. On Linux,
            /// /proc/self/fd/<fd> resolves to that path without needing readlink(); on Darwin,
            /// fcntl(F_GETPATH) recovers it explicitly; elsewhere (e.g. FreeBSD, which has neither)
            /// ttyname_r() recovers it portably - the re-open is attempted only for a terminal, so
            /// it is always applicable. A failed re-open falls back to the bounded blocking write
            /// below. The descriptor is kept for the lifetime of this buffer, so repeated hook
            /// installations (one per query in the client) reuse it.
#if defined(OS_LINUX)
            if (is_tty && nonblocking_write_fd < 0)
            {
                const std::string proc_fd_path = "/proc/self/fd/" + toString(fd);
                nonblocking_write_fd = ::open(proc_fd_path.c_str(), O_WRONLY | O_CLOEXEC | O_NOCTTY | O_NONBLOCK);
            }
#elif defined(OS_DARWIN)
            if (is_tty && nonblocking_write_fd < 0)
            {
                char tty_path[PATH_MAX];
                if (0 == ::fcntl(fd, F_GETPATH, tty_path))
                    nonblocking_write_fd = ::open(tty_path, O_WRONLY | O_CLOEXEC | O_NOCTTY | O_NONBLOCK);
            }
#else
            if (is_tty && nonblocking_write_fd < 0)
            {
                char tty_path[PATH_MAX];
                if (0 == ::ttyname_r(fd, tty_path, sizeof(tty_path)))
                    nonblocking_write_fd = ::open(tty_path, O_WRONLY | O_CLOEXEC | O_NOCTTY | O_NONBLOCK);
            }
#endif
        }
    }
#endif
}


int WriteBufferFromFileDescriptor::openTransientNonblockingPipeDescriptor() const
{
    /// After poll() reports a pipe writable, a blocking write of at most PIPE_BUF bytes cannot
    /// block only as long as nobody else writes to the pipe: PIPE_BUF guarantees atomicity, not
    /// that the room observed by poll() is still there. When another writer shares the pipe (e.g.
    /// `2>&1` into a pipe, with server logs written from another thread), it can take the room
    /// between our poll() and write(), and the blocking write then sleeps until the reader drains,
    /// possibly forever. So write through a non-blocking descriptor, which fails with EAGAIN
    /// instead. As for a terminal, O_NONBLOCK must not be set on `fd` itself (it is shared with
    /// other writers through the open file description), but on Linux re-opening a pipe or a FIFO
    /// via /proc/self/fd creates an independent open file description of the same pipe.
    ///
    /// Unlike the terminal descriptor, this one is not kept for the lifetime of the buffer: an
    /// extra write end keeps the pipe open, so a reader waiting for EOF (e.g. a pager after
    /// ShellCommand closes its stdin) would wait for this buffer to be destroyed. It is opened per
    /// flush and closed before returning. If the re-open fails (e.g. ENXIO when the pipe has no
    /// reader), the caller falls back to `fd`, whose write then reports the error as usual.
    ///
    /// This is a Linux-only guarantee. Other platforms (macOS, FreeBSD) have no portable way to
    /// obtain an independent open file description of an anonymous pipe (`/dev/fd/N` duplicates
    /// the descriptor, sharing its flags), and setting O_NONBLOCK on the shared `fd` would change
    /// the behavior of every other writer. There the PIPE_BUF-capped blocking write remains: it
    /// stays responsive to cancellation when this buffer is the only writer of the pipe (the
    /// usual case), but can still block until the reader drains when another writer takes the
    /// room between poll() and write().
#if defined(OS_LINUX)
    if (!cancellation_fd_is_pipe || nonblocking_write_fd >= 0)
        return -1;
    const std::string proc_fd_path = "/proc/self/fd/" + toString(fd);
    return ::open(proc_fd_path.c_str(), O_WRONLY | O_CLOEXEC | O_NONBLOCK);
#else
    return -1;
#endif
}


void WriteBufferFromFileDescriptor::nextImpl()
{
    if (!offset())
        return;

    /// While a best-effort flush budget is set (e.g. clearing the progress indication on Ctrl+C,
    /// when the terminal may be exactly what is stuck), flush with the same bounded discipline as
    /// writeBestEffort: attempt the write within the budget and drop whatever the sink did not
    /// accept, without throwing. This takes precedence over the cancellation hook below - such
    /// writes are wanted precisely while the query is already being cancelled, just not at the
    /// price of blocking on a stuck sink.
    if (best_effort_flush_budget_ms)
    {
        writeBestEffort(std::string_view(working_buffer.begin(), offset()), *best_effort_flush_budget_ms);
        return;
    }

    /// Whether the write has to stay responsive to cancellation: a hook is installed and the sink
    /// is one that can actually block (see initializeResponsiveWriteState).
    const bool responsive_writes = cancellation_hook && cancellation_fd_can_block;

    /// The operation was cancelled (e.g. the user pressed Ctrl+C in the client) - discard the
    /// buffered data instead of writing it, so the output stops promptly. This is done only for a
    /// sink that can block: a regular file (or a non-tty character device such as /dev/null) never
    /// makes the client hang, so its buffered data - typically the tail or the format footer of an
    /// already produced result - is written out as usual instead of being silently lost. Callers
    /// arming such descriptors (`stdout > file`, a regular-file `INTO OUTFILE`,
    /// `--server_logs_file=/path`) rely on that: for them the hook is a no-op.
    if (responsive_writes && cancellation_hook())
        return;

    Stopwatch watch;

    /// While the write has to stay responsive, keep it interruptible by cancellation. Otherwise a
    /// Ctrl+C would only set the cancellation flag while we stay stuck in the write(), because the
    /// interrupting signal can be delivered to another thread and thus not interrupt this write()
    /// at all. Wait for the descriptor to become writable in small steps, checking for cancellation
    /// in between, issue writes that cannot sleep indefinitely, and discard the rest of the buffer
    /// once cancellation is requested - or, on the first interrupt signal of a query that stops
    /// only on a later one, as soon as the sink turns out to have no room at all (see below).
    /// A terminal or a pipe is written through a private non-blocking
    /// descriptor of the same sink (see initializeResponsiveWriteState and
    /// openTransientNonblockingPipeDescriptor), so the write fails with EAGAIN instead of
    /// sleeping when the sink stops draining.
    const int transient_pipe_fd = responsive_writes ? openTransientNonblockingPipeDescriptor() : -1;
    SCOPE_EXIT({
        if (transient_pipe_fd >= 0)
        {
            [[maybe_unused]] int err = ::close(transient_pipe_fd);
            chassert(!(err && errno == EBADF));
        }
    });

    int write_fd = fd;
    if (responsive_writes && nonblocking_write_fd >= 0)
        write_fd = nonblocking_write_fd;
    else if (transient_pipe_fd >= 0)
        write_fd = transient_pipe_fd;

    size_t bytes_written = 0;
    const auto preserve_unwritten_data = [&]
    {
        const size_t bytes_left = offset() - bytes_written;

        /// WriteBuffer::next() restores pos to nextimpl_working_buffer_offset after this
        /// method returns. Keep at least as much free capacity as the retained suffix occupies:
        /// with too little room (e.g. a single byte) every following WriteBuffer::write() would
        /// fill it at once and come back here for another poll() timeout, so appending to a
        /// stuck sink would progress by a few bytes per timeout and delay the caller (e.g. the
        /// client sending the first-stage `Cancel`) for a very long time. Doubling the capacity
        /// makes the number of such timeouts logarithmic in the amount of retained data.
        if (bytes_left * 2 > working_buffer.size())
        {
            String unwritten_data(working_buffer.begin() + bytes_written, bytes_left);
            resize(bytes_left * 2);
            std::memcpy(working_buffer.begin(), unwritten_data.data(), bytes_left);
        }
        else
        {
            std::memmove(working_buffer.begin(), working_buffer.begin() + bytes_written, bytes_left);
        }

        nextimpl_working_buffer_offset = bytes_left;

        /// WriteBuffer::next() will add the whole flushed size to `bytes`, but the retained
        /// suffix is still in the working buffer and is counted again by count() through the
        /// restored offset. Account only for the bytes that actually left the buffer, so that
        /// count() stays the number of bytes written into this buffer (formats such as ORC and
        /// Parquet use it as the file offset). Unsigned wrap-around here is intentional and
        /// is undone by that addition.
        bytes = common::subIgnoreOverflow(bytes, bytes_left);
    };
    while (bytes_written != offset())
    {
        size_t bytes_to_write = offset() - bytes_written;

#if !defined(OS_WINDOWS)
        /// On Windows `responsive_writes` is always false, see `initializeResponsiveWriteState`.
        if (responsive_writes)
        {
            if (cancellation_hook())
                return;

            pollfd poll_fd{.fd = write_fd, .events = POLLOUT, .revents = 0};
            int poll_res = ::poll(&poll_fd, 1, 100);

            if (poll_res < 0 && errno != EINTR)
            {
                String poll_error_file_name = file_name.empty() ? "(fd = " + toString(fd) + ")" : file_name;
                ErrnoException::throwFromPath(
                    ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR, poll_error_file_name, "Cannot write to file {}", poll_error_file_name);
            }

            /// Timed out or interrupted by a signal - the descriptor is not writable yet.
            if (poll_res <= 0)
            {
                /// The sink has no room and an interrupt signal has already arrived, so stop waiting
                /// for a sink that may never drain and give the caller back control - it is the only
                /// way the first Ctrl+C of a `partial_result_on_first_cancel` query can reach the
                /// server. A sink that does accept data is never abandoned here, so output is only
                /// dropped where it could not be delivered anyway.
                if (interrupted())
                {
                    /// Returning normally from nextImpl() makes WriteBuffer::next() consider the
                    /// whole buffer flushed. Keep the suffix that did not reach the sink so the
                    /// partial result remains valid once the sink can drain again.
                    preserve_unwritten_data();
                    return;
                }
                continue;
            }

            /// A blocking write is not responsive by itself: poll() only promises that *some*
            /// space is available, a blocking terminal or socket write sleeps until the whole
            /// chunk is accepted, and even a write of at most PIPE_BUF bytes to a pipe can sleep
            /// if another writer takes the room first (see openTransientNonblockingPipeDescriptor).
            /// So a terminal and a pipe go through a private non-blocking descriptor and a socket
            /// is written with MSG_DONTWAIT - all fail with EAGAIN instead of sleeping when the
            /// sink has no room, handled below like a poll() timeout. The PIPE_BUF cap is kept as a
            /// fallback for a sink without a private non-blocking descriptor: not a full guarantee,
            /// but it bounds how much a single write() can wait for.
            if (write_fd == fd && !cancellation_fd_is_socket)
                bytes_to_write = std::min(bytes_to_write, static_cast<size_t>(PIPE_BUF));
        }
#endif

        ProfileEvents::increment(ProfileEvents::WriteBufferFromFileDescriptorWrite);

        ssize_t res = 0;
        {
            CurrentMetrics::Increment metric_increment{CurrentMetrics::Write};
#if !defined(OS_WINDOWS)
            if (responsive_writes && cancellation_fd_is_socket)
                res = ::send(fd, working_buffer.begin() + bytes_written, bytes_to_write, MSG_DONTWAIT);
            else
#endif
                res = platformWrite(write_fd, working_buffer.begin() + bytes_written, bytes_to_write);
        }

        /// In the responsive path the write cannot sleep (a private non-blocking descriptor for a
        /// terminal or a pipe, MSG_DONTWAIT for a socket), so a sink without room fails with
        /// EAGAIN instead.
        /// Treat it like a poll() timeout: wait for writability again, checking the cancellation
        /// hook in between.
        if (responsive_writes && -1 == res && (errno == EAGAIN || errno == EWOULDBLOCK))
        {
            if (interrupted())
            {
                /// See the matching poll-timeout path above.
                preserve_unwritten_data();
                return;
            }
            continue;
        }

        /// A write()/send() returning 0 for the non-empty request here is always an error - unlike
        /// -1, it is not how an interruption is reported, so it does not need an errno check (which
        /// would read errno without it having been set by the call, since these calls only set it
        /// on the -1 return path).
        if ((-1 == res && errno != EINTR) || 0 == res)
        {
            ProfileEvents::increment(ProfileEvents::WriteBufferFromFileDescriptorWriteFailed);

            /// Don't use getFileName() here because this method can be called from destructor
            String error_file_name = file_name;
            if (error_file_name.empty())
                error_file_name = "(fd = " + toString(fd) + ")";
            ErrnoException::throwFromPath(
                ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR, error_file_name, "Cannot write to file {}", error_file_name);
        }

        /// The write was interrupted by a signal. If meanwhile the operation was cancelled,
        /// stop writing and discard the rest of the buffer instead of restarting the write.
        if (-1 == res && errno == EINTR && cancellation_hook && cancellation_hook())
            return;

        if (res > 0)
        {
            bytes_written += res;
            if (throttler)
                throttler->throttle(res);
        }
    }

    ProfileEvents::increment(ProfileEvents::DiskWriteElapsedMicroseconds, watch.elapsedMicroseconds());
    ProfileEvents::increment(ProfileEvents::WriteBufferFromFileDescriptorWriteBytes, bytes_written);

    growAdaptiveBufferAfterFlush();
}

/// NOTE: This class can be used as a very low-level building block, for example
/// in trace collector. In such places allocations of memory can be dangerous,
/// so don't allocate anything in this constructor.
WriteBufferFromFileDescriptor::WriteBufferFromFileDescriptor(
    int fd_,
    size_t buf_size,
    char * existing_memory,
    ThrottlerPtr throttler_,
    size_t alignment,
    std::string file_name_,
    bool use_adaptive_buffer_size_,
    size_t adaptive_buffer_initial_size)
    : WriteBufferFromFileBase(adaptiveBufferInitialSize(use_adaptive_buffer_size_, adaptive_buffer_initial_size, buf_size), existing_memory, alignment)
    , fd(fd_)
    , throttler(throttler_)
    , file_name(std::move(file_name_))
{
    enableAdaptiveBufferGrowth(use_adaptive_buffer_size_, buf_size);
}

WriteBufferFromFileDescriptor::~WriteBufferFromFileDescriptor()
{
    if (nonblocking_write_fd >= 0)
    {
        [[maybe_unused]] int err = ::close(nonblocking_write_fd);
        chassert(!(err && errno == EBADF));
    }
}

void WriteBufferFromFileDescriptor::setFD(int fd_)
{
    /// The private non-blocking descriptor and the sink classification belong to the previous
    /// sink - drop them.
    if (nonblocking_write_fd >= 0)
    {
        [[maybe_unused]] int err = ::close(nonblocking_write_fd);
        chassert(!(err && errno == EBADF));
        nonblocking_write_fd = -1;
    }
    responsive_write_state_initialized = false;
    cancellation_fd_can_block = false;
    cancellation_fd_is_socket = false;
    cancellation_fd_is_pipe = false;
    fd = fd_;
}

void WriteBufferFromFileDescriptor::writeBestEffort(std::string_view data, UInt64 timeout_ms)
{
    /// This can be called on a buffer that never had a cancellation hook installed (e.g. a
    /// transient stderr buffer carrying a teardown diagnostic), so classify the sink and open the
    /// private non-blocking terminal descriptor here as well: poll() + a blocking write alone can
    /// sleep past the budget on a terminal, because POLLOUT only promises *some* room while a
    /// blocking tty write() waits for the whole chunk to be accepted.
    initializeResponsiveWriteState();

    /// Prefer a private non-blocking descriptor (present when the sink is a terminal or a pipe,
    /// unless the re-open failed) so this cannot sleep in write() at all - for a pipe, another
    /// writer could otherwise take the room between poll() and write().
    const int transient_pipe_fd = openTransientNonblockingPipeDescriptor();
    SCOPE_EXIT({
        if (transient_pipe_fd >= 0)
        {
            [[maybe_unused]] int err = ::close(transient_pipe_fd);
            chassert(!(err && errno == EBADF));
        }
    });

    int write_fd = fd;
    if (nonblocking_write_fd >= 0)
        write_fd = nonblocking_write_fd;
    else if (transient_pipe_fd >= 0)
        write_fd = transient_pipe_fd;

    Stopwatch watch;
    size_t bytes_written = 0;
    while (bytes_written < data.size())
    {
        const UInt64 elapsed_ms = watch.elapsedMilliseconds();
        if (elapsed_ms >= timeout_ms)
            return;

#if defined(OS_WINDOWS)
        /// There is no `poll` for a descriptor that is not a socket on Windows (see
        /// `initializeResponsiveWriteState`), so the budget is only checked between writes: a write
        /// into a sink that does not drain can block.
        const Int64 res = platformWrite(write_fd, data.data() + bytes_written, data.size() - bytes_written);
#else
        pollfd poll_fd{.fd = write_fd, .events = POLLOUT, .revents = 0};
        const int poll_res = ::poll(&poll_fd, 1, static_cast<int>(std::min(timeout_ms - elapsed_ms, UInt64(100))));
        if (poll_res < 0 && errno != EINTR)
            return;
        /// Timed out or interrupted by a signal - the descriptor is not writable yet.
        if (poll_res <= 0)
            continue;

        size_t bytes_to_write = data.size() - bytes_written;
        /// Without a non-blocking descriptor, cap the chunk at PIPE_BUF: after POLLOUT such a
        /// write cannot block on a pipe without other writers (and otherwise it at least bounds
        /// the wait).
        if (write_fd == fd && !cancellation_fd_is_socket)
            bytes_to_write = std::min(bytes_to_write, static_cast<size_t>(PIPE_BUF));

        ssize_t res = 0;
        if (cancellation_fd_is_socket)
            res = ::send(fd, data.data() + bytes_written, bytes_to_write, MSG_DONTWAIT);
        else
            res = ::write(write_fd, data.data() + bytes_written, bytes_to_write);
#endif

        if (res > 0)
            bytes_written += res;
        else if (-1 == res && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK))
            continue;
        else
            /// Best effort: this is called on cancellation/teardown paths, so never throw here.
            return;
    }
}

void WriteBufferFromFileDescriptor::finalizeImpl()
{
    if (fd < 0)
    {
        chassert(!offset(), "attempt to write after close");
        return;
    }

    use_adaptive_buffer_size = false;
    WriteBufferFromFileBase::finalizeImpl();
}

void WriteBufferFromFileDescriptor::sync()
{
    /// If buffer has pending data - write it.
    next();

    ProfileEvents::increment(ProfileEvents::FileSync);

    Stopwatch watch;

    /// Request OS to sync data with storage medium.
    int res = platformFDataSync(fd);
    ProfileEvents::increment(ProfileEvents::FileSyncElapsedMicroseconds, watch.elapsedMicroseconds());

    if (-1 == res)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSYNC, getFileName(), "Cannot fsync {}", getFileName());
}


off_t WriteBufferFromFileDescriptor::seek(off_t offset, int whence) // NOLINT
{
    off_t res = lseek(fd, offset, whence);
    if (-1 == res)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, getFileName(), "Cannot seek through {}", getFileName());
    return res;
}

void WriteBufferFromFileDescriptor::truncate(off_t length) // NOLINT
{
    int res = ftruncate(fd, length);
    if (-1 == res)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_TRUNCATE_FILE, getFileName(), "Cannot truncate file {}", getFileName());
}


off_t WriteBufferFromFileDescriptor::size() const
{
    struct stat buf{};
    int res = fstat(fd, &buf);
    if (-1 == res)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSTAT, getFileName(), "Cannot execute fstat {}", getFileName());
    return buf.st_size;
}

std::string WriteBufferFromFileDescriptor::getFileName() const
{
    if (file_name.empty())
        return "(fd = " + toString(fd) + ")";

    return file_name;
}


}
