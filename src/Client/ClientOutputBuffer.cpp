#include <Client/ClientOutputBuffer.h>

#include <IO/PlatformFileIO.h>
#include <Common/ErrnoException.h>
#include <Common/ProfileEvents.h>

#include <algorithm>
#include <cerrno>
#include <climits>

#if !defined(OS_WINDOWS) && !defined(OS_WASM)
#define CLIENT_OUTPUT_IS_INTERRUPTIBLE 1
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <termios.h>
#include <unistd.h>
#endif

namespace ProfileEvents
{
    extern const Event WriteBufferFromFileDescriptorWrite;
    extern const Event WriteBufferFromFileDescriptorWriteFailed;
    extern const Event WriteBufferFromFileDescriptorWriteBytes;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_WRITE_TO_FILE_DESCRIPTOR;
    extern const int QUERY_WAS_CANCELLED;
}

#if defined(CLIENT_OUTPUT_IS_INTERRUPTIBLE)

/// Returns -1 on failure. A write to a terminal can block then: `poll` reports it as ready with room for one byte.
static int openNonBlocking(int fd, const struct stat & file_stat, bool is_terminal)
{
    static constexpr int flags = O_WRONLY | O_NONBLOCK | O_NOCTTY | O_CLOEXEC;

    char path[PATH_MAX] = ""; /// It stays empty, and `open` fails, if there is no path.
#if defined(OS_LINUX)
    (void)::snprintf(path, sizeof(path), "/proc/self/fd/%d", fd);
#elif defined(OS_DARWIN)
    ::fcntl(fd, F_GETPATH, path);
#else
    ::ttyname_r(fd, path, sizeof(path));
#endif
    int res = ::open(path, flags);

    /// Another file can have the path of a deleted pipe.
    struct stat opened_stat{};
    if (res >= 0
        && (0 != ::fstat(res, &opened_stat) || opened_stat.st_dev != file_stat.st_dev || opened_stat.st_ino != file_stat.st_ino))
    {
        (void)::close(res);
        res = -1;
    }

    /// After `su` the terminal belongs to another user, but everybody may open the terminal of the own session.
    if (res < 0 && is_terminal && ::tcgetsid(fd) == ::getsid(0))
        res = ::open("/dev/tty", flags);

    return res;
}

#endif

ClientOutputBuffer::ClientOutputBuffer(
    int fd_, QueryInterruptHandler * interrupt_, Mode mode_, size_t buf_size, std::atomic<bool> * reader_is_gone_)
    : WriteBufferFromFileDescriptor(fd_, buf_size)
    , interrupt(interrupt_)
    , mode(mode_)
    , reader_is_gone(reader_is_gone_)
{
#if defined(CLIENT_OUTPUT_IS_INTERRUPTIBLE)
    struct stat file_stat{};
    if (!interrupt || 0 != ::fstat(fd, &file_stat))
        return;

    is_terminal = ::isatty(fd);
    is_socket = S_ISSOCK(file_stat.st_mode);
    if (is_terminal || S_ISFIFO(file_stat.st_mode))
        private_fd = openNonBlocking(fd, file_stat, is_terminal);

    /// Some pipes cannot be opened again: a pipe without a name on macOS, a pipe of another user. Nothing tells how much fits
    /// into them, and small writes would tear a message, so they get a plain `write`, which can block.
    is_interruptible = is_terminal || is_socket || private_fd >= 0;
#endif
}

ClientOutputBuffer::~ClientOutputBuffer()
{
#if defined(CLIENT_OUTPUT_IS_INTERRUPTIBLE)
    if (private_fd >= 0 && 0 != ::close(private_fd))
        chassert(errno == EINTR);
#endif
}

void ClientOutputBuffer::nextImpl()
{
    size_t bytes_written = 0;
    while (bytes_written != offset())
    {
        const char * data = working_buffer.begin() + bytes_written;
        size_t size = offset() - bytes_written;
        Int64 res = -1;

        ProfileEvents::increment(ProfileEvents::WriteBufferFromFileDescriptorWrite);

#if defined(CLIENT_OUTPUT_IS_INTERRUPTIBLE)
        if (is_interruptible)
        {
            int timeout_ms = 100;
            UInt64 deadline = 0;
            if (interrupt->interrupted())
            {
                if (mode == Mode::Result)
                    throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Query was cancelled");

                deadline = interrupt->outputDeadline();
                if (deadline == missed_deadline)
                    return;

                const UInt64 now = clock_gettime_ns(CLOCK_MONOTONIC);
                timeout_ms = now < deadline ? static_cast<int>(std::min<UInt64>(100, (deadline - now) / 1'000'000)) : 0;
            }

            /// A typed Ctrl+C empties the queue of a terminal, and a larger write would fill it again,
            /// with no room for the last messages.
            if (is_terminal)
                size = std::min<size_t>(size, PIPE_BUF);
            const int write_fd = private_fd >= 0 ? private_fd : fd;
            pollfd descriptor{.fd = write_fd, .events = POLLOUT, .revents = 0};
            const int ready = ::poll(&descriptor, 1, timeout_ms);
            if (ready > 0)
                res = is_socket ? ::send(write_fd, data, size, MSG_DONTWAIT) : platformWrite(write_fd, data, size);

            if (ready == 0 || (ready > 0 && res < 0 && errno == EAGAIN))
            {
                if (timeout_ms == 0)
                {
                    missed_deadline = deadline;
                    return;
                }
                /// The room was not enough, or another writer has taken it: do not spin.
                if (ready > 0)
                    ::poll(nullptr, 0, 1);
                continue;
            }
        }
        else
#endif
            res = platformWrite(fd, data, size);

        if (res > 0)
        {
            bytes_written += res;
            ProfileEvents::increment(ProfileEvents::WriteBufferFromFileDescriptorWriteBytes, res);
        }
        else if (const int error = res < 0 ? errno : 0; error != EINTR)
        {
            ProfileEvents::increment(ProfileEvents::WriteBufferFromFileDescriptorWriteFailed);
            if (reader_is_gone && error == EPIPE)
                *reader_is_gone = true;
            if (mode == Mode::Message)
                return;

            /// Not a virtual call: a destructor can flush the buffer.
            const std::string file = WriteBufferFromFileDescriptor::getFileName();
            ErrnoException::throwFromPathWithErrno(
                ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR, file, error, "Cannot write to file {}", file);
        }
    }
}

}
